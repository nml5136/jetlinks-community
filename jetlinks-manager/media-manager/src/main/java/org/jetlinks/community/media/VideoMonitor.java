package org.jetlinks.community.media;

import lombok.extern.slf4j.Slf4j;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.lock.ReactiveLock;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.entity.VideoBindingEntity;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.reactivestreams.Publisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * One station owns the proxies for its aliases. A complete scan finishes before the next scan starts.
 * Viewer cancellation never tears down a shared source. A binding change invalidates all old viewers.
 */
@Slf4j
@Component
public class VideoMonitor implements SmartLifecycle {
    private final VideoDeviceAdapter devices;
    private final ZlmClient media;
    private final ReactiveRepository<VideoBindingEntity, String> bindings;
    private final boolean enabled;
    private final Duration interval;
    private final int lostAfter;
    private final Map<String, Camera> cameras = new ConcurrentHashMap<>();
    private final Set<String> retiring = ConcurrentHashMap.newKeySet();
    private final Set<String> started = ConcurrentHashMap.newKeySet();
    private volatile Map<String, Long> plans = Map.of();
    private volatile Disposable subscription;

    public VideoMonitor(VideoDeviceAdapter devices, ZlmClient media,
                        ReactiveRepository<VideoBindingEntity, String> bindings,
                        @Value("${media.monitor.enabled:true}") boolean enabled,
                        @Value("${media.monitor.interval:5s}") Duration interval,
                        @Value("${media.monitor.loss-confirmations:2}") int lostAfter) {
        if (interval.isZero() || interval.isNegative() || lostAfter < 1) {
            throw new IllegalArgumentException("视频检测间隔和丢失确认次数必须大于零");
        }
        this.devices = devices;
        this.media = media;
        this.bindings = bindings;
        this.enabled = enabled;
        this.interval = interval;
        this.lostAfter = lostAfter;
    }

    // Serialize only final publication and mapping commits for this camera, never RTSP or live data.
    static ReactiveLock cameraLock(String deviceId) {
        return ReactiveLockHolder.getLock("media:camera:" + deviceId);
    }

    void install(VideoBindingEntity entity) {
        VideoBinding binding = entity.binding();
        var old = cameras.get(binding.deviceId());
        if (old != null && old.binding.equals(binding)) {
            old.mode = entity.mode();
            return;
        }
        remove(binding.deviceId());
        if (enabled && binding.enabled()) {
            cameras.put(binding.deviceId(), new Camera(binding, entity.mode(), entity.getSignal(), entity.getSignalTime()));
        }
    }

    void remove(String id) {
        var old = cameras.remove(id);
        if (old != null) {
            old.retired.tryEmitEmpty();
            if (started.contains(old.binding.sourceId())) retiring.add(old.binding.sourceId());
        }
    }

    VideoBindingView view(VideoBindingEntity entity) {
        VideoBinding binding = entity.binding();
        var current = cameras.get(binding.deviceId());
        if (current != null && current.binding.equals(binding)) {
            return current.view.withPolicy(current.mode, current.keepAlive());
        }
        return VideoBindingView.of(binding, binding.enabled() ? "unknown" : "idle",
            !enabled ? "本站未启用视频监测" : binding.enabled() ? "等待加载" : null, 0)
            .withPolicy(entity.mode(), false);
    }

    @Override
    public synchronized void start() {
        if (!enabled || isRunning()) {
            return;
        }
        subscription = Mono.defer(this::scan)
            .onErrorResume(error -> {
                log.warn("视频检测失败，下一周期重试 ({})", error.getClass().getSimpleName());
                return Mono.empty();
            })
            .repeatWhen(done -> done.delayElements(interval))
            .subscribe();
    }

    @Override
    public boolean isRunning() {
        return subscription != null && !subscription.isDisposed();
    }

    @Override
    public void stop() {
        stop(() -> {});
    }

    @Override
    public synchronized void stop(Runnable callback) {
        if (subscription != null) {
            subscription.dispose();
        }
        List.copyOf(cameras.keySet()).forEach(this::remove);
        releaseUnused().timeout(Duration.ofSeconds(8))
            .doFinally(signal -> callback.run())
            .subscribe(ignored -> {}, ignored -> log.warn("未能在关站前释放全部视频代理"));
    }

    Mono<Void> scan() {
        return releaseUnused().thenMany(Flux.defer(() -> Flux.fromIterable(List.copyOf(cameras.values()))))
            .flatMap(camera -> camera.check().onErrorResume(error -> {
                camera.unknown("检测或设备消息上报失败");
                log.warn("摄像头 {} 检测失败 ({})", camera.binding.deviceId(), error.getClass().getSimpleName());
                return Mono.empty();
            }), 4)
            .then();
    }

    private Mono<Void> releaseUnused() {
        return Flux.fromIterable(Set.copyOf(retiring))
            .flatMap(source -> {
                if (!media.sources().contains(source) && !media.managed(source)) {
                    started.remove(source);
                    retiring.remove(source);
                    return Mono.empty();
                }
                if (cameras.values().stream().anyMatch(camera -> source.equals(camera.binding.sourceId()))) {
                    retiring.remove(source);
                    return Mono.empty();
                }
                return stopSource(source)
                    .doOnSuccess(ignored -> retiring.remove(source))
                    .onErrorResume(error -> {
                        log.warn("回收视频代理失败，将重试 ({})", error.getClass().getSimpleName());
                        return Mono.empty();
                    });
            }, 4).then();
    }

    private Mono<Void> stopSource(String source) {
        return media.stop(source).doOnSuccess(ignored -> started.remove(source));
    }

    // Plans keep hybrid channels warm even when their worker is reconnecting.
    void updatePlans(Map<String, Long> active) {
        plans = Map.copyOf(active);
    }

    // Match the worker's 30-second lease. A missing stop or dead worker cannot pin an on-demand stream.
    void analysisHeartbeat(String deviceId, long version, String taskId) {
        Camera camera = cameras.get(deviceId);
        if (camera != null && camera.binding.version() == version && !taskId.isBlank()) {
            camera.tasks.put(taskId, System.nanoTime() + Duration.ofSeconds(30).toNanos());
        }
    }

    void analysisStopped(String deviceId, long version, String taskId) {
        Camera camera = cameras.get(deviceId);
        if (camera != null && camera.binding.version() == version) camera.tasks.remove(taskId);
    }

    private Mono<Camera> resolve(String deviceId, Long version) {
        return Mono.defer(() -> {
            Camera camera = cameras.get(deviceId);
            if (camera == null || version != null && camera.binding.version() != version) {
                return Mono.error(new BusinessException("摄像头未启用或绑定已变更，请刷新后重试", 409));
            }
            return devices.validate(camera.binding).thenReturn(camera);
        });
    }

    Mono<VideoBinding> analysisBinding(String deviceId, long version) {
        return resolve(deviceId, version).map(camera -> camera.binding);
    }

    // The reference covers startup as well as consumption, including cancellation and transcode fallback.
    private <T> Flux<T> read(String id, Long version, boolean existingOnly, Function<String, Publisher<T>> consume) {
        return resolve(id, version).flatMapMany(camera -> Flux.defer(() -> {
            if (existingOnly && !camera.keepAlive()) {
                return Flux.error(new BusinessException("当前没有常驻视频流", 409));
            }
            camera.readers.incrementAndGet();
            return camera.ready(existingOnly)
                .thenMany(Flux.defer(() -> Flux.from(consume.apply(camera.binding.sourceId()))))
                .takeUntilOther(camera.retired.asMono())
                .doFinally(signal -> camera.readers.decrementAndGet());
        }));
    }

    <T> Mono<T> analysisStream(VideoBinding binding, Supplier<Mono<T>> action) {
        return this.<T>read(binding.deviceId(), binding.version(), false, ignored -> action.get()).singleOrEmpty();
    }

    Flux<DataBuffer> live(String deviceId) {
        return read(deviceId, null, false, media::live)
            .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
    }

    Mono<byte[]> snapshot(String deviceId) {
        return snapshot(deviceId, false);
    }

    Mono<byte[]> thumbnail(String deviceId) {
        return snapshot(deviceId, true);
    }

    private Mono<byte[]> snapshot(String deviceId, boolean existingOnly) {
        return read(deviceId, null, existingOnly, media::snapshot).singleOrEmpty()
            .switchIfEmpty(Mono.error(() -> new BusinessException("摄像头绑定已变更", 409)));
    }

    private final class Camera {
        private final VideoBinding binding;
        private final AtomicInteger readers = new AtomicInteger();
        private final Map<String, Long> tasks = new ConcurrentHashMap<>();
        private final ReactiveLock pullLock;
        private volatile PullMode mode;
        private volatile Sinks.Empty<Void> retired = Sinks.empty();
        private volatile VideoBindingView view;
        private String confirmed;
        private long signalTime;
        private int misses;
        private String published;
        private volatile boolean inactive;
        private Signal pending;

        private Camera(VideoBinding binding, PullMode mode, String confirmed, long signalTime) {
            this.binding = binding;
            this.mode = mode;
            this.pullLock = ReactiveLockHolder.getLock("media:pull:" + binding.sourceId());
            this.confirmed = confirmed;
            this.signalTime = signalTime;
            view = keepAlive() ? VideoBindingView.of(binding, "unknown", "等待首次检测", 0)
                               : VideoBindingView.of(binding, "idle", null, 0);
        }

        private boolean keepAlive() {
            return mode == PullMode.continuous || mode == PullMode.hybrid
                && plans.getOrDefault(binding.deviceId(), -1L) == binding.version();
        }

        private boolean needed() {
            long now = System.nanoTime();
            tasks.values().removeIf(expiry -> now - expiry >= 0);
            return keepAlive() || readers.get() != 0 || !tasks.isEmpty();
        }

        private Mono<Boolean> ensure() {
            started.add(binding.sourceId());
            return media.ensure(binding.sourceId());
        }

        private Mono<Void> ready(boolean existingOnly) {
            return pullLock.lock(Mono.defer(() -> {
                if (cameras.get(binding.deviceId()) != this || inactive) {
                    return Mono.error(new BusinessException("摄像头绑定已变更或已停用", 409));
                }
                boolean ready = "healthy".equals(view.state()) && started.contains(binding.sourceId());
                if (existingOnly && (!ready || !keepAlive())) {
                    return Mono.error(new BusinessException("当前没有常驻视频流", 409));
                }
                if (ready) return Mono.empty();
                // GB28181 may acknowledge the INVITE before the first fMP4 key frame is registered.
                return ensure()
                    .flatMap(registered -> registered ? Mono.just(true) : Mono.defer(() -> media.registered(binding.sourceId()))
                        .delaySubscription(Duration.ofMillis(500))
                        .filter(Boolean::booleanValue)
                        .repeatWhenEmpty(retry -> retry.take(15)))
                    .timeout(Duration.ofSeconds(14))
                    .switchIfEmpty(Mono.error(new BusinessException("视频流尚未就绪，请稍后重试", 409)))
                    .onErrorMap(error -> !(error instanceof BusinessException),
                        error -> new BusinessException("拉流失败，请检查摄像头和媒体服务", 502))
                    .doOnNext(ignore -> view = VideoBindingView.of(binding, "healthy", null, System.currentTimeMillis()))
                    .then();
            }));
        }

        private Mono<Void> probe() {
            return pullLock.lock(Mono.defer(() -> {
                if (cameras.get(binding.deviceId()) != this) return Mono.empty();
                if (needed()) return ensure();
                Mono<Void> stop = started.contains(binding.sourceId()) ? stopSource(binding.sourceId()) : Mono.empty();
                return stop.then(Mono.fromRunnable(() -> {
                    misses = 0;
                    if (!"idle".equals(view.state())) {
                        view = VideoBindingView.of(binding, "idle", null, System.currentTimeMillis());
                    }
                })).then(Mono.<Boolean>empty());
            })).onErrorResume(error -> unavailable("媒体服务不可用，请检查节点和授权").then(Mono.empty()))
              .flatMap(this::observe)
              .then(Mono.defer(() -> "idle".equals(view.state()) ? publish("idle") : Mono.empty()));
        }

        private Mono<Void> check() {
            if (!media.sources().contains(binding.sourceId()) && !media.managed(binding.sourceId())) {
                if (ZlmClient.isGatewayAlias(binding.sourceId())) {
                    if (published != null && !"unknown".equals(published)) {
                        retired.tryEmitEmpty();
                        retired = Sinks.empty();
                        return unavailable("接入网关或通道未就绪");
                    }
                    unknown("接入网关或通道未就绪");
                    return Mono.empty();
                }
                unknown("本站未配置此视频源");
                return Mono.empty();
            }
            return devices.validate(binding).thenReturn(true)
                .onErrorReturn(false)
                .flatMap(valid -> {
                    if (cameras.get(binding.deviceId()) != this) {
                        return Mono.empty();
                    }
                    if (!valid) {
                        unknown("设备停用、物模型或父子关系已变更");
                        if (inactive) {
                            return Mono.empty();
                        }
                        retired.tryEmitEmpty();
                        published = null;
                        Mono<Void> stop = started.contains(binding.sourceId()) ? stopSource(binding.sourceId()) : Mono.empty();
                        return stop.doOnSuccess(ignored -> inactive = true);
                    }
                    if (inactive) {
                        retired = Sinks.empty();
                    }
                    inactive = false;
                    return probe();
                });
        }

        private void unknown(String reason) {
            misses = 0;
            view = VideoBindingView.of(binding, "unknown", reason, System.currentTimeMillis());
        }

        private Mono<Void> observe(boolean healthy) {
            if (healthy) {
                misses = 0;
                return confirm("healthy");
            }
            if (++misses < lostAfter) {
                view = VideoBindingView.of(binding, "unknown", "正在确认是否断流", System.currentTimeMillis());
                return Mono.empty();
            }
            return devices.isParentOnline(binding).flatMap(online -> {
                if (!online) {
                    return unavailable("无法确认 NVR 在线，暂不触发子路丢失告警");
                }
                return confirm("lost");
            });
        }

        private Mono<Void> unavailable(String reason) {
            unknown(reason);
            // Preserve the last confirmed state across node failures. An outage cannot
            // resolve an existing alarm, nor should a subsequent healthy sample create one.
            return publish("unknown");
        }

        private Mono<Void> confirm(String next) {
            return publish(next).then(Mono.fromRunnable(() ->
                view = VideoBindingView.of(binding, next, null, System.currentTimeMillis())));
        }

        private Mono<Void> publish(String next) {
            if (next.equals(published) && pending == null) {
                return Mono.empty();
            }
            boolean transition = ("healthy".equals(next) || "lost".equals(next)) && !next.equals(confirmed);
            if (pending == null || !pending.state().equals(next)) {
                String event = null;
                if (transition && "lost".equals(next)) {
                    event = "videoLost";
                } else if (transition && "lost".equals(confirmed)) {
                    event = "videoRestored";
                }
                // Retry the same observation with the same message identity after a partial failure.
                pending = new Signal(next, event, Math.max(System.currentTimeMillis(), signalTime + 1));
            }
            Signal sample = pending;
            return cameraLock(binding.deviceId()).lock(Mono.defer(() -> {
                if (cameras.get(binding.deviceId()) != this) {
                    return Mono.empty();
                }
                return devices.report(binding, next, sample.event(), sample.time())
                    .then(transition ? persist(sample) : Mono.empty())
                    .doOnSuccess(ignored -> {
                        if (transition) {
                            confirmed = next;
                        }
                        published = next;
                        signalTime = sample.time();
                        pending = null;
                    });
            }));
        }

        private Mono<Void> persist(Signal sample) {
            return Mono.defer(() -> bindings.createUpdate()
                .set(VideoBindingEntity::getSignal, sample.state())
                .set(VideoBindingEntity::getSignalTime, sample.time())
                .where(VideoBindingEntity::getId, binding.deviceId())
                .and(VideoBindingEntity::getRevision, binding.version())
                .execute())
                .flatMap(count -> count == 1 ? Mono.empty()
                    : Mono.error(new IllegalStateException("Binding changed while reporting")));
        }
    }

    private record Signal(String state, String event, long time) {}
}
