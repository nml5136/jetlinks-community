package org.jetlinks.community.media.gateway;

import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.gateway.DeviceGateway;
import org.jetlinks.community.gateway.GatewayState;
import org.jetlinks.community.lock.ReactiveLock;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.jetlinks.community.media.gateway.VideoDirectory.Channel;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Endpoint;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Profile;
import org.jetlinks.community.media.gb.GbSipServer;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.jetlinks.core.message.Message;
import org.jetlinks.core.message.codec.Transport;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/** A native device gateway. Only startup owns network resources, including during configuration validation. */
@Slf4j
public class VideoGateway implements DeviceGateway, GbSipServer.Listener {
    public record DeviceView(String deviceId, boolean nvr, String status, long updatedAt,
                             List<VideoDirectory.Result> channels) {}

    private final String id;
    private final Profile profile;
    private final VideoGateways owner;
    private final ReactiveLock lifecycle;
    private final Sinks.Many<Message> messages = Sinks.many().multicast().directBestEffort();
    private final List<BiConsumer<GatewayState, GatewayState>> listeners = new CopyOnWriteArrayList<>();
    private final Map<String, Recorder> recorders = new LinkedHashMap<>();
    private volatile GatewayState state = GatewayState.shutdown;
    private Disposable polling;

    final GbSipServer gb;
    final Transport transport;
    final ZlmClient mediaServer;

    VideoGateway(VideoGateways owner, String id, Profile profile, Transport transport) {
        this.owner = owner;
        this.id = id;
        this.profile = profile;
        this.transport = transport;
        mediaServer = profile.getZlm() == null ? null : profile.getZlm().client();
        lifecycle = ReactiveLockHolder.getLock("media:gateway:" + id);
        boolean sip = VideoGatewaySettings.GB.equals(profile.getProvider());
        Map<String, String> passwords = new HashMap<>();
        for (Endpoint device : profile.getDevices()) {
            String key = sip ? device.getExternalId() : device.getDeviceId();
            recorders.put(key, new Recorder(device));
            if (sip) {
                passwords.put(key, device.getPassword());
            }
        }
        gb = sip ? new GbSipServer(new GbSipServer.Config(profile.getBindIp(), profile.getPort(),
            profile.getPlatformId(), profile.getDomain(), profile.getAdvertisedIp(), passwords,
            profile.getKeepaliveSeconds(), profile.getAdvertisedPort()), this) : null;
    }

    public String getId() { return id; }
    public GatewayState getState() { return state; }
    public boolean isAlive() { return isStarted() || state == GatewayState.starting; }
    public Flux<Message> onMessage() { return messages.asFlux(); }
    void publish(Message message) { messages.tryEmitNext(message); }

    public void doOnStateChange(BiConsumer<GatewayState, GatewayState> listener) {
        listeners.add(listener);
    }

    private void transition(GatewayState next) {
        GatewayState previous = state;
        state = next;
        for (var callback : listeners) {
            try {
                callback.accept(previous, next);
            } catch (RuntimeException error) {
                log.warn("视频网关 {} 状态回调失败", id);
            }
        }
    }

    public Mono<Void> startup() {
        return lifecycle.lock(Mono.defer(() -> {
            if (isStarted()) {
                return Mono.empty();
            }
            if (owner.running.putIfAbsent(id, this) != null) {
                return Mono.error(new BusinessException("该视频网关已有运行实例", 409));
            }
            transition(GatewayState.starting);
            Mono<Void> open = gb == null ? Mono.empty() : gb.start();
            return open.doOnSuccess(ignore -> {
                transition(GatewayState.started);
                Duration refresh = Duration.ofSeconds(profile.getRefreshSeconds());
                polling = Mono.defer(this::sync)
                    .onErrorResume(error -> {
                        log.warn("视频网关 {} 同步失败，下个周期重试", id);
                        return Mono.empty();
                    })
                    .repeatWhen(done -> done.delayElements(refresh))
                    .delaySubscription(gb == null ? Duration.ZERO : refresh).subscribe();
            }).doOnError(error -> {
                owner.running.remove(id, this);
                transition(GatewayState.shutdown);
            });
        })).cache();
    }

    public Mono<Void> pause() { return stop(GatewayState.paused); }
    public Mono<Void> shutdown() { return stop(GatewayState.shutdown); }

    private Mono<Void> stop(GatewayState target) {
        return lifecycle.lock(Mono.defer(() -> {
            if (!isStarted()) {
                if (state != target) {
                    transition(target);
                }
                return Mono.empty();
            }
            transition(target);
            polling.dispose();
            owner.running.remove(id, this);
            Mono<Void> stop = gb == null ? Mono.empty() : gb.stop();
            return stop.thenMany(Flux.fromIterable(recorders.values()))
                       .flatMapDelayError(Recorder::disconnect, 4, 1).then();
        })).cache();
    }

    Mono<Void> sync() {
        return Flux.fromIterable(recorders.values()).flatMap(Recorder::refresh, 4).then();
    }

    List<DeviceView> devices() {
        return recorders.values().stream().map(device -> device.view).toList();
    }

    @Override
    public Mono<Void> online(String externalId) {
        Recorder recorder = recorders.get(externalId);
        return recorder.run(() -> {
            recorder.registered = true;
            recorder.update("已注册，等待目录", List.of());
            return recorder.endpoint.nvr() ? owner.directory.connect(this, recorder.endpoint)
                : recorder.apply(List.of(new Channel(externalId, externalId, true, null)));
        });
    }

    @Override
    public Mono<Void> offline(String externalId) {
        return recorders.get(externalId).run(recorders.get(externalId)::close);
    }

    @Override
    public Mono<Void> catalog(String externalId, List<GbSipServer.Item> items) {
        Recorder recorder = recorders.get(externalId);
        return recorder.run(() -> {
            if (!recorder.registered || !recorder.endpoint.nvr()) {
                return Mono.empty();
            }
            // GB/T 28181-2016 table D.1. A leaf can also be an alarm input, speaker or display.
            // Nonstandard video encodings require a deliberate station mapping.
            return recorder.apply(items.stream()
                .filter(item -> item.id().regionMatches(10, "131", 0, 3)
                    || item.id().regionMatches(10, "132", 0, 3)
                    || recorder.endpoint.getChildren().containsKey(item.id()))
                .map(item -> new Channel(item.id(), item.name(), item.online(), null)).toList());
        });
    }

    ZlmClient.RtpSession rtp(Endpoint device, String channel) {
        return new ZlmClient.RtpSession() {
            public Mono<Void> invite(int port, String ssrc) {
                return gb.invite(device.getExternalId(), channel, profile.getMediaIp(), port, ssrc);
            }
            public Mono<Void> bye() { return gb.bye(device.getExternalId(), channel); }
        };
    }

    /** Serialize callbacks, manual requests and shutdown per recorder, not across the site. */
    private final class Recorder {
        final Endpoint endpoint;
        final ReactiveLock lock;
        final Map<String, String> active = new ConcurrentHashMap<>();
        volatile DeviceView view;
        boolean registered;

        Recorder(Endpoint endpoint) {
            this.endpoint = endpoint;
            this.lock = ReactiveLockHolder.getLock("media:directory:" + endpoint.getDeviceId());
            view = new DeviceView(endpoint.getDeviceId(), endpoint.nvr(), "等待接入", 0, List.of());
        }

        void update(String status, List<VideoDirectory.Result> results) {
            view = new DeviceView(endpoint.getDeviceId(), endpoint.nvr(), status, System.currentTimeMillis(), results);
        }

        Mono<Void> refresh() {
            return run(() -> {
                if (gb != null) {
                    if (!registered) {
                        return Mono.empty();
                    }
                    if (!endpoint.nvr()) {
                        String id = endpoint.getExternalId();
                        return apply(List.of(new Channel(id, id, true, null)));
                    }
                    return gb.query(endpoint.getExternalId());
                }
                return owner.onvif.catalog(endpoint.getEndpoint(), endpoint.getUsername(), endpoint.getPassword())
                    .flatMap(items -> apply(items.stream()
                        .map(item -> new Channel(item.id(), item.name(), item.rtspUrl() != null, item.rtspUrl())).toList()));
            });
        }

        Mono<Void> apply(List<Channel> channels) {
            return owner.directory.apply(VideoGateway.this, endpoint, channels, active)
                .doOnNext(results -> update("已同步", results)).then();
        }

        Mono<Void> run(Supplier<Mono<Void>> task) {
            return lock.lock(Mono.defer(() -> isStarted() ? Mono.defer(task).onErrorResume(error -> {
                update(error instanceof BusinessException ? error.getMessage()
                    : "接入失败，请检查设备、认证和网络", List.of());
                log.warn("视频网关 {} 设备 {} 同步失败 ({})", id, endpoint.getDeviceId(), error.getClass().getSimpleName());
                return owner.directory.disconnect(VideoGateway.this, endpoint, active);
            }) : Mono.empty()));
        }

        Mono<Void> close() {
            registered = false;
            update("已离线", List.of());
            return owner.directory.disconnect(VideoGateway.this, endpoint, active);
        }

        Mono<Void> disconnect() {
            return lock.lock(Mono.defer(this::close));
        }
    }
}
