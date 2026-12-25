package org.jetlinks.community.collector;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.collector.device.CollectorDeviceAdapter;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.collector.spi.CollectorConfig;
import org.jetlinks.community.collector.spi.CollectorConnection;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Owns the polling subscriptions, connections and latest diagnostics of this station. */
@Component
@Slf4j
public class CollectorRuntime {
    private final CollectorDeviceAdapter devices;
    private final CollectorRegistry drivers;
    private final CollectorPresence presence;
    private final boolean polling;
    private final Map<String, Session> sessions = new ConcurrentHashMap<>();
    private boolean closed;

    public CollectorRuntime(CollectorDeviceAdapter devices, CollectorRegistry drivers, CollectorPresence presence,
                            @Value("${collector.polling.enabled:${modbus.polling.enabled:true}}") boolean polling) {
        this.devices = devices;
        this.drivers = drivers;
        this.presence = presence;
        this.polling = polling;
    }

    synchronized void install(ChannelConfig config) {
        if (closed) {
            return;
        }
        Session current = sessions.get(config.id());
        if (current != null && current.config.equals(config)) {
            return;
        }
        remove(config.id());
        Session next = new Session(config);
        sessions.put(config.id(), next);
        if (next.automatic) {
            try {
                next.start();
            } catch (RuntimeException error) {
                remove(config.id());
                throw error;
            }
        }
    }

    synchronized void remove(String id) {
        Session removed = sessions.remove(id);
        if (removed != null) {
            removed.close();
        }
    }

    @PreDestroy
    synchronized void shutdown() {
        closed = true;
        List<Session> old = List.copyOf(sessions.values());
        sessions.clear();
        old.forEach(Session::close);
    }

    Flux<CollectorDiagnostic> diagnostics(String id, String provider) {
        Session session = sessions.get(id);
        return session == null || provider != null && !provider.equals(session.config.provider())
            ? Flux.empty() : session.diagnostics();
    }

    /** Read-only catalogue. Never expose connection settings or start a second poller. */
    public record Point(String channel, String channelName, String collector, String collectorName,
                        String id, String name, boolean polling) {}

    public Flux<Point> points() {
        return Flux.defer(() -> Flux.fromIterable(sessions.values()))
            .filter(session -> session.config.enabled())
            .concatMap(session -> Flux.fromIterable(session.config.collectors())
                .concatMap(collector -> Flux.fromIterable(collector.points())
                    .map(point -> new Point(session.config.id(), session.config.name(), collector.id(), collector.name(),
                        point.id(), point.name(), session.automatic))));
    }

    public Flux<CollectorDiagnostic> readings(String channel, String collector, String point) {
        return Flux.defer(() -> {
            Session session = sessions.get(channel);
            if (session == null || !session.automatic) {
                return Flux.error(new IllegalStateException("采集通道未启用轮询"));
            }
            return session.observers.asFlux()
                .filter(row -> collector.equals(row.collectorId()) && point.equals(row.pointId()))
                .takeUntilOther(session.stopped.asMono())
                .concatWith(Mono.error(new IllegalStateException("采集通道已变更，请核对点位")));
        });
    }

    /** A trial never updates polling diagnostics or publishes a device message. */
    Flux<CollectorDiagnostic> trial(ChannelConfig config, String collectorId, List<String> ids) {
        Session session = sessions.get(config.id());
        if (session == null || session.config.version() != config.version()) {
            return Flux.error(new BusinessException("通道正在加载或已更新，请刷新后重试", 409));
        }
        CollectorConfig collector = session.config.collectors().stream()
            .filter(item -> item.id().equals(collectorId)).findFirst()
            .orElseThrow(() -> new BusinessException("采集器不存在", 404));
        Set<String> selected = new HashSet<>(ids);
        List<? extends PointConfig> points = selected.isEmpty() ? collector.points()
            : collector.points().stream().filter(point -> selected.contains(point.id())).toList();
        if (points.isEmpty() || !selected.isEmpty() && selected.size() != points.size()) {
            return Flux.error(new BusinessException("请检查试读点位是否属于该采集器", 400));
        }
        return session.trial(collector, points)
                      .map(reading -> CollectorDiagnostic.of(collectorId, reading, null));
    }

    private record PointKey(String collector, String point) {}

    private record Observation(long lastResponse, int failures, boolean abnormal, String error) {}

    public record DeviceHealth(String deviceId, String state, String error) {}

    /** Only automatic Modbus sources contribute. A valid exception frame proves the unit responded. */
    Optional<DeviceHealth> health(String deviceId) {
        long now = System.currentTimeMillis();
        boolean configured = false, reachable = false, abnormal = false;
        String error = null;
        for (Session session : sessions.values()) {
            if (!session.automatic || !"MODBUS_TCP".equals(session.config.provider())) continue;
            for (CollectorConfig collector : session.config.collectors()) {
                if (!deviceId.equals(collector.deviceId())) continue;
                for (PointConfig point : collector.points()) {
                    int period = point.period(collector);
                    if (period <= 0) continue;
                    configured = true;
                    Observation observation = session.observations.get(new PointKey(collector.id(), point.id()));
                    if (observation == null) continue;
                    long expiry = 3L * (period + 2L * session.config.requestTimeout());
                    if (observation.lastResponse() > 0 && observation.failures() < 3
                        && now - observation.lastResponse() <= expiry) reachable = true;
                    if (observation.abnormal()) {
                        abnormal = true;
                        if (error == null) error = observation.error();
                    }
                }
            }
        }
        return configured ? Optional.of(new DeviceHealth(deviceId,
            !reachable ? "offline" : abnormal ? "communicationError" : "online", error)) : Optional.empty();
    }

    private Mono<Void> synchronize(String deviceId) {
        return presence.synchronize(deviceId, () -> health(deviceId)
            .map(value -> !"offline".equals(value.state())).orElse(false));
    }

    private final class Session {
        private final ChannelConfig config;
        private final boolean automatic;
        private CollectorConnection client;
        private final AtomicBoolean trying = new AtomicBoolean();
        private final Sinks.Empty<Void> stopped = Sinks.empty();
        private final Disposable.Composite jobs = Disposables.composite();
        private final Map<PointKey, CollectorDiagnostic> latest = new ConcurrentHashMap<>();
        private final Sinks.Many<CollectorDiagnostic> observers = Sinks.many().multicast().directBestEffort();
        private final Map<PointKey, Observation> observations = new ConcurrentHashMap<>();

        Session(ChannelConfig config) {
            this.config = config;
            this.automatic = polling && config.enabled();
        }

        // Drivers allocate a lazy handle. A failed allocation must not turn an already committed
        // configuration into a failed save or prevent the next poll from retrying.
        private synchronized CollectorConnection connection() {
            if (jobs.isDisposed()) {
                throw new IllegalStateException("通道已停止");
            }
            if (client == null) {
                client = drivers.open(config);
            }
            return client;
        }

        // One manual read at a time. A stopped channel releases the temporary connection after the trial.
        Flux<PointReading> trial(CollectorConfig collector, List<? extends PointConfig> points) {
            return Flux.defer(() -> {
                if (!trying.compareAndSet(false, true)) {
                    return Flux.error(new BusinessException("该通道正在试读，请稍后重试", 409));
                }
                Flux<List<PointReading>> blocks = automatic
                    ? Flux.defer(() -> connection().readBlocks(collector, points))
                    : Flux.using(() -> drivers.open(config),
                                 connection -> connection.readBlocks(collector, points), CollectorConnection::close);
                return CollectorReadPlan.guard(blocks, points, config.requestTimeout())
                             .concatMapIterable(Function.identity())
                             .takeUntilOther(stopped.asMono())
                             .doFinally(signal -> trying.set(false));
            });
        }

        void start() {
            for (CollectorConfig collector : config.collectors()) {
                collector.points().stream()
                    .filter(point -> point.period(collector) > 0)
                    .collect(Collectors.groupingBy(point -> point.period(collector)))
                    .forEach((period, points) -> schedule(collector, period, points));
            }
        }

        private void schedule(CollectorConfig collector, int period, List<? extends PointConfig> points) {
            // Compile the block plan once. A slow poll skips missed ticks instead of queuing another poll.
            Flux<List<PointReading>> blocks = CollectorReadPlan.compile(
                () -> connection().readBlocks(collector, points), points, config.requestTimeout());
            Map<String, PointConfig> index = points.stream()
                .collect(Collectors.toUnmodifiableMap(PointConfig::id, Function.identity()));
            Mono<Void> cycle = blocks.concatMap(block -> report(collector, index, block), 0)
                                     .then()
                                     .onErrorResume(error -> {
                                         log.warn("数采轮询失败，通道 {}，采集器 {}", config.id(), collector.id(), error);
                                         return Mono.empty();
                                     });
            jobs.add(Flux.interval(Duration.ZERO, Duration.ofMillis(period))
                         .onBackpressureDrop()
                         .concatMap(tick -> cycle, 0)
                         .subscribe(ignored -> {}, error -> log.error("数采轮询终止，通道 {}，采集器 {}",
                                                                      config.id(), collector.id(), error)));
        }

        private Mono<Void> report(CollectorConfig collector, Map<String, PointConfig> index,
                                  List<PointReading> block) {
            if (jobs.isDisposed()) {
                return Mono.empty();
            }
            Mono<Void> state = Mono.empty();
            if ("MODBUS_TCP".equals(config.provider()) && collector.deviceId() != null
                && !collector.deviceId().isBlank()) {
                for (PointReading reading : block) {
                    PointKey key = new PointKey(collector.id(), reading.pointId());
                    observations.compute(key, (ignored, previous) -> {
                        boolean response = "GOOD".equals(reading.quality()) || "PROTOCOL_ERROR".equals(reading.quality())
                            || reading.raw() != null;
                        long lastResponse = response ? reading.timestamp() : previous == null ? 0 : previous.lastResponse();
                        int failures = response ? 0 : previous == null ? 1 : previous.failures() + 1;
                        boolean abnormal = "IO_ERROR".equals(reading.quality()) || "TIMEOUT".equals(reading.quality())
                            || "PROTOCOL_ERROR".equals(reading.quality())
                            || "DECODE_ERROR".equals(reading.quality()) && reading.raw() == null;
                        return new Observation(lastResponse, failures, abnormal, reading.error());
                    });
                }
                state = synchronize(collector.deviceId()).onErrorResume(error -> {
                    log.warn("同步采集设备 {} 在线状态失败", collector.deviceId(), error);
                    return Mono.empty();
                });
            }
            return state.then(Mono.defer(() -> devices.report(config, collector, index, block)))
                .timeout(Duration.ofMillis(config.requestTimeout()))
                .onErrorResume(error -> {
                    log.warn("数采上报失败，通道 {}，采集器 {}：{}", config.id(), collector.id(), error.toString());
                    return Mono.just(block.stream()
                        .map(sample -> !"GOOD".equals(sample.quality()) ? sample
                            : new PointReading(sample.pointId(), sample.raw(), null, sample.timestamp(),
                                                "REPORT_ERROR", "设备消息上报失败，请检查物模型和服务日志"))
                        .toList());
                })
                .doOnNext(results -> results.forEach(result -> {
                    PointKey key = new PointKey(collector.id(), result.pointId());
                    CollectorDiagnostic row = latest.compute(key, (ignored, previous) -> {
                        Long lastGood = previous == null ? null : previous.lastGoodTime();
                        if ("GOOD".equals(result.quality())) {
                            lastGood = result.timestamp();
                        }
                        return CollectorDiagnostic.of(collector.id(), result, lastGood);
                    });
                    if (observers.currentSubscriberCount() > 0) {
                        synchronized (observers) {
                            observers.tryEmitNext(row);
                        }
                    }
                }))
                .then();
        }

        Flux<CollectorDiagnostic> diagnostics() {
            long now = System.currentTimeMillis();
            return Flux.fromIterable(config.collectors())
                .concatMap(collector -> Flux.fromIterable(collector.points())
                    .mapNotNull(point -> {
                        CollectorDiagnostic last = latest.get(new PointKey(collector.id(), point.id()));
                        long validity = (long) point.period(collector) + config.requestTimeout();
                        return last == null ? null : last.asOf(now, validity);
                    }));
        }

        synchronized void close() {
            jobs.dispose();
            stopped.tryEmitEmpty();
            if (client != null) {
                try {
                    client.close();
                } catch (RuntimeException error) {
                    log.warn("关闭采集通道 {} 失败", config.id(), error);
                }
            }
            if (automatic && "MODBUS_TCP".equals(config.provider())) {
                Flux.fromIterable(config.collectors()).mapNotNull(CollectorConfig::deviceId).distinct()
                    .concatMap(deviceId -> synchronize(deviceId).onErrorResume(error -> {
                        log.warn("清理采集设备 {} 会话失败", deviceId, error);
                        return Mono.empty();
                    })).subscribe();
            }
        }
    }
}
