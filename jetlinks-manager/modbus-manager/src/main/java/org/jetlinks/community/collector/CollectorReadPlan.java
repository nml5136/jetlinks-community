package org.jetlinks.community.collector;

import lombok.extern.slf4j.Slf4j;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/** Contain failures of a single driver within one group and one polling cycle. */
@Slf4j
final class CollectorReadPlan {

    static Flux<List<PointReading>> compile(Supplier<Flux<List<PointReading>>> factory,
                                            List<? extends PointConfig> points, int timeout) {
        // Memoize only a successfully constructed cold plan, never its samples or an open error.
        Mono<Flux<List<PointReading>>> plan = Mono.fromSupplier(factory).cacheInvalidateIf(ignored -> false);
        return guard(plan.flatMapMany(blocks -> blocks), points, timeout);
    }

    static Flux<List<PointReading>> guard(Flux<List<PointReading>> blocks,
                                          List<? extends PointConfig> points, int timeout) {
        List<String> ids = points.stream().map(PointConfig::id).toList();
        return Flux.defer(() -> {
            Set<String> pending = new LinkedHashSet<>(ids);
            // Backpressure may include one device publication before the next driver read.
            return blocks.timeout(Duration.ofMillis(2L * timeout))
                .doOnNext(block -> {
                    if (block.isEmpty() || block.stream().anyMatch(sample -> !pending.contains(sample.pointId()))
                        || block.stream().map(PointReading::pointId).distinct().count() != block.size()) {
                        throw new IllegalStateException("驱动返回了空区块、未知点位或重复点位");
                    }
                    block.forEach(sample -> pending.remove(sample.pointId()));
                })
                .concatWith(Flux.defer(() -> missing(pending, "IO_ERROR", "驱动未返回点位")))
                .onErrorResume(error -> {
                    log.warn("采集驱动异常，剩余 {} 个点位", pending.size(), error);
                    return error instanceof TimeoutException
                        ? missing(pending, "TIMEOUT", "采集驱动超时")
                        : missing(pending, "IO_ERROR", "采集驱动异常，请检查服务日志");
                });
        });
    }

    private static Flux<List<PointReading>> missing(Set<String> pending, String quality, String message) {
        if (pending.isEmpty()) {
            return Flux.empty();
        }
        long now = System.currentTimeMillis();
        return Flux.just(pending.stream().map(id -> new PointReading(id, null, null, now, quality, message)).toList());
    }
}
