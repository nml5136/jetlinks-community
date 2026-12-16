package org.jetlinks.community.collector.spi;

import reactor.core.publisher.Mono;
import reactor.pool.Pool;
import reactor.pool.PoolBuilder;
import reactor.pool.PooledRef;

import java.time.Duration;
import java.util.List;
import java.util.function.Function;

/**
 * One lazy session per endpoint. Each period group and a manual trial can enqueue one read.
 * A failed or cancelled operation invalidates its session before another caller can reuse it.
 */
public abstract class SerialCollectorConnection<C> implements CollectorConnection {
    private final Duration timeout;
    private final Pool<Session<C>> pool;

    protected SerialCollectorConnection(ChannelConfig config) {
        timeout = Duration.ofMillis(config.requestTimeout());
        int groups = config.collectors().stream()
            .mapToInt(group -> (int) group.points().stream().mapToInt(p -> p.period(group))
                .filter(period -> period > 0).distinct().count()).sum();
        pool = PoolBuilder.from(Mono.defer(this::create).timeout(timeout).map(Session::new))
            .sizeBetween(0, 1)
            .maxPendingAcquire(groups + 1)
            // The read deadline must not cancel transport cleanup. PLC4X waits for its
            // Netty worker group to shut down, which can outlast a short request.
            .destroyHandler(session -> disconnect(session.client))
            .buildPool();
    }

    /** Create an unconnected handle. Discovery, if needed, must release its own resources. */
    protected abstract Mono<C> create();

    protected abstract Mono<Void> connect(C client);

    protected abstract Mono<Void> disconnect(C client);

    protected final Mono<List<PointReading>> exchange(Function<C, Mono<List<PointReading>>> read) {
        return Mono.usingWhen(pool.acquire(), ref -> {
            Session<C> session = ref.poolable();
            Mono<Void> ready = session.connected ? Mono.empty()
                : connect(session.client).doOnSuccess(ignored -> session.connected = true);
            return ready.then(Mono.defer(() -> read.apply(session.client)));
        }, PooledRef::release, (ref, error) -> ref.invalidate(), PooledRef::invalidate)
        .timeout(timeout);
    }

    @Override
    public final void close() {
        pool.dispose();
    }

    private static final class Session<C> {
        final C client;
        boolean connected;

        Session(C client) {
            this.client = client;
        }
    }
}
