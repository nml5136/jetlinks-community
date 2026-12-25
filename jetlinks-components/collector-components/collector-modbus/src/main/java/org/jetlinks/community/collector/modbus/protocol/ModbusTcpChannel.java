package org.jetlinks.community.collector.modbus.protocol;

import org.jetlinks.community.collector.spi.CollectorConfig;
import org.jetlinks.community.collector.spi.CollectorConnection;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusChannel;
import org.jetlinks.community.collector.modbus.ModbusCollector;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Signal;
import reactor.core.scheduler.Schedulers;
import reactor.pool.Pool;
import reactor.pool.PoolAcquireTimeoutException;
import reactor.pool.PoolBuilder;
import reactor.pool.PooledRef;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * 单个端点的只读主站。按需建立连接，超时、取消、应答失配后销毁对应连接，避免迟到的响应污染下一次读取。
 * 配置变更时由调度器关闭旧通道，再用新配置创建实例。
 */
public final class ModbusTcpChannel implements CollectorConnection {
    private final ModbusChannel config;
    private final Pool<ModbusProtocol> pool;
    private final Set<ModbusProtocol> connections = ConcurrentHashMap.newKeySet();
    private final Duration timeout;
    private final Map<Integer, Long> unitRetryAfter = new ConcurrentHashMap<>();
    private volatile long connectRetryAfter = System.nanoTime();

    public ModbusTcpChannel(ModbusChannel config) {
        this.config = config;
        this.timeout = Duration.ofMillis(config.requestTimeout());
        // 每个周期任务同时只排一个区块，外加一次手动读。不同通道独立排队。
        int tasks = config.collectors().stream()
            .mapToInt(collector -> (int) collector.points().stream()
                .mapToInt(point -> point.period(collector))
                .filter(period -> period > 0)
                .distinct()
                .count())
            .sum();
        this.pool = PoolBuilder
            .from(Mono.fromSupplier(this::allocate))
            .sizeBetween(0, config.maxConcurrency())
            .maxPendingAcquire(tasks + 1)
            .destroyHandler(connection -> Mono.fromRunnable(() -> destroy(connection)))
            .buildPool();
    }

    public static void validate(ModbusPoint point) {
        ModbusPointCodec.of(point);
    }

    @Override
    public Flux<List<PointReading>> readBlocks(CollectorConfig collector, List<? extends PointConfig> points) {
        return readBlocks((ModbusCollector) collector, points.stream().map(ModbusPoint.class::cast).toList());
    }

    /** 调度器传入一个采集器的同周期点位。单帧失败按点返回质量，后续区块继续读取。 */
    public Flux<PointReading> read(ModbusCollector collector, List<ModbusPoint> points) {
        return readBlocks(collector, points).concatMapIterable(readings -> readings);
    }

    /** 预先确定分帧边界，每次订阅重新读数。采集器可按帧上报，无需等待其余区块。 */
    public Flux<List<PointReading>> readBlocks(ModbusCollector collector, List<ModbusPoint> points) {
        return Flux.fromIterable(ModbusBlock.plan(points))
                   .concatMap(block -> exchange(collector.unitId(), block)
                       .map(block::decode)
                       .onErrorResume(error -> Mono.just(block.failure(error))), 0);
    }

    private Mono<byte[]> exchange(int unit, ModbusBlock block) {
        // concatMap 可以提前订阅下一帧。等下游确实请求数据再借连接、开始计时。
        return Mono.<Long>create(sink -> sink.onRequest(n -> sink.success(System.nanoTime())))
                   .flatMap(start -> Mono.usingWhen(
                       pool.acquire(timeout),
                       ref -> readFrame(ref.poolable(), unit, block, start + timeout.toNanos()),
                       PooledRef::release,
                       (ref, error) -> onFailure(ref, unit, error),
                       PooledRef::invalidate));
    }

    private Mono<byte[]> readFrame(ModbusProtocol connection, int unit, ModbusBlock block, long deadline) {
        long now = System.nanoTime();
        if (!connection.connected() && connectRetryAfter - now > 0) {
            return Mono.error(new ReconnectBackoff("Modbus 通道重连退避中"));
        }
        if (unitRetryAfter.getOrDefault(unit, now) - now > 0) {
            return Mono.error(new ReconnectBackoff("Modbus 从站重连退避中"));
        }
        if (deadline - now <= 0) {
            return Mono.error(new PoolAcquireTimeoutException(timeout));
        }
        // 取连接与网络往返共享时限。取消会关闭阻塞读中的 socket，将异常作为信号交给仍活跃的订阅。
        return Mono.fromSupplier(() -> {
            try {
                return Signal.next(connection.read(config, unit, block));
            } catch (IOException e) {
                return Signal.<byte[]>error(e);
            }
        }).subscribeOn(Schedulers.boundedElastic())
          .<byte[]>dematerialize()
          .timeout(Duration.ofNanos(deadline - now));
    }

    private Mono<Void> onFailure(PooledRef<ModbusProtocol> ref, int unit, Throwable error) {
        // 未发送请求或收到完整的从站异常帧，仍可保持流同步。
        if (error instanceof ModbusProtocol.SlaveException || error instanceof ReconnectBackoff
            || error instanceof PoolAcquireTimeoutException) {
            return ref.release();
        }
        long retry = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.reconnectDelay());
        if (ref.poolable().connected()) {
            // 已连接的网关后面可能有多个从站，慢从站不阻断其他从站重连。
            unitRetryAfter.put(unit, retry);
        } else {
            connectRetryAfter = retry;
        }
        return ref.invalidate();
    }

    private static final class ReconnectBackoff extends IllegalStateException {
        ReconnectBackoff(String message) {
            super(message);
        }
    }

    private ModbusProtocol allocate() {
        ModbusProtocol connection = new ModbusProtocol();
        connections.add(connection);
        if (pool.isDisposed()) {
            destroy(connection);
            throw new IllegalStateException("Modbus 通道已关闭");
        }
        return connection;
    }

    private void destroy(ModbusProtocol connection) {
        connection.close();
        connections.remove(connection);
    }

    @Override
    public void close() {
        pool.dispose();
        // 除空闲连接外，还需立即中断已经借出、正在等待从站应答的连接。
        connections.forEach(ModbusProtocol::close);
    }
}
