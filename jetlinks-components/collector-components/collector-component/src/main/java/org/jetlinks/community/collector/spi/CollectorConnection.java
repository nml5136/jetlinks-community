package org.jetlinks.community.collector.spi;

import reactor.core.publisher.Flux;

import java.util.List;

public interface CollectorConnection extends AutoCloseable {
    /**
     * Compile one group of points. Return a cold, repeatable publisher. Each subscription
     * reads once. Honour the channel timeout, release resources on cancel, and return
     * per-point quality for failed reads. A connection may serve concurrent groups.
     */
    Flux<List<PointReading>> readBlocks(CollectorConfig collector, List<? extends PointConfig> points);

    @Override
    void close();
}
