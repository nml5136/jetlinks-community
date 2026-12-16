package org.jetlinks.community.collector.spi;

import java.util.List;

/** A logical point group when the protocol addresses the device at channel level. */
public record PointGroup<P extends PointConfig>(String id, String name, String deviceId, int interval,
                                                 List<P> points) implements CollectorConfig {
    public PointGroup {
        points = List.copyOf(points);
    }
}
