package org.jetlinks.community.collector.spi;

import java.util.List;
import java.util.Map;

public interface CollectorConfig {
    String id();

    String name();

    String deviceId();

    int interval();

    List<? extends PointConfig> points();

    /** Explicit public metadata only. Never include credentials. */
    default Map<String, Object> messageHeaders() {
        return Map.of();
    }
}
