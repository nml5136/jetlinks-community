package org.jetlinks.community.collector.spi;

import java.util.Map;

public interface PointConfig {
    enum Kind {
        NUMBER, BIT, TEXT
    }

    String id();

    String name();

    String propertyId();

    String unit();

    Integer interval();

    Kind kind();

    default int period(CollectorConfig collector) {
        return interval() == null ? collector.interval() : interval();
    }

    default Map<String, Object> sampleAttributes() {
        return Map.of();
    }
}
