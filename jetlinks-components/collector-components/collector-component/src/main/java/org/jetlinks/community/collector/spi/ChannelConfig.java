package org.jetlinks.community.collector.spi;

import java.util.List;

/** Atomic snapshot. All durations are milliseconds. Implementations must be immutable. */
public interface ChannelConfig {
    String provider();

    String id();

    String name();

    int requestTimeout();

    boolean enabled();

    long version();

    ChannelConfig withVersion(long version);

    List<? extends CollectorConfig> collectors();

    default String messageAddress(CollectorConfig collector) {
        return "/data-collect/" + provider() + "/" + id() + "/" + collector.id();
    }
}
