package org.jetlinks.community.collector.s7;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.collector.spi.PointGroup;

import java.util.List;

public record S7Channel(String id, String name, String host, @JsonProperty(required = true) int port,
                        String controller, @JsonProperty(required = true) int rack,
                        @JsonProperty(required = true) int slot,
                        @JsonProperty(required = true) int requestTimeout,
                        @JsonProperty(required = true) boolean enabled, long version,
                        List<PointGroup<S7Point>> collectors) implements ChannelConfig {

    public S7Channel {
        collectors = List.copyOf(collectors);
    }

    @Override
    public String provider() {
        return S7Provider.ID;
    }

    @Override
    public S7Channel withVersion(long revision) {
        return new S7Channel(id, name, host, port, controller, rack, slot,
                             requestTimeout, enabled, revision, collectors);
    }
}
