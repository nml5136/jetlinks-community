package org.jetlinks.community.collector.opcua;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.collector.spi.PointGroup;

import java.util.List;

public record OpcUaChannel(String id, String name, String endpointUrl, String securityPolicy,
                           String profile,
                           @JsonProperty(required = true) int requestTimeout,
                           @JsonProperty(required = true) boolean enabled, long version,
                           List<PointGroup<OpcUaPoint>> collectors) implements ChannelConfig {

    public OpcUaChannel {
        collectors = List.copyOf(collectors);
    }

    @Override
    public String provider() {
        return OpcUaProvider.ID;
    }

    @Override
    public OpcUaChannel withVersion(long revision) {
        return new OpcUaChannel(id, name, endpointUrl, securityPolicy, profile,
                                requestTimeout, enabled, revision, collectors);
    }
}
