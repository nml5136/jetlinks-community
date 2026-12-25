package org.jetlinks.community.collector.modbus;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.collector.spi.CollectorConfig;

import java.util.List;

/**
 * One TCP endpoint and its versioned point table. Times are in milliseconds.
 * Saving a channel replaces the complete aggregate, including its collectors.
 */
public record ModbusChannel(String id,
                            String name,
                            String host,
                            @JsonProperty(required = true) int port,
                            @JsonProperty(required = true) int requestTimeout,
                            @JsonProperty(required = true) int maxConcurrency,
                            @JsonProperty(required = true) int reconnectDelay,
                            @JsonProperty(required = true) boolean enabled,
                            long version,
                            List<ModbusCollector> collectors) implements ChannelConfig {

    public ModbusChannel {
        collectors = List.copyOf(collectors);
    }

    @Override
    public String provider() {
        return ModbusTcpProvider.ID;
    }

    @Override
    public String messageAddress(CollectorConfig collector) {
        return "/modbus/" + id + "/" + collector.id();
    }

    @Override
    public ModbusChannel withVersion(long revision) {
        return new ModbusChannel(id, name, host, port, requestTimeout, maxConcurrency,
                                 reconnectDelay, enabled, revision, collectors);
    }
}
