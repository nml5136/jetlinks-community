package org.jetlinks.community.collector.modbus;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jetlinks.community.collector.spi.CollectorConfig;

import java.util.List;
import java.util.Map;

/** A Modbus unit, optionally bound to an activated Community device. */
public record ModbusCollector(String id,
                              String name,
                              @JsonProperty(required = true) int unitId,
                              String deviceId,
                              @JsonProperty(required = true) int interval,
                              List<ModbusPoint> points) implements CollectorConfig {

    public ModbusCollector {
        points = List.copyOf(points);
    }

    @Override
    public Map<String, Object> messageHeaders() {
        return Map.of("unitId", unitId);
    }
}
