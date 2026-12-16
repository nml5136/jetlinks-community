package org.jetlinks.community.collector.modbus;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jetlinks.community.collector.spi.PointConfig;

import java.math.BigDecimal;
import java.util.Map;

/** Address is the zero-based PDU offset, not the printed reference number. */
public record ModbusPoint(String id,
                          String name,
                          String function,
                          @JsonProperty(required = true) int address,
                          @JsonProperty(required = true) int quantity,
                          String type,
                          String endian,
                          String endianIn,
                          boolean unsigned,
                          Integer readIndex,
                          BigDecimal scaleFactor,
                          Integer scale,
                          BigDecimal min,
                          BigDecimal max,
                          String unit,
                          String propertyId,
                          Integer interval) implements PointConfig {

    @Override
    public Kind kind() {
        return switch (type) {
            case "bits" -> quantity == 1 ? Kind.BIT : Kind.TEXT;
            case "hex" -> Kind.TEXT;
            default -> Kind.NUMBER;
        };
    }

    @Override
    public Map<String, Object> sampleAttributes() {
        return Map.of("function", function, "address", address, "quantity", quantity);
    }
}
