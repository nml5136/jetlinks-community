package org.jetlinks.community.collector.s7;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.plc4x.java.api.model.PlcTag;
import org.apache.plc4x.java.s7light.readwrite.tag.S7PlcTagHandler;
import org.jetlinks.community.collector.spi.NumericValue;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Set;

public record S7Point(String id, String name, String area, Integer dbNumber,
                      @JsonProperty(required = true) int offset, Integer bitOffset,
                      String type, Integer length, BigDecimal scaleFactor, Integer scale,
                      String unit, String propertyId, Integer interval) implements PointConfig {

    private static final Map<String, Integer> WIDTH = Map.of(
        "BOOL", 1, "SINT", 1, "USINT", 1, "INT", 2, "UINT", 2, "DINT", 4, "UDINT", 4, "REAL", 4, "LREAL", 8);

    @Override
    public Kind kind() {
        return "BOOL".equals(type) ? Kind.BIT : "STRING".equals(type) ? Kind.TEXT : Kind.NUMBER;
    }

    String address() {
        String region = "DB".equals(area) ? "DB" + dbNumber + ":" : area;
        return region + offset + (bitOffset == null ? "" : "." + bitOffset);
    }

    PlcTag tag() {
        return new S7PlcTagHandler().parseTag("%" + address() + ":" + type + (length == null ? "" : "(" + length + ")"));
    }

    void validate() {
        if (area == null || !Set.of("DB", "M", "I", "Q").contains(area)) {
            throw new IllegalArgumentException("请选择 DB、M、I 或 Q 区");
        }
        if ("DB".equals(area) ? dbNumber == null || dbNumber < 1 || dbNumber > 64000 : dbNumber != null) {
            throw new IllegalArgumentException("仅 DB 区需要数据块编号，范围为 1–64000");
        }
        if (type == null || !WIDTH.containsKey(type) && !"STRING".equals(type)) {
            throw new IllegalArgumentException("不支持的 S7 类型");
        }
        if (kind() == Kind.BIT ? bitOffset == null || bitOffset < 0 || bitOffset > 7 : bitOffset != null) {
            throw new IllegalArgumentException("仅 BOOL 需要位偏移，范围为 0–7");
        }
        if (kind() == Kind.TEXT ? !"DB".equals(area) || length == null || length < 1 || length > 254 : length != null) {
            throw new IllegalArgumentException("STRING 仅支持 DB 区，长度为 1–254");
        }
        int width = length == null ? WIDTH.get(type) : length + 2;
        if (offset < 0 || offset > 2097152 - width) {
            throw new IllegalArgumentException("字节偏移或末地址越界");
        }
        NumericValue.validate(kind(), scaleFactor, scale);
        try {
            tag();
        } catch (RuntimeException error) {
            throw new IllegalArgumentException("S7 地址或类型无效", error);
        }
    }

    PointReading decode(Object value, long now) {
        Object result;
        if (kind() == Kind.NUMBER) {
            result = NumericValue.convert(value, scaleFactor, scale);
        } else if (kind() == Kind.BIT && value instanceof Boolean bit) {
            result = bit ? 1 : 0;
        } else if (kind() == Kind.TEXT && value instanceof String text) {
            result = text;
        } else {
            throw new IllegalArgumentException("S7 类型不匹配");
        }
        return new PointReading(id, value.toString(), result, now, "GOOD", null);
    }

    @Override
    public Map<String, Object> sampleAttributes() {
        return Map.of("address", address(), "type", type);
    }
}
