package org.jetlinks.community.collector.opcua;

import org.eclipse.milo.opcua.stack.core.types.builtin.DataValue;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.jetlinks.community.collector.spi.NumericValue;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Set;

public record OpcUaPoint(String id, String name, String nodeId, String type,
                         BigDecimal scaleFactor, Integer scale, String unit, String propertyId,
                         Integer interval) implements PointConfig {

    @Override
    public Kind kind() {
        return "BOOLEAN".equals(type) ? Kind.BIT : "NUMBER".equals(type) ? Kind.NUMBER : Kind.TEXT;
    }

    NodeId node() {
        if (nodeId == null || nodeId.isBlank() || !nodeId.equals(nodeId.strip()) || nodeId.length() > 4096) {
            throw new IllegalArgumentException("请填写 NodeId");
        }
        try {
            NodeId node = NodeId.parse(nodeId);
            if (node.isNull() || node.getIdentifier().toString().isEmpty()) {
                throw new IllegalArgumentException();
            }
            return node;
        } catch (RuntimeException error) {
            throw new IllegalArgumentException("NodeId 无效，例如 ns=2;s=Temperature", error);
        }
    }

    void validate() {
        if (type == null || !Set.of("NUMBER", "BOOLEAN", "STRING", "DATETIME").contains(type)) {
            throw new IllegalArgumentException("不支持的 OPC UA 值类型");
        }
        NumericValue.validate(kind(), scaleFactor, scale);
    }

    PointReading decode(DataValue sample, long received) {
        var status = sample.getStatusCode();
        if (!status.isGood()) {
            return new PointReading(id, null, null, received, "IO_ERROR", "OPC UA " + status);
        }
        Object value = sample.getValue().getValue();
        if (value == null || value.getClass().isArray()) {
            return new PointReading(id, null, null, received, "DECODE_ERROR", "未返回标量值");
        }
        Object result;
        try {
            result = switch (type) {
                case "NUMBER" -> NumericValue.convert(value, scaleFactor, scale);
                case "BOOLEAN" -> (Boolean) value ? 1 : 0;
                case "STRING" -> (String) value;
                case "DATETIME" -> ((DateTime) value).getJavaInstant().toString();
                default -> throw new IllegalArgumentException();
            };
        } catch (RuntimeException error) {
            return new PointReading(id, null, null, received, "DECODE_ERROR", "节点值与类型不匹配或超出范围");
        }
        return new PointReading(id, value.toString(), result, received, "GOOD", null);
    }

    @Override
    public Map<String, Object> sampleAttributes() {
        return Map.of("nodeId", nodeId, "type", type);
    }
}
