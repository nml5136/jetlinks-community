package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

final class VisualFields {
    private static final Set<String> READABLE = Set.of("value", "quality", "unit", "state", "event", "property",
                                                        "timestamp", "times", "deviceName", "productId");
    private VisualFields() {}

    static Map<String, Object> mapping(String id, JsonNode node) {
        String field = node.path("field").asText("");
        String target = node.path("target").asText("");
        if (!READABLE.contains(field) || !target.matches("field_[a-zA-Z][a-zA-Z0-9_]{0,31}")) {
            throw new VisualFlowException(id, "target", "请选择允许的字段，新字段名须以 field_ 开头，并以字母开始命名");
        }
        return Map.of("field", field, "target", target);
    }

    static Map<String, Object> copy(Map<String, Object> config, Map<String, Object> data) {
        String target = (String) config.get("target");
        Object value = data.get(config.get("field"));
        if (value == null || data.containsKey(target)) {
            return Map.of();
        }
        Map<String, Object> output = new HashMap<>(data);
        output.put(target, value);
        return output;
    }
}
