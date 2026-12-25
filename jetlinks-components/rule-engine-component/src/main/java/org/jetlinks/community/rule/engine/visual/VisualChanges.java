package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualTransforms.*;

/** Translate old one-step mappings and ordered Pro message rules to the same operations. */
final class VisualChanges {
    private VisualChanges() {}

    static Map<String, Object> compile(String id, JsonNode raw) {
        if (raw.path("rules").isEmpty()) {
            return rule(id, raw.path("operation").asText("set"), raw.path("target").asText("value"),
                raw.path("field").asText("value"), raw.path("value").asText(""), raw.path("valueType").asText("auto"),
                raw.path("from").asText(""));
        }
        var rules = new ArrayList<Map<String, Object>>();
        for (var item : raw.path("rules")) {
            String op = item.path("t").asText("");
            String key = item.path("p").asText("");
            String to = item.path("to").asText("");
            String type = item.path("tot").asText("str");
            if (!"msg".equals(item.path("pt").asText("msg")) || !"str".equals(item.path("fromt").asText("str"))
                || item.path("reg").asBoolean()) throw new VisualFlowException(id, "rules", "仅支持消息内字段及文本替换");
            if ("set".equals(op) && "msg".equals(type)) op = "copy";
            String target = "move".equals(op) ? to : key;
            String field = "move".equals(op) ? key : to;
            rules.add(rule(id, op, target, field, to, type, item.path("from").asText("")));
        }
        return Map.of("rules", rules);
    }

    private static Map<String, Object> rule(String id, String op, String target, String field, String to, String type, String from) {
        if (!writablePath(target)) throw new VisualFlowException(id, "target", "目标限 value、payload 或 field_ 自定义字段");
        var rule = new LinkedHashMap<String, Object>();
        rule.put("operation", op);
        rule.put("target", target);
        switch (op) {
            case "copy", "move" -> {
                if (!path(field) || "move".equals(op) && !writablePath(field)) {
                    throw new VisualFlowException(id, "field", "字段不可读取或移动");
                }
                rule.put("field", field);
            }
            case "set", "change" -> {
                if ("change".equals(op)) {
                    if (from.isEmpty()) throw new VisualFlowException(id, "from", "请指定替换内容");
                    rule.put("from", from);
                }
                if (!Set.of("auto", "str", "num", "bool", "json", "date", "msg").contains(type)) {
                    throw new VisualFlowException(id, "valueType", "不支持的字段类型");
                }
                try {
                    render(to, Map.of());
                    if (!to.contains("{{") && !"msg".equals(type)) convert(to, type, Map.of("timestamp", 1));
                } catch (RuntimeException error) {
                    throw new VisualFlowException(id, "value", "值或模板格式错误");
                }
                if (!"auto".equals(type)) rule.put("valueType", type);
                rule.put("value", to);
            }
            case "delete" -> { }
            default -> throw new VisualFlowException(id, "operation", "不支持的修改操作");
        }
        return rule;
    }

    private static Object convert(String raw, String type, Map<String, Object> data) {
        String text = render(raw, data);
        return switch (type) {
            case "str" -> text;
            case "num" -> VisualConditions.number(null, "value", text);
            case "bool" -> {
                if (!Set.of("true", "false").contains(text)) throw new IllegalArgumentException();
                yield Boolean.valueOf(text);
            }
            case "json" -> json(text);
            case "date" -> data.get("timestamp");
            case "msg" -> Objects.requireNonNull(resolve(values(data), raw));
            default -> literal(text);
        };
    }

    @SuppressWarnings("unchecked")
    static void apply(Map<String, Object> config, Map<String, Object> data) {
        var rules = (List<Map<String, Object>>) config.getOrDefault("rules", List.of(config));
        for (var rule : rules) {
            String op = (String) rule.get("operation");
            String target = (String) rule.get("target");
            switch (op) {
                case "delete" -> put(data, target, null);
                case "copy", "move" -> {
                    String field = (String) rule.get("field");
                    Object value = Objects.requireNonNull(resolve(values(data), field));
                    if ("move".equals(op)) put(data, field, null);
                    put(data, target, value);
                }
                default -> {
                    Object value = convert((String) rule.get("value"), (String) rule.getOrDefault("valueType", "auto"), data);
                    if ("change".equals(op)) {
                        String text = Objects.requireNonNull(resolve(values(data), target)).toString();
                        value = text.replace((String) rule.get("from"), value.toString());
                        if (value.toString().length() > 4096) throw new IllegalArgumentException();
                    }
                    put(data, target, value);
                }
            }
        }
    }
}
