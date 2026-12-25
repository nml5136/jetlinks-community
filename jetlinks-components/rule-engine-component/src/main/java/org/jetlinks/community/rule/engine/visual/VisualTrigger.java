package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Per topic, one pending trigger. A reset disarms the pending timer without emitting either value. */
final class VisualTrigger {
    enum Action { BEGIN, EXTEND, RESET, IGNORE }
    private final Map<String, Object> config;
    private Map<String, Object> original;
    private Map<String, Object> latest;

    VisualTrigger(Map<String, Object> config) {
        this.config = config;
    }

    static Map<String, Object> compile(String id, JsonNode raw) {
        var cfg = new LinkedHashMap<String, Object>();
        boolean pro = raw.hasNonNull("duration") && !raw.path("duration").asText().isBlank();
        String duration = raw.path(pro ? "duration" : "seconds").asText("1");
        String unit = pro ? raw.path("units").asText("ms") : "s";
        long multiplier = switch (unit) {
            case "ms" -> 1;
            case "s" -> 1000;
            case "min" -> 60000;
            case "hr" -> 3600000;
            default -> throw new VisualFlowException(id, "units", "请指定等待时间单位");
        };
        if (!duration.matches("-?[0-9]{1,8}")) throw new VisualFlowException(id, "duration", "等待时间必须是整数");
        long millis = Long.parseLong(duration) * multiplier;
        String behavior = raw.path("behavior").asText(!pro ? "restart" : millis < 0 ? "loop" : millis == 0
            ? "block" : raw.path("extend").asBoolean(false) ? "extend" : "once");
        if (!Set.of("restart", "extend", "once", "block", "loop").contains(behavior) || Math.abs(millis) > 86400000 ||
            millis == 0 && !"block".equals(behavior) || "loop".equals(behavior) && Math.abs(millis) < 1000) {
            throw new VisualFlowException(id, "duration", "最长等待一天，循环触发间隔至少一秒");
        }
        if (!pro && millis < 1) throw new VisualFlowException(id, "seconds", "等待秒数必须大于零");
        if (pro || raw.hasNonNull("behavior")) {
            cfg.put("behavior", behavior);
            cfg.put("waitMs", Math.abs(millis));
        } else cfg.put("seconds", duration);
        if ("topic".equals(raw.path("bytopic").asText())) cfg.put("bytopic", "topic");
        if (!raw.path("reset").asText("").isEmpty()) cfg.put("reset", raw.path("reset").asText());
        for (int i = 1; i <= 2; i++) {
            String op = "op" + i;
            String field = i == 1 ? "first" : "last";
            String pattern = raw.path(field).asText(raw.path(op).asText(i == 1 ? "1" : "0"));
            String type = raw.path(op + "type").asText("val");
            if (!Set.of("val", "pay", "payl", "nul", "str", "num", "bool", "json", "date").contains(type)) {
                throw new VisualFlowException(id, field, "不支持的触发数据类型");
            }
            try {
                VisualTransforms.render(pattern, Map.of());
                if ("json".equals(type) && !pattern.contains("{{")) VisualTransforms.json(pattern);
            } catch (IllegalArgumentException e) {
                throw new VisualFlowException(id, field, "请检查触发数据和模板字段");
            }
            if (!"val".equals(type)) cfg.put(field + "Type", type);
            cfg.put(field, pattern);
        }
        return cfg;
    }

    static String key(Map<String, Object> config, Map<String, Object> input) {
        return "topic".equals(config.get("bytopic")) ? String.valueOf(input.getOrDefault("topic", "")) : "";
    }

    long delay() {
        return config.containsKey("waitMs") ? ((Number) config.get("waitMs")).longValue()
            : Long.parseLong(config.get("seconds").toString()) * 1000L;
    }

    boolean mode(String name) { return name.equals(config.getOrDefault("behavior", "restart")); }

    synchronized Action accept(Map<String, Object> input) {
        if (Boolean.TRUE.equals(VisualTransforms.values(input).get("reset")) ||
            config.containsKey("reset") && config.get("reset").equals(String.valueOf(input.get("value")))) {
            original = latest = null;
            return Action.RESET;
        }
        latest = input;
        if (original != null && !mode("restart")) return mode("extend") ? Action.EXTEND : Action.IGNORE;
        original = input;
        return Action.BEGIN;
    }

    synchronized Map<String, Object> emit(boolean timeout, long time) {
        if (original == null) return Map.of();
        String field = timeout && !mode("loop") ? "last" : "first";
        String type = (String) config.getOrDefault(field + "Type", "val");
        String pattern = (String) config.get(field);
        var input = "payl".equals(type) ? latest : original;
        if (timeout && !mode("loop")) original = latest = null;
        if ("nul".equals(type) || pattern.isEmpty() && "val".equals(type)) return Map.of();
        String text = VisualTransforms.render(pattern, input);
        Object value = switch (type) {
            case "pay", "payl" -> input.getOrDefault("payload", input.get("value"));
            case "date" -> time;
            case "json" -> VisualTransforms.json(text);
            case "str" -> text;
            default -> VisualTransforms.literal(text);
        };
        if (value == null) return Map.of();
        var out = new LinkedHashMap<>(input);
        out.put("value", value);
        if (config.containsKey("behavior")) out.put("payload", value);
        return out;
    }
}
