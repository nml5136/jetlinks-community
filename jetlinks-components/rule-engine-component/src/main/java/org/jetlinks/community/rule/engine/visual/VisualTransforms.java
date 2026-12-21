package org.jetlinks.community.rule.engine.visual;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Shared by the live worker and deterministic preview. Original identity and correlation fields stay immutable. */
public final class VisualTransforms {
    private static final Pattern VARIABLE = Pattern.compile("\\{\\{\\{?\\s*(?:msg\\.)?([\\p{L}\\p{N}_.]{1,256})\\s*}}}?");
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON = new com.fasterxml.jackson.databind.ObjectMapper(
        com.fasterxml.jackson.core.JsonFactory.builder().streamReadConstraints(
            com.fasterxml.jackson.core.StreamReadConstraints.builder().maxNestingDepth(12).maxNumberLength(64).build()).build())
        .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<String> FIELDS = Set.of("value", "quality", "timestamp", "times", "state", "deviceId",
        "productId", "unit", "event", "property", "deviceName", "messageId", "topic", "statusCode", "error", "status",
        "alarm", "firstAlarm", "pointId", "result", "payload");

    private VisualTransforms() {}

    static boolean readable(String key) {
        return FIELDS.contains(key) || writable(key);
    }

    static boolean writable(String key) {
        return "value".equals(key) || "payload".equals(key) || key.matches("field_[A-Za-z][A-Za-z0-9_]{0,31}");
    }

    public static Map<String, Object> publicData(Map<String, Object> data) {
        Map<String, Object> safe = new LinkedHashMap<>();
        data.forEach((key, value) -> {
            if (readable(key) && VisualSamples.scalar(value)) {
                safe.put(key, value);
            }
        });
        return safe;
    }

    // Only values produced by a validated transformation can add application-defined fields.
    // Transport handles, lease IDs, headers and permission-bearing references stay in the envelope.
    public static Map<String, Object> values(Map<String, Object> data) {
        var values = publicData(data);
        if (data.get("fields") instanceof Map<?, ?> fields) {
            fields.forEach((k, v) -> {
                if (k instanceof String key && custom(key)) values.put(key, v);
            });
        }
        for (String key : List.of("value", "payload", "result")) {
            if (data.get(key) instanceof List<?> || data.get(key) instanceof Map<?, ?> ||
                data.get(key) instanceof String text && text.length() <= 8192) {
                values.put(key, data.get(key));
            }
        }
        return values;
    }

    private static boolean custom(String key) {
        return !readable(key) && key.matches("[\\p{L}][\\p{L}\\p{N}_]{0,62}")
            && !Set.of("constructor", "prototype", "headers", "authorization", "credentials", "password",
                       "token", "fields", "source", "resource", "contextId", "origin").contains(key);
    }

    public static Map<String, Object> result(Map<String, Object> input, Object value) {
        var data = new LinkedHashMap<>(input);
        data.remove("fields");
        if (value instanceof Map<?, ?> row) {
            var fields = new LinkedHashMap<String, Object>();
            row.forEach((name, item) -> {
                if (!(name instanceof String key)) throw new IllegalArgumentException("结果字段名必须是字符串");
                if (writable(key)) {
                    if (item == null) data.remove(key);
                    else data.put(key, item);
                } else if (custom(key)) {
                    fields.put(key, item);
                }
            });
            if (!fields.isEmpty()) data.put("fields", fields);
        } else {
            data.put("value", value);
        }
        return data;
    }

    public static Object resolve(Map<String, Object> values, String path) {
        Object value = values;
        for (String part : path.split("\\.")) {
            value = value instanceof Map<?, ?> map ? map.get(part) : null;
        }
        return value;
    }

    static boolean path(String path) {
        return path != null && path.matches("[\\p{L}][\\p{L}\\p{N}_]{0,62}(?:\\.[\\p{L}][\\p{L}\\p{N}_]{0,62}){0,4}");
    }

    /** Preserve numbers and booleans for a single variable in a structured JSON template. */
    public static Object variable(String template, Map<String, Object> data) {
        var match = VARIABLE.matcher(template);
        if (match.matches() && path(match.group(1))) return resolve(values(data), match.group(1));
        return render(template, data);
    }

    public static String render(String template, Map<String, Object> data) {
        var fields = values(data);
        String text = VARIABLE.matcher(template).replaceAll(m -> {
            if (!path(m.group(1))) {
                throw new IllegalArgumentException("不可用的模板字段");
            }
            Object value = resolve(fields, m.group(1));
            return Matcher.quoteReplacement(value instanceof Map<?, ?> || value instanceof List<?>
                ? JSON.valueToTree(value).toString() : Objects.toString(value, ""));
        });
        if (text.length() > 4096) {
            throw new IllegalArgumentException("模板结果超过限制");
        }
        return text;
    }

    static Object json(String text) {
        try {
            return Objects.requireNonNull(JSON.readValue(text, Object.class));
        } catch (Exception e) {
            throw new IllegalArgumentException("JSON 内容不正确");
        }
    }

    static boolean writablePath(String path) {
        return path(path) && writable(path.split("\\.", 2)[0]) && Arrays.stream(path.split("\\."))
            .noneMatch(part -> Set.of("prototype", "constructor").contains(part));
    }

    @SuppressWarnings("unchecked")
    static void put(Map<String, Object> data, String path, Object value) {
        if (!writablePath(path)) throw new IllegalArgumentException("字段不可修改");
        String[] parts = path.split("\\.");
        for (int i = 0; i < parts.length - 1; i++) {
            var old = data.get(parts[i]);
            var copy = old instanceof Map<?, ?> ? new LinkedHashMap<>((Map<String, Object>) old)
                : new LinkedHashMap<String, Object>();
            data.put(parts[i], copy);
            data = copy;
        }
        if (value == null) data.remove(parts[parts.length - 1]);
        else data.put(parts[parts.length - 1], value);
    }

    public static Object literal(String raw) {
        if ("true".equals(raw) || "false".equals(raw)) {
            return Boolean.valueOf(raw);
        }
        if (raw.matches("-?[0-9]{1,18}(?:\\.[0-9]{1,12})?")) {
            return new BigDecimal(raw);
        }
        return raw;
    }

    private static BigDecimal decimal(Object number) {
        return new BigDecimal(number.toString(), MathContext.DECIMAL64);
    }

    public static Map<String, Object> apply(VisualNode type, String id, Map<String, Object> config, Map<String, Object> input) {
        var data = new LinkedHashMap<>(input);
        String target = (String) config.get("target");
        try {
            switch (type) {
                case FUNCTION -> data.put(target, VisualExpression.parse(id, (String) config.get("func")).apply(input));
                case TEMPLATE -> {
                    String pattern = (String) config.get("template");
                    String text = "plain".equals(config.get("syntax")) ? pattern : render(pattern, input);
                    put(data, target, "json".equals(config.get("output")) ? json(text) : text);
                }
                case CHANGE -> {
                    VisualChanges.apply(config, data);
                }
                case RANGE -> {
                    BigDecimal start = decimal(config.get("minIn")), end = decimal(config.get("maxIn"));
                    BigDecimal low = decimal(config.get("minOut")), high = decimal(config.get("maxOut"));
                    String property = (String) config.getOrDefault("property", "value");
                    BigDecimal ratio = decimal(resolve(values(input), property)).subtract(start).divide(end.subtract(start), MathContext.DECIMAL64);
                    if ("true".equals(config.get("clamp"))) {
                        ratio = ratio.max(BigDecimal.ZERO).min(BigDecimal.ONE);
                    } else if ("roll".equals(config.get("action")) && (ratio.signum() < 0 || ratio.compareTo(BigDecimal.ONE) > 0)) {
                        ratio = ratio.subtract(ratio.setScale(0, java.math.RoundingMode.FLOOR));
                    }
                    var mapped = low.add(ratio.multiply(high.subtract(low), MathContext.DECIMAL64));
                    if (Boolean.TRUE.equals(config.get("round"))) mapped = mapped.setScale(0, java.math.RoundingMode.HALF_UP);
                    put(data, property, mapped);
                }
                case INJECT -> {
                    String raw = (String) config.get("payload");
                    Object value = switch (config.get("payloadType").toString()) {
                        case "timestamp" -> data.get("timestamp");
                        case "number", "boolean" -> literal(raw);
                        case "json" -> json(raw);
                        default -> raw;
                    };
                    if (config.containsKey("topic")) data.put("topic", config.get("topic"));
                    data.put("value", value);
                    data.put("payload", value);
                }
                default -> { }
            }
            if (target != null && data.get(target) instanceof Number n && !Double.isFinite(n.doubleValue())) {
                throw new ArithmeticException();
            }
            return data;
        } catch (VisualFlowException error) {
            throw error;
        } catch (RuntimeException error) {
            throw new VisualFlowException(id, "value", "字段缺失、数值计算或模板渲染失败");
        }
    }
}
