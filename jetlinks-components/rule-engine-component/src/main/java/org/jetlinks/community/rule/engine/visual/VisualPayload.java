package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.*;

/** Data codecs shared by the network nodes. Routing, credentials and cluster headers never become a payload. */
public final class VisualPayload {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int LIMIT = 4096;

    private VisualPayload() {}

    public static String text(Object value) {
        String text = value instanceof Map || value instanceof List ? JSON.valueToTree(value).toString() : Objects.toString(value, "");
        if (text.getBytes(StandardCharsets.UTF_8).length > LIMIT) throw new IllegalArgumentException("报文超过 4 KiB");
        return text;
    }

    public static String body(Map<String, Object> config, Map<String, Object> data) {
        if (Boolean.TRUE.equals(config.get("wholemsg"))) return text(VisualTransforms.values(data));
        return switch (config.getOrDefault("send", "value").toString()) {
            case "message" -> text(VisualTransforms.values(data));
            case "payload" -> text(data.getOrDefault("payload", data.get("value")));
            case "template" -> text(VisualTransforms.render((String) config.get("body"), data));
            default -> text(data.get("value"));
        };
    }

    public static byte[] encode(Map<String, Object> config, Map<String, Object> data) {
        String encoding = config.getOrDefault("encoding", "text").toString();
        String send = config.getOrDefault("send", "value").toString();
        String value = !"text".equals(encoding) && Set.of("value", "payload").contains(send)
            && data.get(send) instanceof String raw ? raw : body(config, data);
        if (value.length() > LIMIT * 2) throw new IllegalArgumentException("编码报文过长");
        byte[] bytes = switch (encoding) {
            case "base64" -> Base64.getDecoder().decode(value);
            case "hex" -> HexFormat.of().parseHex(value);
            default -> value.getBytes(StandardCharsets.UTF_8);
        };
        if (bytes.length > LIMIT) throw new IllegalArgumentException("报文超过 4 KiB");
        return bytes;
    }

    /** Parse the structure first. A substituted value must never add JSON keys or change the envelope. */
    public static byte[] jsonBody(Map<String, Object> config, Map<String, Object> data) {
        Object value = switch (config.getOrDefault("send", "value").toString()) {
            case "message" -> VisualTransforms.values(data);
            case "payload" -> data.getOrDefault("payload", data.get("value"));
            case "template" -> interpolate(VisualTransforms.json((String) config.get("body")), data);
            default -> data.get("value");
        };
        return text(JSON.valueToTree(value).toString()).getBytes(StandardCharsets.UTF_8);
    }

    private static Object interpolate(Object value, Map<String, Object> data) {
        if (value instanceof String text) return VisualTransforms.variable(text, data);
        if (value instanceof List<?> array) return array.stream().map(item -> interpolate(item, data)).toList();
        if (value instanceof Map<?, ?> map) {
            var result = new LinkedHashMap<String, Object>();
            map.forEach((k, v) -> result.put(k.toString(), interpolate(v, data)));
            return result;
        }
        return value;
    }

    public static Object decode(String type, byte[] bytes) {
        if (bytes.length > LIMIT) throw new IllegalArgumentException("报文超过 4 KiB");
        return switch (type) {
            case "base64", "buffer", "bin" -> Base64.getEncoder().encodeToString(bytes);
            case "hex" -> HexFormat.of().formatHex(bytes);
            case "json", "obj" -> VisualTransforms.json(new String(bytes, StandardCharsets.UTF_8));
            case "auto" -> VisualTransforms.literal(new String(bytes, StandardCharsets.UTF_8));
            default -> new String(bytes, StandardCharsets.UTF_8);
        };
    }

    public static Map<String, Object> receive(Map<String, Object> config, byte[] bytes) {
        String type = Boolean.TRUE.equals(config.get("wholemsg")) ? "json" : config.getOrDefault("datatype", "auto").toString();
        Object value = decode(type, bytes);
        var data = new LinkedHashMap<String, Object>();
        data.put("timestamp", System.currentTimeMillis());
        data.put("value", value);
        data.put("payload", value);
        if (config.containsKey("topic")) data.put("topic", config.get("topic"));
        if (Boolean.TRUE.equals(config.get("wholemsg")) && value instanceof Map<?, ?>) {
            return VisualTransforms.result(data, value);
        }
        return data;
    }

    /** Decode errors are a single failed input. Do not terminate the underlying listener. */
    public static Map<String, Object> frame(Map<String, Object> config, byte[] bytes) {
        try {
            return receive(config, bytes);
        } catch (IllegalArgumentException invalid) {
            var event = new LinkedHashMap<String, Object>();
            event.put("timestamp", System.currentTimeMillis());
            event.put("_visualDecodeError", true);
            return event;
        }
    }

    static Map<String, String> options(String node, String field, String text, boolean header) {
        if (text == null || text.isBlank()) return Map.of();
        try {
            if (!(VisualTransforms.json(text) instanceof Map<?, ?> options) || options.size() > 20) {
                throw new IllegalArgumentException();
            }
            var converted = new LinkedHashMap<String, String>();
            for (var entry : options.entrySet()) {
                String key = entry.getKey().toString();
                if (!key.matches("[A-Za-z][A-Za-z0-9_\\-]{0,62}") || !VisualSamples.scalar(entry.getValue())) {
                    throw new IllegalArgumentException();
                }
                String lower = key.toLowerCase(Locale.ROOT);
                if (header && !(Set.of("accept", "content-type", "content-language", "cache-control", "etag",
                        "content-disposition").contains(lower) || lower.startsWith("x-") && !lower.startsWith("x-forwarded-"))) {
                    throw new IllegalArgumentException();
                }
                if (lower.matches(".*(token|cookie|authorization|password|api[-_]?key|secret).*")) {
                    throw new IllegalArgumentException();
                }
                String template = entry.getValue().toString();
                VisualTransforms.render(template, Map.of());
                if (template.chars().anyMatch(Character::isISOControl)) throw new IllegalArgumentException();
                converted.put(key, template);
            }
            return converted;
        } catch (IllegalArgumentException e) {
            throw new VisualFlowException(node, field, header ? "请填写有效的非敏感 HTTP 头 JSON 对象" : "请填写有效的参数 JSON 对象");
        }
    }

    public static Map<String, String> render(Map<String, Object> config, String name, Map<String, Object> message) {
        Map<String, String> rendered = new LinkedHashMap<>();
        if (config.get(name) instanceof Map<?, ?> templates) {
            templates.forEach((k, v) -> {
                String value = VisualTransforms.render(v.toString(), message);
                if (value.length() > 1024 || value.chars().anyMatch(Character::isISOControl)) {
                    throw new IllegalArgumentException("参数值过长或包含控制字符");
                }
                rendered.put(k.toString(), value);
            });
        }
        return rendered;
    }

    public static boolean topicMatches(String filter, String topic) {
        if (topic == null || topic.startsWith("$") || topic.length() > 256) return false;
        String[] pattern = filter.split("/", -1), parts = topic.split("/", -1);
        int i = 0;
        for (String segment : pattern) {
            if (segment.equals("#")) return true;
            if (i == parts.length || !segment.equals("+") && !segment.equals(parts[i])) return false;
            i++;
        }
        return i == parts.length;
    }
}
