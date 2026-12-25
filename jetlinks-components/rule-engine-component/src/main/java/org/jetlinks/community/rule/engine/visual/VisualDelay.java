package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.random.RandomGenerator;
import java.util.regex.Pattern;

/** Per-job timing and fixed-window rate limit. Preview supplies the sample clock and a seeded generator. */
final class VisualDelay {
    private static final long MAX_WAIT = 86400000L;
    private static final Pattern DURATION = Pattern.compile("([0-9]{1,8})(ms|s|m|h|d)?");
    private final Map<Object, Window> windows = new HashMap<>();
    private record Window(long until, int count) {}

    static Map<String, Object> compile(String id, JsonNode node) {
        String mode = node.path("pauseType").asText("delay");
        var config = new LinkedHashMap<String, Object>();
        config.put("pauseType", mode);
        switch (mode) {
            case "delay" -> {
                var unit = units(id, node, "timeoutUnits");
                config.put("timeoutUnits", unit.name());
                config.put("timeout", number(id, node, "timeout", 1, MAX_WAIT / unit.getDuration().toMillis()));
            }
            case "delayv" -> { }
            case "random" -> {
                var unit = units(id, node, "randomUnits");
                long max = MAX_WAIT / unit.getDuration().toMillis();
                int first = number(id, node, "randomFirst", 0, max - 1);
                config.put("randomUnits", unit.name());
                config.put("randomFirst", first);
                config.put("randomLast", number(id, node, "randomLast", first + 1, max));
            }
            case "rate", "group" -> {
                var unit = units(id, node, "rateUnits");
                config.put("rateUnits", unit.name());
                config.put("rate", number(id, node, "rate", 1, 10000));
                config.put("nbRateUnits", number(id, node, "nbRateUnits", 1, MAX_WAIT / unit.getDuration().toMillis()));
                config.put("errorOnDrop", node.path("errorOnDrop").asBoolean(false));
                if (mode.equals("group")) {
                    String path = node.path("groupExpression").asText("").replaceFirst("^(?:\\$|msg)\\.", "");
                    if (!VisualTransforms.path(path)) throw new VisualFlowException(id, "groupExpression", "请选择分组字段");
                    config.put("groupExpression", path);
                }
            }
            default -> throw new VisualFlowException(id, "pauseType", "请选择有效的延迟或限流方式");
        }
        return config;
    }

    private static int number(String id, JsonNode node, String key, int min, long max) {
        String raw = node.path(key).asText("");
        if (raw.matches("[0-9]{1,8}")) {
            int n = Integer.parseInt(raw);
            if (n >= min && n <= max) return n;
        }
        throw new VisualFlowException(id, key, "请输入 " + min + " 到 " + max + " 之间的整数");
    }

    private static ChronoUnit units(String id, JsonNode node, String field) {
        String unit = node.path(field).asText("seconds").toUpperCase(Locale.ROOT);
        if (!Set.of("MILLIS", "SECONDS", "MINUTES", "HOURS", "DAYS").contains(unit)) {
            throw new VisualFlowException(id, field, "请选择毫秒、秒、分钟、小时或天");
        }
        return ChronoUnit.valueOf(unit);
    }

    static long unit(Map<String, Object> config, String field) {
        return ChronoUnit.valueOf(config.get(field).toString()).getDuration().toMillis();
    }

    static long duration(Object raw) {
        var matcher = DURATION.matcher(String.valueOf(raw));
        if (matcher.matches()) {
            long millis = Long.parseLong(matcher.group(1)) * switch (Objects.toString(matcher.group(2), "ms")) {
                case "s" -> 1000;
                case "m" -> 60000;
                case "h" -> 3600000;
                case "d" -> 86400000;
                default -> 1;
            };
            if (millis <= MAX_WAIT) return millis;
        }
        throw new IllegalArgumentException("delay 应为 0ms 到 1d 之间的时长");
    }

    // A negative value means the event was rate limited.
    long waitMillis(Map<String, Object> config, Map<String, Object> data, long time, RandomGenerator random) {
        return switch ((String) config.get("pauseType")) {
            case "delay" -> ((Number) config.get("timeout")).longValue() * unit(config, "timeoutUnits");
            case "delayv" -> duration(VisualTransforms.values(data).get("delay"));
            case "random" -> random.nextLong(((Number) config.get("randomFirst")).longValue(),
                ((Number) config.get("randomLast")).longValue()) * unit(config, "randomUnits");
            case "rate", "group" -> {
                Object key = config.containsKey("groupExpression")
                    ? VisualTransforms.resolve(VisualTransforms.values(data), (String) config.get("groupExpression")) : "";
                if (!VisualSamples.scalar(key)) throw new IllegalArgumentException("缺少分组字段");
                Window current = windows.get(key);
                if (current == null || current.until <= time) {
                    if (windows.size() >= 256) {
                        windows.values().removeIf(window -> window.until <= time);
                        if (windows.size() >= 256) yield -1;
                    }
                    long span = ((Number) config.get("nbRateUnits")).longValue() * unit(config, "rateUnits");
                    current = new Window(time + span, 0);
                }
                if (current.count >= ((Number) config.get("rate")).intValue()) yield -1;
                windows.put(key, new Window(current.until, current.count + 1));
                yield 0;
            }
            default -> throw new IllegalArgumentException("无效延迟模式");
        };
    }
}
