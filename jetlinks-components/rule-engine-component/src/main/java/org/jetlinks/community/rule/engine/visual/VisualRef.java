package org.jetlinks.community.rule.engine.visual;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.regex.Pattern;

/** Portable typed identifiers. Decoding never confers authority. The owner's catalogue checks each selection. */
public final class VisualRef {
    private static final Pattern REF = Pattern.compile("@[a-z]+(?::[a-zA-Z0-9_.-]{1,96}){1,6}");
    private VisualRef() {}

    /** Each selected device must have the same product, command and permission as the primary selection. */
    public static java.util.List<String> commands(String node, java.util.Map<String, Object> config) {
        String resource = (String) config.get("resource");
        String[] ref = parts(resource, "m", 5, node, "resource");
        if (!(config.get("deviceIds") instanceof java.util.List<?> ids)) return java.util.List.of(resource);
        return ids.stream().map(id -> "@m:" + ref[1] + ":" + id + ":" + ref[3] + ":" + ref[4]).toList();
    }

    public static boolean valid(String value) {
        return VisualRuleProperties.segment(value) || value != null && value.length() <= 480 && REF.matcher(value).matches();
    }

    public static String unit(String unit) {
        return unit == null || unit.isBlank() ? "-" :
            Base64.getUrlEncoder().withoutPadding().encodeToString(unit.getBytes(StandardCharsets.UTF_8));
    }

    public static String[] parts(String ref, String prefix, int length, String node, String field) {
        String[] tokens = ref == null ? new String[0] : ref.split(":", -1);
        if (tokens.length != length || !tokens[0].equals("@" + prefix) || !valid(ref)) {
            throw new VisualFlowException(node, field, "请选择有效的资源");
        }
        return tokens;
    }

    static VisualRuleProperties.Source device(String ref, String node) {
        boolean property = ref.startsWith("@p:");
        var p = parts(ref, property ? "p" : "d", property ? 5 : 3, node, "source");
        String unit = null;
        if (property && !p[4].equals("-")) {
            try {
                unit = new String(Base64.getUrlDecoder().decode(p[4]), StandardCharsets.UTF_8);
                if (!unit(unit).equals(p[4]) || unit.chars().anyMatch(Character::isISOControl)) {
                    throw new IllegalArgumentException();
                }
            } catch (IllegalArgumentException error) {
                throw new VisualFlowException(node, "source", "属性单位无效，请重新选择");
            }
        }
        return new VisualRuleProperties.Source(p[1], p[2], property ? p[3] : "_", p[2], unit);
    }

    static VisualRuleProperties.Event event(String ref, String node) {
        var p = parts(ref, "e", 5, node, "source");
        return new VisualRuleProperties.Event("@d:" + p[1] + ":" + p[2], p[3], p[4].equals("-") ? null : p[4], p[3]);
    }

    static VisualRuleProperties.Alarm alarm(String ref, String node, boolean write) {
        if (write) {
            var p = ref.split(":", 3);
            if (p.length == 3 && p[0].equals("@a") &&
                (VisualRuleProperties.segment(p[2]) || p[2].startsWith("@p:"))) {
                return new VisualRuleProperties.Alarm(p[2], p[1], p[1], true);
            }
            throw new VisualFlowException(node, "alarm", "缺少告警与属性的关联");
        }
        var p = parts(ref, "s", 4, node, "alarm");
        return new VisualRuleProperties.Alarm("@d:" + p[2] + ":" + p[3], p[1], p[1], false);
    }

    public static boolean template(Object channel) {
        return channel instanceof String ref && ref.startsWith("@t:");
    }
}
