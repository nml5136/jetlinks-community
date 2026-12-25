package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class VisualConditions {
    private static final Pattern NUMBER = Pattern.compile("-?[0-9]{1,18}(?:\\.[0-9]{1,12})?");
    private static final Pattern FILTER = Pattern.compile(
        "(?i)select +\\* +from +this(?: +where +([a-zA-Z_][a-zA-Z_0-9]{0,63}) *(>=|<=|<>|=|>|<) *(" +
            NUMBER.pattern() + "))?");
    private static final Set<String> OPERATORS = Set.of("eq", "neq", "lt", "lte", "gt", "gte");
    private static final Set<String> UNARY = Set.of("true", "false", "null", "nnull", "empty", "nempty");

    static BigDecimal number(String nodeId, String field, String value) {
        if (!NUMBER.matcher(value).matches()) {
            throw new VisualFlowException(nodeId, field, "请输入有效的十进制数值");
        }
        return new BigDecimal(value);
    }

    static String sql(String id, String sql) {
        if (!simple(sql)) {
            String safe = VisualSql.messageQuery(id, sql);
            VisualQuery.create(id, safe);
            return safe;
        }
        return sql;
    }

    static boolean simple(String sql) { return FILTER.matcher(sql).matches(); }

    static Map<String, Object> branches(String id, JsonNode node) {
        String property = node.path("property").asText("").replaceFirst("^msg\\.", "");
        if (!VisualTransforms.path(property) || !"msg".equals(node.path("propertyType").asText("msg"))) {
            throw new VisualFlowException(id, "property", "请输入消息字段路径");
        }
        JsonNode rules = node.path("rules");
        if (!rules.isArray() || rules.isEmpty() || rules.size() > 8
            || node.path("outputs").asInt(rules.size()) != rules.size()) {
            throw new VisualFlowException(id, "rules", "需要 1 到 8 条条件，输出口数量应与条件一致");
        }
        String checkAll = node.path("checkall").asText("false");
        if (!Set.of("true", "false").contains(checkAll)) {
            throw new VisualFlowException(id, "checkall", "请选择是否匹配所有条件");
        }
        List<Map<String, String>> conditions = new ArrayList<>();
        for (JsonNode rule : rules) {
            String op = rule.path("t").asText("");
            String type = rule.path("vt").asText("str");
            String value = rule.path("v").asText("");
            if (UNARY.contains(op) || "else".equals(op) && conditions.size() == rules.size() - 1) {
                conditions.add(Map.of("t", op));
            } else if ("btwn".equals(op)) {
                String upper = rule.path("v2").asText("");
                if (number(id, "rules", value).compareTo(number(id, "rules", upper)) > 0) {
                    throw new VisualFlowException(id, "rules", "区间下限不能超过上限");
                }
                conditions.add(Map.of("t", op, "vt", "num", "v", value, "v2", upper));
            } else if (Set.of("cont", "hask", "regex").contains(op)) {
                if ("regex".equals(op)) {
                    try {
                        if (value.length() > 128) throw new IllegalArgumentException();
                        Pattern.compile(value);
                    } catch (IllegalArgumentException | StackOverflowError ex) {
                        throw new VisualFlowException(id, "rules", "请使用不超过 128 字符的有效正则表达式");
                    }
                }
                conditions.add(Map.of("t", op, "v", value, "vt", "str", "case", rule.path("case").asText("false")));
            } else if (OPERATORS.contains(op) && "msg".equals(type) && VisualTransforms.path(value)) {
                conditions.add(Map.of("t", op, "vt", type, "v", value));
            } else if (OPERATORS.contains(op) && Set.of("num", "str", "bool").contains(type)) {
                if ("num".equals(type)) {
                    number(id, "rules", value);
                } else if (!Set.of("eq", "neq").contains(op)
                    || ("bool".equals(type) && !Set.of("true", "false").contains(value))) {
                    throw new VisualFlowException(id, "rules", "字符串和布尔值仅支持相等或不等");
                }
                conditions.add(Map.of("t", op, "vt", type, "v", value));
            } else {
                throw new VisualFlowException(id, "rules", "条件或值类型不支持，else 只能在末尾");
            }
        }
        return Map.of("property", property, "checkall", Boolean.parseBoolean(checkAll), "rules", conditions);
    }

    @SuppressWarnings("unchecked")
    static List<Integer> ports(Map<String, Object> config, Map<String, Object> data) {
        List<Map<String, String>> rules = (List<Map<String, String>>) config.get("rules");
        var values = VisualTransforms.values(data);
        Object value = VisualTransforms.resolve(values, config.get("property").toString());
        List<Integer> ports = new ArrayList<>();
        // A value of the wrong type is missing data, not proof of the opposite condition.
        boolean comparable = false;
        for (int i = 0; i < rules.size(); i++) {
            Map<String, String> rule = rules.get(i);
            String op = rule.get("t");
            String type = rule.getOrDefault("vt", "");
            Object expected = rule.get("v");
            if ("msg".equals(type)) {
                expected = VisualTransforms.resolve(values, expected.toString());
                type = expected instanceof Number ? "num" : expected instanceof Boolean ? "bool" : "str";
                if (!VisualSamples.scalar(expected)) continue;
            }
            comparable |= UNARY.contains(op) || "hask".equals(op) && value instanceof Map || switch (type) {
                case "num" -> value instanceof Number n && Double.isFinite(n.doubleValue());
                case "str" -> value instanceof String;
                case "bool" -> value instanceof Boolean;
                default -> false;
            };
            boolean matches = switch (op) {
                case "else" -> value != null && ports.isEmpty() && (comparable || rules.size() == 1);
                case "true" -> Boolean.TRUE.equals(value);
                case "false" -> Boolean.FALSE.equals(value);
                case "null" -> value == null;
                case "nnull" -> value != null;
                case "empty" -> empty(value);
                case "nempty" -> !empty(value);
                case "hask" -> value instanceof Map<?, ?> map && map.containsKey(expected);
                case "cont" -> value instanceof String text && text.contains(expected.toString());
                case "regex" -> value instanceof String text && matchesRegex(text, rule);
                case "btwn" -> compare(value, "gte", "num", rule.get("v")) && compare(value, "lte", "num", rule.get("v2"));
                default -> compare(value, op, type, String.valueOf(expected));
            };
            if (matches) {
                ports.add(i);
                if (!Boolean.TRUE.equals(config.get("checkall"))) {
                    break;
                }
            }
        }
        return ports;
    }

    private static boolean empty(Object value) {
        return value == null || "".equals(value) || value instanceof List<?> list && list.isEmpty()
            || value instanceof Map<?, ?> map && map.isEmpty();
    }

    private static boolean matchesRegex(String value, Map<String, String> rule) {
        // Bound matcher backtracking independently of the expression's length.
        int flags = Boolean.parseBoolean(rule.get("case")) ? Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE : 0;
        try {
            return Pattern.compile(rule.get("v"), flags).matcher(new BoundedText(value)).matches();
        } catch (StackOverflowError | IllegalStateException ex) {
            return false;
        }
    }

    private static final class BoundedText implements CharSequence {
        private final String value;
        private int budget = 32768;
        BoundedText(String value) { this.value = value; }
        public int length() { return value.length(); }
        public char charAt(int index) {
            if (--budget < 0) throw new IllegalStateException();
            return value.charAt(index);
        }
        public CharSequence subSequence(int start, int end) { return value.subSequence(start, end); }
        public String toString() { return value; }
    }

    private static boolean compare(Object actual, String op, String type, String expected) {
        if (actual == null) {
            return false;
        }
        int cmp;
        if ("num".equals(type) && actual instanceof Number) {
            try {
                cmp = new BigDecimal(actual.toString()).compareTo(new BigDecimal(expected));
            } catch (NumberFormatException ignored) {
                return false;
            }
        } else if ("bool".equals(type) && actual instanceof Boolean || "str".equals(type) && actual instanceof String) {
            cmp = actual.toString().compareTo(expected);
        } else {
            return false;
        }
        return switch (op) {
            case "eq", "=" -> cmp == 0;
            case "neq", "<>" -> cmp != 0;
            case "gt", ">" -> cmp > 0;
            case "gte", ">=" -> cmp >= 0;
            case "lt", "<" -> cmp < 0;
            case "lte", "<=" -> cmp <= 0;
            default -> false;
        };
    }
}
