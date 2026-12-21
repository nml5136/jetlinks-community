package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.community.topic.Topics;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;

/** An exact local topic plus an independent check on the message body. Never forward the raw message. */
final class VisualSamples {
    private final LinkedHashSet<String> transitions = new LinkedHashSet<>();
    private long last;

    record Binding(VisualNode kind, String alias, VisualRuleProperties.Source source, String state,
                   VisualRuleProperties.Event event, VisualRuleProperties.Alarm alarm) {
        String topic() {
            return switch (kind) {
                case PROPERTY -> source.topic();
                case EVENT -> source.base() + "/message/event/" + event.eventId();
                case STATE -> source.base() + "/" + state;
                case ALARM_STATE -> "record".equals(state)
                    ? Topics.alarm("device", source.deviceId(), alarm.alarmId())
                    : Topics.alarmRelieve("device", source.deviceId(), alarm.alarmId());
                default -> throw new IllegalArgumentException("未知数据源");
            };
        }
    }

    static Binding bind(VisualNode kind, Map<String, Object> config, VisualRuleProperties settings, String node) {
        String alias = (String) config.get(kind == VisualNode.ALARM_STATE ? "alarm" : "source");
        var event = kind == VisualNode.EVENT ? settings.event(alias, node) : null;
        var alarm = kind == VisualNode.ALARM_STATE ? settings.alarm(alias, node, false) : null;
        String device = alarm != null ? alarm.source() : event != null ? event.source() : alias;
        return new Binding(kind, alias, settings.require(device, node), (String) config.get("state"), event, alarm);
    }

    static boolean scalar(Object value) {
        return value instanceof Number n && Double.isFinite(n.doubleValue())
            || value instanceof Boolean || value instanceof String s && s.length() <= 256;
    }

    static String quality(Object value) {
        return "GOOD".equals(value) ? "GOOD" : "BAD".equals(value) ? "BAD" : "UNKNOWN";
    }

    Map<String, Object> read(Binding binding, Map<?, ?> body) {
        var source = binding.source;
        String deviceId = source.deviceId();
        Map<String, Object> data = new HashMap<>();
        Object time = body.get("timestamp");
        Object message = body.get("messageId");
        if (binding.kind == VisualNode.ALARM_STATE) {
            if (!deviceId.equals(body.get("targetId")) || !"device".equals(body.get("targetType"))
                || !binding.alarm.alarmId().equals(body.get("alarmConfigId"))) {
                return Map.of();
            }
            time = body.get("alarmTime");
            message = body.get("id");
            data.put("state", binding.state);
            data.put("value", "record".equals(binding.state));
        } else {
            if (!deviceId.equals(body.get("deviceId"))
                || body.get("productId") != null && !source.productId().equals(body.get("productId"))
                || body.get("headers") instanceof Map<?, ?> headers && headers.get("productId") != null
                && !source.productId().equals(headers.get("productId"))) {
                return Map.of();
            }
            if (binding.kind == VisualNode.PROPERTY) {
                if (!(body.get("properties") instanceof Map<?, ?> values) || !values.containsKey(source.property())) {
                    return Map.of();
                }
                data.put("value", values.get(source.property()));
                data.put("property", source.property());
                if (source.unit() != null) {
                    data.put("unit", source.unit());
                }
                Object qualityCode = body.get("propertyStates") instanceof Map<?, ?> states ? states.get(source.property()) : null;
                data.put("quality", quality(qualityCode));
                if (body.get("propertySourceTimes") != null) {
                    // Devices may use a single message clock. Once per-point clocks are present,
                    // a missing entry must not inherit another property's reporting time.
                    time = body.get("propertySourceTimes") instanceof Map<?, ?> times ? times.get(source.property()) : null;
                }
            } else if (binding.kind == VisualNode.EVENT) {
                if (!binding.event.eventId().equals(body.get("event"))) {
                    return Map.of();
                }
                Object value = body.get("data");
                if (binding.event.field() != null) {
                    value = value instanceof Map<?, ?> fields ? fields.get(binding.event.field()) : null;
                }
                data.put("event", binding.event.eventId());
                data.put("value", value);
            } else {
                if (body.get("messageType") != null && !binding.state.equalsIgnoreCase(body.get("messageType").toString())) {
                    return Map.of();
                }
                data.put("state", binding.state);
                data.put("value", "online".equals(binding.state));
            }
        }
        if (!(time instanceof Number timestamp) || timestamp.longValue() <= 0 || timestamp.longValue() > 253402300799999L
            || !scalar(data.get("value"))) {
            return Map.of();
        }
        if (message instanceof String messageId && !messageId.isBlank() && messageId.length() <= 128) {
            data.put("messageId", messageId);
        }
        if (binding.kind == VisualNode.ALARM_STATE && !transition(data.get("messageId"), timestamp.longValue())) {
            return Map.of();
        }
        data.put("source", binding.alias);
        data.put("deviceId", deviceId);
        data.put("timestamp", timestamp.longValue());
        return data;
    }

    private synchronized boolean transition(Object id, long timestamp) {
        if (!(id instanceof String key) || last >= timestamp || !transitions.add(key)) {
            return false;
        }
        last = timestamp;
        if (transitions.size() > 128) {
            transitions.remove(transitions.iterator().next());
        }
        return true;
    }
}
