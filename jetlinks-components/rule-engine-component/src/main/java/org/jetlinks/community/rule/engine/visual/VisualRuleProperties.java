package org.jetlinks.community.rule.engine.visual;

import lombok.Getter;
import lombok.Setter;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.*;
import java.util.regex.Pattern;

/** Feature switches and backwards-compatible aliases. Typed selections are checked against live resources. */
@Getter
@Setter
@ConfigurationProperties(prefix = "rule.engine.visual")
public class VisualRuleProperties {
    private static final Pattern SEGMENT = Pattern.compile("[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,63}");
    private boolean enabled;
    private boolean runtimeEnabled;
    private boolean actionsEnabled;
    private Map<String, Source> sources = new LinkedHashMap<>();
    private Map<String, Event> events = new LinkedHashMap<>();
    private Map<String, Alarm> alarms = new LinkedHashMap<>();
    private Map<String, Channel> notifications = new LinkedHashMap<>();

    public record Source(String productId, String deviceId, String property, String name, String unit) {
        public String base() {
            return "/device/" + productId + "/" + deviceId;
        }

        public String topic() {
            return base() + "/message/property/report";
        }

        boolean valid() {
            return segment(productId) && segment(deviceId) && segment(property)
                && (unit == null || unit.length() <= 24);
        }
    }

    public record Event(String source, String eventId, String field, String name) {
        boolean valid() {
            return VisualRef.valid(source) && segment(eventId) && (field == null || segment(field));
        }
    }

    public record Alarm(String source, String alarmId, String name, boolean writable) {
        boolean valid() {
            return VisualRef.valid(source) && segment(alarmId);
        }
    }

    public record Channel(String alarm, String notifyType, String notifierId, String templateId, String name) {
        boolean valid() {
            return segment(alarm) && "inside-mail".equals(notifyType) && segment(notifierId)
                && "temperature-v1".equals(templateId);
        }
    }

    public static boolean segment(String value) {
        return value != null && SEGMENT.matcher(value).matches();
    }

    public Source require(String alias, String nodeId) {
        Source source = alias != null && alias.startsWith("@") ? VisualRef.device(alias, nodeId) : sources.get(alias);
        if (!VisualRef.valid(alias) || source == null || !source.valid()) {
            throw new VisualFlowException(nodeId, "source", "设备属性未配置或不在本站允许范围");
        }
        return source;
    }

    public Event event(String alias, String nodeId) {
        Event event = alias != null && alias.startsWith("@") ? VisualRef.event(alias, nodeId) : events.get(alias);
        if (!VisualRef.valid(alias) || event == null || !event.valid()) {
            throw new VisualFlowException(nodeId, "source", "事件未配置或不在本站允许范围");
        }
        require(event.source(), nodeId);
        return event;
    }

    public Alarm alarm(String alias, String nodeId, boolean write) {
        boolean dynamic = alias != null && alias.startsWith("@");
        Alarm alarm = dynamic ? VisualRef.alarm(alias, nodeId, write) : alarms.get(alias);
        if (!dynamic && !segment(alias) || alarm == null || !alarm.valid() || write && !alarm.writable()) {
            throw new VisualFlowException(nodeId, "alarm", "告警配置不可用或未允许此动作");
        }
        require(alarm.source(), nodeId);
        return alarm;
    }

    public Channel channel(String alias, String alarm, String nodeId) {
        if (VisualRef.template(alias)) {
            var p = VisualRef.parts(alias, "t", 3, nodeId, "channel");
            return new Channel(alarm, "template", p[1], p[2], p[2]);
        }
        if (alias != null && alias.startsWith("@n:")) {
            var p = VisualRef.parts(alias, "n", 2, nodeId, "channel");
            return new Channel(alarm, "inside-mail", p[1], "temperature-v1", p[1]);
        }
        Channel channel = notifications.get(alias);
        if (!segment(alias) || channel == null || !channel.valid() || !channel.alarm().equals(alarm)) {
            throw new VisualFlowException(nodeId, "channel", "通知渠道、模板或关联告警不在本站允许范围");
        }
        return channel;
    }

    public void validate(RuleModel model) {
        Map<String, String> alarmsById = new HashMap<>();
        Set<String> recipients = new HashSet<>();
        for (var node : model.getNodes()) {
            var config = node.getConfiguration();
            String id = node.getId();
            String source = (String) config.get("source");
            String alias = (String) config.get("alarm");
            switch (VisualNode.ofExecutor(node.getExecutor())) {
                case PROPERTY, STATE -> {
                    require(source, id);
                    if (source.startsWith("@") && !source.startsWith(VisualNode.PROPERTY.executor().equals(node.getExecutor()) ? "@p:" : "@d:")) {
                        throw new VisualFlowException(id, "source", "所选资源类型与节点不符");
                    }
                }
                case EVENT -> event(source, id);
                case INFO -> {
                    if (Boolean.TRUE.equals(config.get("selected"))) require(source, id);
                }
                case ALARM_STATE -> alarm(alias, id, false);
                case ALARM -> {
                    var target = alarm(alias, id, true);
                    if (!target.source().equals(source)
                        || !alarmsById.computeIfAbsent(target.alarmId(), key -> alias).equals(alias)) {
                        throw new VisualFlowException(id, "alarm", "告警来源不一致或同一告警配置有多个控制方");
                    }
                }
                case NOTIFY -> {
                    var channel = channel((String) config.get("channel"), alias, id);
                    if (!"template".equals(channel.notifyType()) && !recipients.add(alias + ":" + channel.notifierId())) {
                        throw new VisualFlowException(id, "channel", "同一告警不能重复通知同一接收人");
                    }
                }
                default -> { }
            }
        }
    }
}
