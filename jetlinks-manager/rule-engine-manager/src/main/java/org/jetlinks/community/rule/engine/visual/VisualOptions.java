package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.community.rule.engine.entity.AlarmConfigEntity;

import java.util.*;
import java.util.function.Function;
import java.util.function.Predicate;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.Option;

/** Both selectors use the same station allowlist. Never expose a physical recipient or raw product configuration. */
record VisualOptions(List<Option> sources, List<Option> events, List<Option> alarmInputs,
                     List<Option> alarms, List<Option> notifications) {

    static VisualOptions of(VisualRuleProperties settings, Map<String, AlarmConfigEntity> enabled) {
        var sources = options(settings.getSources(), VisualRuleProperties.Source::valid, VisualRuleProperties.Source::name);
        var sourceKeys = keys(sources);
        var events = options(settings.getEvents(), e -> e.valid() && sourceKeys.contains(e.source()),
                             VisualRuleProperties.Event::name);
        Predicate<VisualRuleProperties.Alarm> readable = a -> a.valid() && sourceKeys.contains(a.source())
            && enabled.containsKey(a.alarmId());
        var inputs = options(settings.getAlarms(), readable, VisualRuleProperties.Alarm::name);
        var outputs = options(settings.getAlarms(), readable.and(a -> {
            var scene = enabled.get(a.alarmId()).getSceneId();
            return a.writable() && (scene == null || scene.isBlank());
        }), VisualRuleProperties.Alarm::name);
        var writable = keys(outputs);
        var routes = options(settings.getNotifications(), c -> c.valid() && writable.contains(c.alarm()),
                             VisualRuleProperties.Channel::name);
        return new VisualOptions(sources, events, inputs, outputs, routes);
    }

    private static Set<String> keys(List<Option> options) {
        Set<String> keys = new HashSet<>();
        options.forEach(option -> keys.add(option.value()));
        return keys;
    }

    private static <T> List<Option> options(Map<String, T> entries, Predicate<T> filter, Function<T, String> label) {
        return entries.entrySet().stream()
            .filter(entry -> VisualRuleProperties.segment(entry.getKey()) && filter.test(entry.getValue()))
            .map(entry -> new Option(entry.getKey(), Objects.requireNonNullElse(label.apply(entry.getValue()), entry.getKey())))
            .toList();
    }

    List<Option> forType(VisualNode type) {
        return switch (type) {
            case PROPERTY, STATE -> sources;
            case EVENT -> events;
            case ALARM_STATE -> alarmInputs;
            case ALARM -> alarms;
            case NOTIFY -> notifications;
            default -> List.of();
        };
    }
}
