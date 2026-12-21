package org.jetlinks.community.rule.engine.visual;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/** One bounded, cold-started counter per property source. Source time is in milliseconds. */
final class ThresholdWindow {
    private final Map<String, Counter> counters = new LinkedHashMap<>();

    synchronized List<Integer> accept(Map<String, Object> config, Map<String, Object> sample) {
        if (!(sample.get("source") instanceof String source) || !(sample.get("timestamp") instanceof Number time)
            || time.longValue() <= 0 || !counters.containsKey(source) && counters.size() >= 128) {
            return List.of();
        }
        Counter counter = counters.computeIfAbsent(source, key -> {
            Counter initial = new Counter();
            if (key.equals(config.get("source"))) {
                initial.triggered = Boolean.TRUE.equals(config.get("alarming"));
                if (config.get("lastTransition") instanceof Number last) {
                    initial.last = last.longValue();
                }
                if (config.get("lastMessage") instanceof String lastMessage) {
                    initial.recent.add(lastMessage);
                }
            }
            return initial;
        });
        long now = time.longValue();
        if (now <= counter.last) {
            return List.of();
        }
        if (sample.get("messageId") instanceof String messageId && !messageId.isBlank()) {
            if (!counter.recent.add(messageId)) {
                return List.of();
            }
            if (counter.recent.size() > 128) {
                counter.recent.remove(counter.recent.iterator().next());
            }
        }
        if (now - counter.last > ((Number) config.get("gap")).longValue() * 1000) {
            counter.count = 0;
        }
        counter.last = now;
        if (!"GOOD".equals(sample.get("quality")) || !(sample.get("value") instanceof Number value)
            || !Double.isFinite(value.doubleValue())) {
            counter.count = 0;
            return List.of();
        }
        BigDecimal threshold = new BigDecimal(config.get(counter.triggered ? "low" : "high").toString());
        int compare = new BigDecimal(value.toString()).compareTo(threshold);
        if (counter.triggered ? compare > 0 : compare < 0) {
            counter.count = 0;
        } else if (++counter.count >= ((Number) config.get("count")).intValue()) {
            counter.count = 0;
            counter.triggered = !counter.triggered;
            return List.of(counter.triggered ? 0 : 1);
        }
        return List.of();
    }

    private static final class Counter {
        private final LinkedHashSet<String> recent = new LinkedHashSet<>();
        private long last;
        private int count;
        private boolean triggered;
    }
}
