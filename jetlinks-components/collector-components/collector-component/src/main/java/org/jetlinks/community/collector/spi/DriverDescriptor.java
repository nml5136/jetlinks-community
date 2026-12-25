package org.jetlinks.community.collector.spi;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Protocol-specific fields augment the common channel, collector and point properties. */
public record DriverDescriptor(String id, String name, List<Field> channel, List<Field> collector,
                               List<Field> point) {
    public DriverDescriptor {
        channel = fields(channel, "provider", "enabled", "requestTimeout", "version", "collectors");
        collector = fields(collector, "deviceId", "interval", "points");
        point = fields(point, "unit", "propertyId", "interval");
    }

    private static List<Field> fields(List<Field> fields, String... reserved) {
        Set<String> keys = new HashSet<>(List.of(reserved));
        keys.addAll(Set.of("id", "name", "constructor", "__proto__", "prototype"));
        for (Field field : fields) {
            if (field.key() == null || field.key().isBlank() || !keys.add(field.key())) {
                throw new IllegalArgumentException("驱动参数名为空、重复或与保留字段冲突：" + field.key());
            }
        }
        return List.copyOf(fields);
    }

    public enum Type {
        TEXT, INTEGER, DECIMAL, BOOLEAN, SELECT
    }

    public record Field(String key, String label, Type type, boolean required, Object initial,
                        Number min, Number max, List<String> options, String hint,
                        Map<String, List<String>> visibleWhen) {
        public Field(String key, String label, Type type, boolean required, Object initial,
                     Number min, Number max, List<String> options) {
            this(key, label, type, required, initial, min, max, options, null, Map.of());
        }

        public Field {
            visibleWhen = Map.copyOf(visibleWhen);
            options = options == null ? List.of() : List.copyOf(options);
            if (type == null || label == null || label.isBlank() || type == Type.SELECT && options.isEmpty()) {
                throw new IllegalArgumentException("驱动参数定义不完整：" + key);
            }
        }

        public Field hint(String text) {
            return new Field(key, label, type, required, initial, min, max, options, text, visibleWhen);
        }

        public Field when(String field, String... values) {
            return new Field(key, label, type, required, initial, min, max, options, hint,
                             Map.of(field, List.of(values)));
        }

        public static Field text(String key, String label) {
            return new Field(key, label, Type.TEXT, true, null, null, null, null);
        }

        public static Field integer(String key, String label, int initial, int min, int max) {
            return new Field(key, label, Type.INTEGER, true, initial, min, max, null);
        }

        public static Field select(String key, String label, String... values) {
            return new Field(key, label, Type.SELECT, true, values.length == 0 ? null : values[0],
                             null, null, List.of(values));
        }
    }
}
