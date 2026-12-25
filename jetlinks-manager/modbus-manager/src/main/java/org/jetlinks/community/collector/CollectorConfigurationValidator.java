package org.jetlinks.community.collector;

import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.collector.entity.CollectorMappingEntity;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.collector.spi.CollectorConfig;
import org.jetlinks.community.collector.spi.PointConfig;
import org.springframework.util.StringUtils;

import java.util.*;
import java.util.regex.Pattern;

final class CollectorConfigurationValidator {
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,64}");

    /** Validate the complete import before any connection is opened or any rows are changed. */
    static List<CollectorMappingEntity> validate(ChannelConfig channel) {
        identity(channel.id(), channel.name());
        require(channel.requestTimeout() > 0 && channel.requestTimeout() <= 60000, "超时范围为 1–60000 毫秒");
        Set<String> collectors = new HashSet<>();
        Map<String, Set<String>> properties = new HashMap<>();
        List<CollectorMappingEntity> mappings = new ArrayList<>();
        for (CollectorConfig collector : channel.collectors()) {
            identity(collector.id(), collector.name());
            require(collectors.add(collector.id()), "采集器 ID 重复");
            period(collector.interval());
            optional(collector.deviceId(), "设备 ID");

            Set<String> points = new HashSet<>();
            for (PointConfig point : collector.points()) {
                identity(point.id(), point.name());
                require(points.add(point.id()), "采集器内点位 ID 重复");
                period(point.period(collector));
                optional(point.unit(), "单位");
                optional(point.propertyId(), "属性 ID");
                if (StringUtils.hasText(point.propertyId())) {
                    String device = collector.deviceId();
                    require(StringUtils.hasText(device), "映射属性前请绑定设备");
                    require(properties.computeIfAbsent(device, ignored -> new HashSet<>()).add(point.propertyId()),
                            "设备属性重复映射：" + device + "/" + point.propertyId());
                    CollectorMappingEntity mapping = new CollectorMappingEntity();
                    mapping.setId(UUID.randomUUID().toString());
                    mapping.setChannelId(channel.id());
                    mapping.setDeviceId(device);
                    mapping.setPropertyId(point.propertyId());
                    mappings.add(mapping);
                }
            }
        }
        return mappings;
    }

    private static void identity(String id, String name) {
        require(id != null && ID.matcher(id).matches(), "ID 限 1–64 个字母、数字、下划线或短横线");
        require(StringUtils.hasText(name), "名称不能为空");
    }

    private static void optional(String value, String field) {
        require(value == null || (value.length() <= 64 && value.equals(value.strip())),
                field + "限 64 个字符且不能含首尾空格");
    }

    private static void period(int interval) {
        require(interval == 0 || interval >= 100 && interval <= 86400000,
                "轮询周期应为 100–86400000 毫秒，0 表示仅手动试读");
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new BusinessException(message, 400);
        }
    }
}
