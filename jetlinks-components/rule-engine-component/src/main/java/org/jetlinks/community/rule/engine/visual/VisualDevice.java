package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.community.PropertyConstants;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import reactor.core.publisher.Mono;

import java.util.List;

/** Read only the local registration, never a message sender, remote state probe or user-supplied id. */
public record VisualDevice(DeviceOperator operator, String productId, String name, String creatorId) {
    public static Mono<VisualDevice> resolve(DeviceRegistry registry, VisualRuleProperties.Source source, String node) {
        if (registry == null) {
            return Mono.error(new VisualFlowException(node, "source", "未装配设备注册表"));
        }
        return registry.getDevice(source.deviceId())
            .filter(device -> source.deviceId().equals(device.getDeviceId()))
            .flatMap(device -> device
                .getSelfConfigs(List.of(PropertyConstants.deviceName.getKey(), PropertyConstants.productId.getKey(),
                                        PropertyConstants.creatorId.getKey()))
                .filter(values -> source.productId().equals(values.getValue(PropertyConstants.productId).orElse(null)))
                .map(values -> new VisualDevice(device, source.productId(),
                    values.getValue(PropertyConstants.deviceName).filter(name -> !name.isBlank()).orElse(source.deviceId()),
                    values.getValue(PropertyConstants.creatorId).orElse(null))))
            .switchIfEmpty(Mono.error(() -> new VisualFlowException(node, "source", "来源设备未激活、已移除或产品不一致")));
    }
}
