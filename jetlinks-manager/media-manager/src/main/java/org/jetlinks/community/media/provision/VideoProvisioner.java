package org.jetlinks.community.media.provision;

import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/**
 * 由站端装配的原生设备管理能力。调用方负责接入网关、设备和产品授权，保留调用者上下文。
 * ID 均为 JetLinks ID，不接受协议通道号代替设备 ID。成功时正常完成，冲突或校验失败时返回业务异常。
 */
public interface VideoProvisioner {

    /** 按已授权的视频绑定批量读取当前设备名称。已删除的设备不返回名称。 */
    Mono<Map<String, String>> deviceNames(List<String> deviceIds);

    /** 核对已激活设备、已发布产品和接入网关。nvr 为 true 时必须是网关设备，否则必须是直连设备。 */
    Mono<Void> verifyDevice(String gatewayId, String deviceId, boolean nvr);

    /** 核对产品已发布且采用 child-device 接入。 */
    Mono<Void> verifyChildProduct(String childProductId);

    /**
     * 创建并激活指定子设备，或绑定尚未挂接父设备的已激活子设备。
     * 同一父子关系重复执行无副作用，不改名、不换父设备、不重新启用已禁用的设备。
     */
    default Mono<Void> ensureChild(String parentId, String childProductId, String childId, String name) {
        return ensureChild(parentId, childProductId, childId, name, true);
    }

    /** 关闭建档时只允许绑定现存子设备，包括台账已存在映射但设备被管理员删除的场景。 */
    Mono<Void> ensureChild(String parentId, String childProductId, String childId, String name, boolean allowCreate);
}
