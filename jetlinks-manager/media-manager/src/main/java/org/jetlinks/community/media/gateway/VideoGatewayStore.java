package org.jetlinks.community.media.gateway;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * 站端原生网关表的读写契约。调用方负责权限、版本检查和加解密，持久化层不接触设备明文凭据。
 * 创建时停用，更新仅修改配置，不负责启停或重载运行中的实例。
 */
public interface VideoGatewayStore {
    String KEY = "videoProfile";

    /** 原生网关未保存视频配置时 sealed 为 null。 */
    record Row(String id, String name, String provider, String description, String sealed, boolean enabled) {
        @Override
        public String toString() {
            return "Row[id=" + id + ", provider=" + provider + ", enabled=" + enabled + "]";
        }
    }

    /** 仅列出国标和 ONVIF 网关。 */
    Flux<Row> list();

    /** 包括其他接入方式，以便调用方识别 ID 冲突。 */
    Mono<Row> find(String id);

    Mono<Void> insert(Row row);

    Mono<Void> update(Row row);

    /** 仅允许删除已停用且未被引用的视频网关。 */
    Mono<Void> delete(String id);
}
