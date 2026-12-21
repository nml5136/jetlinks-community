package org.jetlinks.community.rule.engine.visual;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/** Optional, administrator-approved RDB destination. */
public interface VisualExternalTable {
    Mono<Map<String, Object>> execute(String id, String operation, String key, Map<String, Object> message);

    default Mono<Void> validate(String id, String node, Map<String, Object> config) {
        return Mono.error(new VisualFlowException(node, "resource", "该连接不支持自定义数据库操作"));
    }

    default Flux<Map<String, Object>> executeSql(String id, String node, Map<String, Object> config, Map<String, Object> message) {
        return Flux.error(new UnsupportedOperationException());
    }

    default Mono<Long> upsert(String id, String node, Map<String, Object> config, List<Map<String, Object>> rows) {
        return Mono.error(new UnsupportedOperationException());
    }
}
