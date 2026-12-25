package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.authorization.Authentication;
import org.jetlinks.community.rule.engine.visual.store.VisualData;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.*;

@RequiredArgsConstructor
final class VisualDatabase implements VisualConnector, VisualResourceProvider {
    private final ReactiveRepository<VisualData, String> records;
    private final ObjectProvider<VisualExternalTable> remote;

    Mono<Void> clear(String instanceId) {
        return records.createDelete().where(VisualData::getInstanceId, instanceId).execute().then();
    }

    public Set<String> kinds() {
        return Set.of("db");
    }

    public Set<VisualNode> nodes() {
        return Set.of(VisualNode.DATABASE);
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        VisualResourceProvider.allow(auth, VisualAccess.RESOURCE, "save");
        return query.page(Flux.just(new Option("rule_flow_data", "本站数据库 · 当前流程数据", "@db:rule_flow_data")));
    }

    private static String external(String node, Map<String, Object> config) {
        String id = VisualRef.parts((String) config.get("resource"), "db", 2, node, "resource")[1];
        if ("rule_flow_data".equals(id)) throw new VisualFlowException(node, "resource", "请使用独立的目标表连接");
        return id;
    }

    @Override
    public Mono<Void> validate(VisualNode type, String node, Map<String, Object> config) {
        if (!Set.of("sql", "batch").contains(config.get("operation"))) return Mono.empty();
        return remote.getObject().validate(external(node, config), node, config);
    }

    @Override
    public Flux<Map<String, Object>> applyMany(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var config = job.getConfiguration();
        if (!"sql".equals(config.get("operation"))) return VisualConnector.super.applyMany(type, job, data);
        return remote.getObject().executeSql(external(job.getNodeId(), config), job.getNodeId(), config, data);
    }

    @Override
    public Mono<Long> batch(ScheduleJob job, List<Map<String, Object>> rows) {
        var config = job.getConfiguration();
        return remote.getObject().upsert(external(job.getNodeId(), config), job.getNodeId(), config, rows);
    }

    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var config = job.getConfiguration();
        String key = VisualTransforms.render((String) config.get("key"), data);
        if (key.isBlank() || key.length() > 128) {
            throw new IllegalArgumentException("数据键或表无效");
        }
        if (!"@db:rule_flow_data".equals(config.get("resource"))) {
            String selected = VisualRef.parts((String) config.get("resource"), "db", 2, job.getNodeId(), "resource")[1];
            return remote.getObject().execute(selected, (String) config.get("operation"), key, data);
        }
        String id = UUID.nameUUIDFromBytes((job.getInstanceId() + ":" + key).getBytes(StandardCharsets.UTF_8))
            .toString().replace("-", "");
        if ("query".equals(config.get("operation"))) {
            return records.findById(id)
                .filter(row -> job.getInstanceId().equals(row.getInstanceId()) && key.equals(row.getDataKey()))
                .flatMap(row -> Mono.fromCallable(() -> {
                    Map<String, Object> result = new LinkedHashMap<>(data);
                    result.putAll(VisualFlowStore.JSON.readValue(row.getContent(),
                        new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() {}));
                    return result;
                }));
        }
        var row = new VisualData();
        row.setId(id);
        row.setInstanceId(job.getInstanceId());
        row.setDataKey(key);
        row.setUpdatedAt(System.currentTimeMillis());
        row.setContent(VisualFlowStore.JSON.valueToTree(VisualTransforms.publicData(data)).toString());
        if (row.getContent().length() > 4096) throw new IllegalArgumentException("记录过长");
        return "insert".equals(config.get("operation")) ? records.insert(row).thenReturn(data)
            : records.save(row).thenReturn(data);
    }
}
