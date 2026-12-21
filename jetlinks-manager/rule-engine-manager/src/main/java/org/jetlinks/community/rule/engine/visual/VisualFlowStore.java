package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.crud.events.EntityPrepareCreateEvent;
import org.hswebframework.web.crud.events.EntityPrepareSaveEvent;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.entity.RuleInstanceEntity;
import org.jetlinks.community.rule.engine.entity.SceneEntity;
import org.jetlinks.community.rule.engine.visual.store.VisualDraft;
import org.jetlinks.community.rule.engine.visual.store.VisualOperation;
import org.jetlinks.community.rule.engine.visual.store.VisualVersion;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.*;
import java.util.stream.Collectors;

@Component
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
@RequiredArgsConstructor
class VisualFlowStore {
    static final String NONE = "-";
    static final String FORMAT = NodeRedRuleModelParserStrategy.FORMAT;
    static final ObjectMapper JSON = new ObjectMapper();
    final ReactiveRepository<RuleInstanceEntity, String> instances;
    final ReactiveRepository<SceneEntity, String> scenes;
    final VisualBindings projections;
    final VisualActions actions;
    final ReactiveRepository<VisualDraft, String> drafts;
    final ReactiveRepository<VisualVersion, String> versions;
    final ReactiveRepository<VisualOperation, String> operations;
    final TransactionalOperator transactions;
    final NodeRedRuleModelParserStrategy parser;
    final VisualRuleProperties settings;
    final ObjectProvider<TaskExecutorProvider> executors;

    record Managed(RuleInstanceEntity instance, VisualDraft draft) {
        String id() {
            return instance.getId();
        }

        int version() {
            return instance.getModelVersion();
        }

        void checkControl(String rev) {
            if (!draft.getControlRev().equals(rev) || !NONE.equals(draft.getPending())) {
                throw conflict();
            }
        }

        void checkRevision(String rev) {
            if (!draft.getRev().equals(rev)) {
                throw conflict();
            }
        }
    }

    static String token() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    static boolean isManagedId(String id) {
        return VisualRunRegistry.isManagedId(id);
    }

    static BusinessException conflict() {
        return new BusinessException("流程已变更或有操作正在进行，请刷新后重试", 409);
    }

    static BusinessException absent() {
        return new BusinessException("未找到可访问的流程或版本", 404);
    }

    static BusinessException invalid(String message) {
        return new BusinessException(message, 422);
    }

    static Mono<Void> changed(Mono<Integer> result) {
        return result.filter(n -> n == 1).switchIfEmpty(Mono.error(VisualFlowStore::conflict)).then();
    }

    Mono<Managed> managed(String id) {
        if (!isManagedId(id)) {
            return Mono.error(absent());
        }
        return instances.findById(id)
                        .filter(row -> FORMAT.equals(row.getModelType()) && id.equals(row.getModelId()))
                        .flatMap(row -> drafts.findById(id).map(draft -> new Managed(row, draft)))
                        .switchIfEmpty(Mono.error(VisualFlowStore::absent));
    }

    Mono<Void> noScene(String id) {
        return scenes.createQuery().where(SceneEntity::getId, id).count()
                     .flatMap(n -> n == 0 ? Mono.empty() : Mono.error(invalid("流程与已有场景 ID 冲突")));
    }

    // Saving a scene can shut down a rule with the same id, even if that scene is disabled.
    @EventListener
    public void creatingScenes(EntityPrepareCreateEvent<SceneEntity> event) {
        preventCollision(event.getEntity(), event::async);
    }

    @EventListener
    public void savingScenes(EntityPrepareSaveEvent<SceneEntity> event) {
        preventCollision(event.getEntity(), event::async);
    }

    private void preventCollision(Collection<SceneEntity> rows, java.util.function.Consumer<Mono<Void>> check) {
        List<String> ids = rows.stream().map(SceneEntity::getId).filter(VisualFlowStore::isManagedId).toList();
        if (!ids.isEmpty()) {
            check.accept(drafts.findById(Flux.fromIterable(ids)).hasElements()
                .flatMap(found -> found ? Mono.error(invalid("场景 ID 与已有可视化流程冲突")) : Mono.empty()));
        }
    }

    Mono<VisualVersion> version(String id, int version) {
        return versions.findById(id + "_" + version)
                       .filter(row -> id.equals(row.getInstanceId()) && row.getVersionNo() == version)
                       .switchIfEmpty(Mono.error(VisualFlowStore::absent));
    }

    Mono<VisualVersion> published(Managed row) {
        if (row.version() < 1) {
            return Mono.error(invalid("尚未发布任何版本"));
        }
        return version(row.id(), row.version()).filter(version -> version.getPublishedAt() != null
            && "approved".equals(version.getReviewState())
            && version.getRev().equals(row.draft.getPublishedRev())
            && version.getContent().equals(row.instance.getModelMeta()))
            .switchIfEmpty(Mono.error(() -> invalid("已发布内容校验失败")));
    }

    Set<String> supported() {
        return executors.stream().map(TaskExecutorProvider::getExecutor).collect(Collectors.toSet());
    }

    Mono<Void> authorize(ScheduleJob job, VisualNode type) {
        return managed(job.getInstanceId()).flatMap(this::published)
            .filter(version -> Objects.equals(version.getVersionNo(), job.getRuleConfiguration(VisualRunRegistry.VERSION).orElse(null)))
            .flatMap(version -> {
                var model = checked(version);
                return Mono.justOrEmpty(model.getNode(job.getNodeId()))
                    .filter(node -> type.executor().equals(node.getExecutor()) && node.getConfiguration().equals(job.getConfiguration()))
                    .delayUntil(node -> projections.verify(model))
                    .delayUntil(node -> VisualCatalog.dynamic(node)
                        ? actions.catalog.verify(node, version.getSubmitterId()) : Mono.empty());
            })
            .switchIfEmpty(Mono.error(VisualFlowStore::conflict))
            .timeout(java.time.Duration.ofSeconds(5))
            .then();
    }

    RuleModel compile(String id, ArrayNode flow) {
        RuleModel model = parser.compile(id, flow);
        settings.validate(model);
        Set<String> available = supported();
        model.getNodes().forEach(node -> {
            if (!available.contains(node.getExecutor())) {
                throw new VisualFlowException(node.getId(), "type", "当前站点未装配所需执行器");
            }
        });
        return model;
    }

    // Freeze the selected physical mapping. An operator reassigning an alias must not silently retarget a rule.
    String capabilities(RuleModel model) {
        var snapshot = JSON.createObjectNode().put("contract", 1);
        var sources = snapshot.putObject("sources");
        model.getNodes().forEach(node -> {
            var kind = VisualNode.ofExecutor(node.getExecutor());
            var config = node.getConfiguration();
            if (config.get("resource") instanceof String target) {
                snapshot.withObject("/connections").putObject(node.getId()).put("type", kind.type).put("target", target);
            }
            String sourceAlias = (String) config.get("source");
            switch (kind) {
                case EVENT -> {
                    var event = settings.event(sourceAlias, node.getId());
                    snapshot.withObject("/events").putObject(sourceAlias).put("id", event.eventId())
                            .put("field", event.field()).put("source", event.source());
                    sourceAlias = event.source();
                }
                case ALARM, ALARM_STATE -> {
                    var alias = (String) config.get("alarm");
                    var alarm = settings.alarm(alias, node.getId(), kind == VisualNode.ALARM);
                    snapshot.withObject("/alarms").putObject(alias).put("id", alarm.alarmId()).put("source", alarm.source());
                    sourceAlias = alarm.source();
                    if (kind == VisualNode.ALARM) {
                        snapshot.withObject("/actionIndexes").put(node.getId(), (int) config.get("_actionId"));
                    }
                }
                case NOTIFY -> {
                    String channel = (String) config.get("channel");
                    var route = settings.channel(channel, (String) config.get("alarm"), node.getId());
                    snapshot.withObject("/channels").putObject(channel).put("type", route.notifyType())
                        .put("target", route.notifierId()).put("template", route.templateId()).put("alarm", route.alarm());
                    return;
                }
                case INFO -> {
                    if (!Boolean.TRUE.equals(config.get("selected"))) return;
                }
                case PROPERTY, STATE -> { }
                default -> { return; }
            }
            var source = settings.require(sourceAlias, node.getId());
            sources.putObject(sourceAlias).put("product", source.productId()).put("device", source.deviceId())
                   .put("property", source.property()).put("unit", source.unit());
        });
        return snapshot.toString();
    }

    RuleModel checked(VisualVersion version) {
        RuleModel model = compile(version.getInstanceId(), parser.read(version.getContent()));
        if (!version.getCapabilities().equals(capabilities(model))) {
            throw invalid("站端资源映射或节点契约已变更，请重新提交审核");
        }
        return model;
    }
}
