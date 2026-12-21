package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.crud.events.EntityBeforeCreateEvent;
import org.hswebframework.web.crud.events.EntityBeforeDeleteEvent;
import org.hswebframework.web.crud.events.EntityBeforeModifyEvent;
import org.hswebframework.web.crud.events.EntityBeforeSaveEvent;
import org.jetlinks.community.rule.engine.entity.AlarmConfigEntity;
import org.jetlinks.community.rule.engine.entity.AlarmRecordEntity;
import org.jetlinks.community.rule.engine.entity.AlarmRuleBindEntity;
import org.jetlinks.community.rule.engine.enums.AlarmRecordState;
import org.jetlinks.community.rule.engine.scene.SceneRule;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.springframework.context.event.EventListener;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualFlowStore.*;

/** Managed bindings are a projection of a published graph. Scene actions retain their own binding and cache path. */
@RequiredArgsConstructor
class VisualBindings {
    private static final Object WRITE = new Object();
    private final ReactiveRepository<AlarmRuleBindEntity, String> bindings;
    private final ReactiveRepository<AlarmRecordEntity, String> records;
    private final VisualRuleProperties settings;

    private record Binding(String alarmId, String instance, int index, String id) {
        static Binding of(AlarmRuleBindEntity row) {
            return new Binding(row.getAlarmId(), row.getRuleId(),
                Objects.requireNonNullElse(row.getBranchIndex(), -1), row.getId());
        }

        AlarmRuleBindEntity entity() {
            var row = new AlarmRuleBindEntity();
            row.setId(id);
            row.setAlarmId(alarmId);
            row.setRuleId(instance);
            row.setBranchIndex(index);
            return row;
        }
    }

    // A unique primary key per physical configuration and mode also arbitrates competing first publications.
    private static String bindingId(String alarm, String mode) {
        return UUID.nameUUIDFromBytes(("visual:" + alarm + ":" + mode).getBytes(StandardCharsets.UTF_8))
                   .toString().replace("-", "");
    }

    private Set<Binding> expected(RuleModel model) {
        Set<Binding> expected = new LinkedHashSet<>();
        for (var node : model.getNodes()) {
            if (VisualNode.ALARM.executor().equals(node.getExecutor())) {
                var config = node.getConfiguration();
                var alarm = settings.alarm((String) config.get("alarm"), node.getId(), true);
                int index = (int) config.get(SceneRule.ACTION_KEY_ACTION_ID);
                expected.add(new Binding(alarm.alarmId(), model.getId(), index,
                    bindingId(alarm.alarmId(), (String) config.get("mode"))));
            }
        }
        return expected;
    }

    private Mono<Set<Binding>> existing(String instance) {
        return bindings.createQuery().where(AlarmRuleBindEntity::getRuleId, instance)
                       .fetch().map(Binding::of).collect(LinkedHashSet::new, Set::add);
    }

    Mono<Void> exclusive(String alarm, String instance) {
        return bindings.createQuery().where(AlarmRuleBindEntity::getAlarmId, alarm).fetch()
            .any(row -> !instance.equals(row.getRuleId()) || row.getBranchIndex() == null || row.getBranchIndex() < 0)
            .flatMap(used -> used ? Mono.error(invalid("该告警已有场景、其他流程或通配绑定")) : Mono.empty());
    }

    Mono<Void> verify(RuleModel model) {
        return existing(model.getId()).flatMap(actual -> {
            if (!expected(model).equals(actual)) {
                return Mono.error(invalid("已发布流程的告警绑定缺失或与版本不一致"));
            }
            return Flux.fromIterable(actual).map(Binding::alarmId).distinct()
                       .concatMap(alarm -> exclusive(alarm, model.getId())).then();
        });
    }

    Mono<Void> project(String id, RuleModel model) {
        return Mono.defer(() -> {
            Set<Binding> desired = model == null ? Set.of() : expected(model);
            return existing(id).flatMap(current -> {
                for (var row : current) {
                    if (row.index < 0 || !Set.of(bindingId(row.alarmId, "trigger"), bindingId(row.alarmId, "relieve")).contains(row.id)) {
                        return Mono.error(invalid("存在非发布服务创建的绑定，请先核对关联"));
                    }
                }
                Set<String> retained = new HashSet<>();
                desired.forEach(binding -> retained.add(binding.alarmId));
                return Flux.fromIterable(current).map(Binding::alarmId).distinct()
                    .filter(alarm -> !retained.contains(alarm))
                    .concatMap(alarm -> records.createQuery().where(AlarmRecordEntity::getAlarmConfigId, alarm)
                        .and(AlarmRecordEntity::getState, AlarmRecordState.warning).count()
                        .flatMap(count -> count == 0 ? Mono.empty() : Mono.error(invalid("请先处置仍在告警的目标"))))
                    .thenMany(Flux.fromIterable(current).filter(row -> !desired.contains(row))
                        .concatMap(row -> changed(bindings.createDelete().where(AlarmRuleBindEntity::getRuleId, id)
                            .and(AlarmRuleBindEntity::getId, row.id).execute())))
                    .thenMany(Flux.fromIterable(desired).filter(row -> !current.contains(row))
                        .concatMap(row -> changed(bindings.insert(row.entity()))))
                    .then(Mono.defer(() -> existing(id)))
                    .filter(desired::equals)
                    .switchIfEmpty(Mono.error(() -> invalid("告警绑定写入后校验失败")))
                    .thenMany(Flux.fromIterable(retained).concatMap(alarm -> exclusive(alarm, id))).then();
            });
        }).contextWrite(context -> context.put(WRITE, id));
    }

    // Entity-level hooks also cover bulk operations and CrudCommandSupport, including saves with a supplied id.
    @EventListener
    public void beforeCreate(EntityBeforeCreateEvent<AlarmRuleBindEntity> event) {
        event.async(guard(event.getEntity(), false));
    }

    @EventListener
    public void beforeSave(EntityBeforeSaveEvent<AlarmRuleBindEntity> event) {
        event.async(guard(event.getEntity(), true));
    }

    @EventListener
    public void beforeModify(EntityBeforeModifyEvent<AlarmRuleBindEntity> event) {
        event.async(guard(event.getBefore(), false).then(guard(event.getAfter(), false)));
    }

    @EventListener
    public void beforeDelete(EntityBeforeDeleteEvent<AlarmRuleBindEntity> event) {
        event.async(guard(event.getEntity(), false));
    }

    private Mono<Void> guard(List<AlarmRuleBindEntity> rows, boolean checkIds) {
        return Mono.deferContextual(context -> {
            if (context.hasKey(WRITE) && rows.stream().allMatch(row -> row.getRuleId().equals(context.get(WRITE)))) {
                return Mono.empty();
            }
            if (rows.stream().anyMatch(row -> isManagedId(row.getRuleId()))) {
                return Mono.error(invalid("可视化流程的绑定只能通过审核发布变更"));
            }
            var alarms = rows.stream().map(AlarmRuleBindEntity::getAlarmId).filter(Objects::nonNull).distinct().toList();
            var existing = alarms.isEmpty() ? Flux.<AlarmRuleBindEntity>empty() :
                bindings.createQuery().where().in(AlarmRuleBindEntity::getAlarmId, alarms).fetch();
            if (checkIds) {
                existing = existing.concatWith(bindings.findById(Flux.fromIterable(rows).map(AlarmRuleBindEntity::getId)));
            }
            return rejectManaged(existing);
        });
    }

    @EventListener
    public void beforeConfigDelete(EntityBeforeDeleteEvent<AlarmConfigEntity> event) {
        event.async(guardConfigs(event.getEntity(), true));
    }

    @EventListener
    public void beforeConfigModify(EntityBeforeModifyEvent<AlarmConfigEntity> event) {
        event.async(guardConfigs(event.getAfter(), false));
    }

    @EventListener
    public void beforeConfigSave(EntityBeforeSaveEvent<AlarmConfigEntity> event) {
        event.async(guardConfigs(event.getEntity(), false));
    }

    private Mono<Void> guardConfigs(List<AlarmConfigEntity> rows, boolean deleting) {
        // Native operators must still be able to disable an alarm immediately. A different target
        // type or the legacy scene shortcut would give another rule ownership of the same alarm.
        var ids = rows.stream().filter(row -> deleting
                || row.getSceneId() != null && !row.getSceneId().isBlank()
                || row.getTargetType() != null && !"device".equals(row.getTargetType()))
            .map(AlarmConfigEntity::getId).filter(Objects::nonNull).distinct().toList();
        if (ids.isEmpty()) {
            return Mono.empty();
        }
        return rejectManaged(bindings.createQuery().where().in(AlarmRuleBindEntity::getAlarmId, ids).fetch());
    }

    private Mono<Void> rejectManaged(Flux<AlarmRuleBindEntity> rows) {
        return rows.any(row -> isManagedId(row.getRuleId()))
                   .flatMap(found -> found ? Mono.error(invalid("告警配置已关联可视化流程，请先通过发布解除关联")) : Mono.empty());
    }
}
