package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.jetlinks.community.command.rule.data.AlarmInfo;
import org.jetlinks.community.command.rule.data.AlarmResult;
import org.jetlinks.community.command.rule.data.RelieveInfo;
import org.jetlinks.community.rule.engine.alarm.AlarmConstants;
import org.jetlinks.community.rule.engine.alarm.AlarmHandler;
import org.jetlinks.community.rule.engine.entity.AlarmConfigEntity;
import org.jetlinks.community.rule.engine.entity.AlarmRecordEntity;
import org.jetlinks.community.rule.engine.enums.AlarmRecordState;
import org.jetlinks.community.rule.engine.enums.AlarmState;
import org.jetlinks.community.rule.engine.visual.store.VisualReceipt;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.metadata.types.NumberType;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static org.jetlinks.community.rule.engine.visual.VisualFlowStore.*;

/** Resolve the current native facts before every effect. The ordinary scene handler's asynchronous
 * cache and wildcard fallback are deliberately not an authority for a visual action. */
@RequiredArgsConstructor
class VisualActions {
    private final VisualBindings bindings;
    private final VisualRuleProperties settings;
    private final VisualRunRegistry runs;
    private final ReactiveRepository<AlarmConfigEntity, String> alarms;
    private final ReactiveRepository<AlarmRecordEntity, String> records;
    private final ReactiveRepository<VisualReceipt, String> receipts;
    private final ObjectProvider<AlarmHandler> handlers;
    private final ObjectProvider<DeviceRegistry> devices;
    private final ObjectProvider<VisualNotificationChannel> channels;
    private final Map<String, String> pending = new ConcurrentHashMap<>();
    @org.springframework.beans.factory.annotation.Autowired
    VisualCatalog catalog;

    private record Target(VisualRuleProperties.Alarm alarm, VisualRuleProperties.Source source,
                          AlarmConfigEntity config, VisualDevice device) {
        String recordId() {
            return AlarmRecordEntity.generateId(source.deviceId(), "device", alarm.alarmId());
        }
    }

    private static String key(String value) {
        return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.UTF_8)).toString().replace("-", "");
    }

    private static String cycle(String record, long time) {
        return key(record + ":" + time);
    }

    private VisualNotificationChannel channel() {
        var channel = channels.getIfUnique();
        if (channel == null) {
            throw invalid("未装配可确认回执的站内信渠道");
        }
        return channel;
    }

    Mono<VisualOptions> options() {
        var ids = settings.getAlarms().values().stream().filter(VisualRuleProperties.Alarm::valid)
            .map(VisualRuleProperties.Alarm::alarmId).distinct().toList();
        if (ids.isEmpty()) {
            return Mono.just(VisualOptions.of(settings, Map.of()));
        }
        return alarms.createQuery().where().in(AlarmConfigEntity::getId, ids)
            .and(AlarmConfigEntity::getState, AlarmState.enabled)
            .and(AlarmConfigEntity::getTargetType, "device")
            .fetch().filter(config -> config.getLevel() != null && config.getName() != null)
            .collectMap(AlarmConfigEntity::getId).map(rows -> VisualOptions.of(settings, rows));
    }

    private Mono<AlarmConfigEntity> config(String alarm, String node) {
        return alarms.findById(alarm)
            .switchIfEmpty(Mono.error(() -> new VisualFlowException(node, "alarm", "告警配置不存在")))
            .doOnNext(row -> {
                if (row.getState() != AlarmState.enabled) {
                    throw new VisualFlowException(node, "alarm", "告警配置已停用");
                }
                if (!"device".equals(row.getTargetType()) || row.getLevel() == null || row.getName() == null) {
                    throw new VisualFlowException(node, "alarm", "请选择有效的设备告警配置");
                }
            });
    }

    private Mono<Target> target(String alias, String node, String instance) {
        var alarm = settings.alarm(alias, node, true);
        var source = settings.require(alarm.source(), node);
        if (devices.getIfUnique() == null || handlers.getIfUnique() == null) {
            return Mono.error(invalid("未装配设备注册表或原生告警服务"));
        }
        return config(alarm.alarmId(), node).flatMap(row -> {
            if (row.getSceneId() != null && !row.getSceneId().isBlank()) {
                return Mono.error(invalid("请选择未被场景控制的专用告警配置"));
            }
            return bindings.exclusive(alarm.alarmId(), instance)
                .then(VisualDevice.resolve(devices.getObject(), source, node))
                .flatMap(device -> device.operator().getMetadata()
                    .filter(metadata -> {
                        var property = metadata.getPropertyOrNull(source.property());
                        if (property == null || !(property.getValueType() instanceof NumberType<?> number)) {
                            return false;
                        }
                        String unit = number.getUnit() == null ? null : number.getUnit().getSymbol();
                        return Objects.equals(unit, source.unit());
                    })
                    .switchIfEmpty(Mono.error(() -> new VisualFlowException(node, "source", "设备物模型缺少数值属性或单位不一致")))
                    .map(ignore -> new Target(alarm, source, row, device)));
        });
    }

    Mono<Void> check(RuleModel model, boolean activating) {
        return check(model, activating, null);
    }

    Mono<Void> check(RuleModel model, boolean activating, String submitter) {
        return catalog.verify(model, submitter, activating, settings.isActionsEnabled()).thenMany(
            Flux.fromIterable(model.getNodes()).concatMap(node -> {
            var config = node.getConfiguration();
            String alias = (String) config.get("alarm");
            String id = node.getId();
            var kind = VisualNode.ofExecutor(node.getExecutor());
            if (kind == VisualNode.ALARM_STATE) {
                return config(settings.alarm(alias, id, false).alarmId(), id).then();
            }
            if (kind == VisualNode.ALARM && "trigger".equals(config.get("mode"))) {
                if (activating && !settings.isActionsEnabled()) {
                    return Mono.error(invalid("站端业务动作开关未开启，不能发布或运行告警流程"));
                }
                return target(alias, id, model.getId()).flatMap(target ->
                    state(target, model.getId()).then());
            }
            if (kind == VisualNode.NOTIFY && !VisualRef.template(config.get("channel"))) {
                var route = settings.channel((String) config.get("channel"), alias, id);
                return channel().check(route, settings.alarm(alias, id, true).alarmId());
            }
            return Mono.<Void>empty();
        })).then().timeout(Duration.ofSeconds(20), Mono.error(invalid("核对告警或通知依赖超时，请稍后重试")));
    }

    private Mono<AlarmRecordEntity> state(Target target, String instance) {
        return records.findById(target.recordId()).doOnNext(row -> {
            if (!target.source.deviceId().equals(row.getTargetId()) || !"device".equals(row.getTargetType())
                || !target.alarm.alarmId().equals(row.getAlarmConfigId())
                || row.getState() == AlarmRecordState.warning && !instance.equals(row.getSourceId())) {
                throw invalid("该目标存在由其他逻辑控制的告警，请先处置");
            }
        }).defaultIfEmpty(new AlarmRecordEntity());
    }

    /** Called only after the old generation has been fenced and drained. Never restore sample counters. */
    Mono<Void> warm(RuleModel model) {
        return Flux.fromIterable(model.getNodes())
            .filter(node -> VisualNode.WINDOW.type.equals(node.getExecutor()) && node.getConfiguration().containsKey("alarm"))
            .concatMap(node -> target((String) node.getConfiguration().get("alarm"), node.getId(), model.getId())
                .flatMap(target -> state(target, model.getId()).flatMap(row -> {
                    boolean warning = row.getState() == AlarmRecordState.warning;
                    node.addConfiguration("alarming", warning);
                    long time = Math.max(Objects.requireNonNullElse(row.getAlarmTime(), 0L),
                                         Objects.requireNonNullElse(row.getLastAlarmTime(), 0L));
                    node.addConfiguration("lastTransition", time);
                    return receipts.createQuery().where(VisualReceipt::getRecordId, target.recordId())
                        .orderBy(SortOrder.desc(VisualReceipt::getSourceTime)).paging(0, 1).fetch().next()
                        .doOnNext(receipt -> {
                            node.addConfiguration("lastTransition", Math.max(time, receipt.getSourceTime()));
                            if (receipt.getSourceMessage() != null) {
                                node.addConfiguration("lastMessage", receipt.getSourceMessage());
                            }
                        }).then();
                }))).then();
    }

    Mono<Void> drain(String instance) {
        return Mono.defer(() -> pending.containsValue(instance)
            ? Mono.delay(Duration.ofMillis(25)).then(Mono.defer(() -> drain(instance))) : Mono.empty());
    }

    private boolean active(ScheduleJob job) {
        return settings.isRuntimeEnabled() && settings.isActionsEnabled() && runs.active(job);
    }

    Mono<Map<String, Object>> execute(ScheduleJob job, Map<String, Object> data) {
        return Mono.defer(() -> {
            if (!active(job)) {
                return Mono.empty();
            }
            boolean notify = VisualNode.NOTIFY.executor().equals(job.getExecutor());
            var config = job.getConfiguration();
            String alias = (String) config.get("alarm");
            String id = job.getInstanceId();
            String action = notify ? "notify:" + config.get("channel") : "alarm";
            String flight = id + ":" + alias + ":" + action;
            if (pending.putIfAbsent(flight, id) != null) {
                return Mono.error(invalid("上一个动作结果未确认"));
            }
            return Mono.defer(() -> {
                if (!active(job) || !"GOOD".equals(data.get("quality")) || !(data.get("value") instanceof Number)
                    || !(data.get("timestamp") instanceof Number time) || time.longValue() <= 0) {
                    return Mono.error(invalid("动作输入缺少有效的源时间、质量或数值"));
                }
                return target(alias, job.getNodeId(), id).flatMap(target -> {
                    if (!target.alarm.source().equals(data.get("source")) || !target.source.deviceId().equals(data.get("deviceId"))
                        || !target.source.property().equals(data.get("property")) || !Objects.equals(target.source.unit(), data.get("unit"))) {
                        return Mono.error(invalid("设备、属性或单位与已审核的来源不一致"));
                    }
                    return state(target, id).flatMap(row -> notify
                        ? notify(job, data, target, row, time.longValue())
                        : alarm(job, data, target, row, time.longValue()));
                });
            }).timeout(Duration.ofSeconds(12)).doFinally(signal -> pending.remove(flight, id));
        }).onErrorResume(error -> {
            if (VisualNode.ALARM.executor().equals(job.getExecutor())) {
                // The window has already changed direction. Resume only after re-reading the native state.
                String reason = "alarm-unconfirmed";
                if (error instanceof VisualFlowException flow) {
                    reason = "source".equals(flow.getField()) ? "unavailable-device" : "alarm-unavailable";
                }
                runs.reject(job, reason);
            } else {
                runs.record(job, "notify-unconfirmed", data);
            }
            return Mono.empty();
        });
    }

    private Mono<Map<String, Object>> alarm(ScheduleJob job, Map<String, Object> data, Target target,
                                             AlarmRecordEntity row, long time) {
        var config = job.getConfiguration();
        boolean trigger = "trigger".equals(config.get("mode"));
        boolean warning = row.getState() == AlarmRecordState.warning;
        if (trigger == warning || !trigger && (row.getAlarmTime() == null || row.getAlarmTime() >= time)) {
            return Mono.error(invalid("原生告警状态已变化，请重新预热"));
        }
        String cycle = cycle(target.recordId(), trigger ? time : row.getAlarmTime());
        String action = trigger ? "trigger" : "relieve";
        VisualReceipt receipt = receipt(job, data, target, action, cycle, (String) config.get("alarm"), time);
        return once(receipt, job, Mono.defer(() -> {
            AlarmInfo info = trigger ? new AlarmInfo() : new RelieveInfo();
            info.setAlarmConfigId(target.config.getId());
            info.setAlarmConfigSource(AlarmConstants.ConfigKey.alarmConfigSource);
            info.setAlarmName(target.config.getName());
            info.setLevel(target.config.getLevel());
            info.setDescription(target.config.getDescription());
            info.setTargetType("device");
            info.setTargetId(target.source.deviceId());
            info.setTargetName(target.device.name());
            info.setSourceType("rule-instance");
            info.setSourceId(job.getInstanceId());
            info.setSourceName((String) job.getRuleConfiguration("name").orElse(job.getInstanceId()));
            info.setSourceCreatorId(target.device.creatorId());
            info.setAlarmTime(time);
            Map<String, Object> summary = new HashMap<>();
            for (String field : List.of("value", "property", "timestamp", "quality", "unit", "messageId")) {
                if (data.containsKey(field)) {
                    summary.put(field, data.get(field));
                }
            }
            info.setData(summary);
            Mono<? extends AlarmResult> invoke;
            if (trigger) {
                invoke = handlers.getObject().triggerAlarm(info);
            } else {
                var relieve = (RelieveInfo) info;
                relieve.setRelieveTime(time);
                relieve.setRelieveReason("持续阈值已恢复");
                invoke = handlers.getObject().relieveAlarm(relieve);
            }
            return invoke.filter(result -> target.recordId().equals(result.getRecordId()) && (!trigger || result.isFirstAlarm()))
                .flatMap(result -> records.findById(target.recordId()))
                .filter(current -> current.getState() == (trigger ? AlarmRecordState.warning : AlarmRecordState.normal)
                    && (!trigger || Objects.equals(current.getAlarmTime(), time)))
                .map(current -> "confirmed")
                .switchIfEmpty(Mono.error(() -> invalid("原生告警未确认")));
        })).flatMap(status -> {
            if (!"confirmed".equals(status)) {
                return Mono.error(invalid("未确认原生告警变更"));
            }
            Map<String, Object> result = new HashMap<>(data);
            result.put("firstAlarm", trigger);
            result.put("cycle", cycle);
            result.put("alarmNode", job.getNodeId());
            return Mono.just(result);
        });
    }

    private Mono<Map<String, Object>> notify(ScheduleJob job, Map<String, Object> data, Target target,
                                              AlarmRecordEntity row, long time) {
        var config = job.getConfiguration();
        String cycle = cycle(target.recordId(), time);
        if (!Boolean.TRUE.equals(data.get("firstAlarm")) || !cycle.equals(data.get("cycle"))
            || !config.get("alarmNode").equals(data.get("alarmNode")) || row.getState() != AlarmRecordState.warning
            || !Objects.equals(row.getAlarmTime(), time)) {
            return Mono.empty();
        }
        String alias = (String) config.get("channel");
        VisualReceipt receipt = receipt(job, data, target, "notify", cycle, alias, time);
        return receipts.findById(key(cycle + ":trigger"))
            .filter(origin -> "confirmed".equals(origin.getStatus()) && origin.getRunId().equals(receipt.getRunId())
                && origin.getNodeId().equals(config.get("alarmNode")) && origin.getInstanceId().equals(job.getInstanceId()))
            .flatMap(origin -> once(receipt, job, Mono.defer(() -> {
                var route = settings.channel(alias, (String) config.get("alarm"), job.getNodeId());
                var channel = channel();
                // A stalled authorization is a known non-send. Only a timeout after dispatch is ambiguous.
                return channel.check(route, target.alarm.alarmId()).timeout(Duration.ofSeconds(3))
                    .thenReturn(true).onErrorReturn(false)
                    .flatMap(allowed -> {
                        if (!allowed || !active(job)) {
                            return Mono.just("notSubmitted");
                        }
                        var delivery = new VisualNotificationChannel.Delivery(receipt.getId(), target.alarm.alarmId(),
                            target.config.getName(), target.device.name(), (Number) data.get("value"), target.source.unit(),
                            time, route);
                        return channel.send(delivery).map(Enum::name).defaultIfEmpty("unknown");
                    });
            }))).then(Mono.empty());
    }

    private VisualReceipt receipt(ScheduleJob job, Map<String, Object> data, Target target,
                                   String action, String cycle, String resource, long time) {
        var row = new VisualReceipt();
        row.setId(key(cycle + ":" + action + ("notify".equals(action) ? ":" + resource : "")));
        row.setInstanceId(job.getInstanceId());
        row.setNodeId(job.getNodeId());
        row.setRunId((String) job.getRuleConfiguration(VisualRunRegistry.RUN).orElseThrow());
        row.setVersionNo(((Number) job.getRuleConfiguration(VisualRunRegistry.VERSION).orElseThrow()).intValue());
        row.setRecordId(target.recordId());
        row.setCycleId(cycle);
        row.setResource(resource.startsWith("@a:") ? target.alarm.alarmId()
            : resource.startsWith("@n:") ? resource.substring(3) : resource);
        row.setAction(action);
        row.setSourceTime(time);
        row.setSourceMessage((String) data.get("messageId"));
        row.setStatus("unknown");
        row.setUpdatedAt(System.currentTimeMillis());
        return row;
    }

    // Reserve before invoking. Process death, timeout or a lost acknowledgement must never imply "retry".
    private Mono<String> once(VisualReceipt row, ScheduleJob job, Mono<String> action) {
        return changed(receipts.insert(row)).thenReturn(true)
            .onErrorResume(error -> receipts.findById(row.getId()).map(existing -> false).switchIfEmpty(Mono.error(error)))
            .flatMap(created -> {
                if (!created) {
                    return Mono.just("duplicate");
                }
                return Mono.defer(() -> active(job) ? action : Mono.just("notSubmitted"))
                    .timeout(Duration.ofSeconds(8)).onErrorReturn("unknown")
                    .flatMap(status -> update(row, status));
            }).doOnNext(status -> runs.record(job, row.getAction() + "-" + status, Map.of("timestamp", row.getSourceTime())));
    }

    private Mono<String> update(VisualReceipt row, String status) {
        return changed(receipts.createUpdate().set(VisualReceipt::getStatus, status)
            .set(VisualReceipt::getUpdatedAt, System.currentTimeMillis())
            .where(VisualReceipt::getId, row.getId()).and(VisualReceipt::getStatus, row.getStatus()).execute())
            .thenReturn(status);
    }

    Flux<VisualContracts.Receipt> list(String instance, int page, int size) {
        return receipts.createQuery().where(VisualReceipt::getInstanceId, instance)
            .orderBy(SortOrder.desc(VisualReceipt::getSourceTime), SortOrder.desc(VisualReceipt::getUpdatedAt))
            .paging(page, size).fetch().collectList().flatMapMany(Flux::fromIterable)
            .concatMap(row -> {
                var channel = channels.getIfUnique();
                if (channel == null || !"notify".equals(row.getAction())
                    || !Set.of("accepted", "unknown").contains(row.getStatus())) {
                    return Mono.just(VisualContracts.Receipt.of(row));
                }
                return channel.delivered(row.getId()).timeout(Duration.ofSeconds(3)).filter(Boolean.TRUE::equals)
                    .flatMap(delivered -> update(row, "delivered")).doOnNext(row::setStatus)
                    .onErrorResume(error -> Mono.empty()).then(Mono.fromSupplier(() -> VisualContracts.Receipt.of(row)));
            });
    }
}
