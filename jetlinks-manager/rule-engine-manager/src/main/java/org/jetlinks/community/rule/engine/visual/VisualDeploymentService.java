package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.entity.RuleInstanceEntity;
import org.jetlinks.community.rule.engine.enums.RuleInstanceState;
import org.jetlinks.community.rule.engine.visual.store.VisualDraft;
import org.jetlinks.community.rule.engine.visual.store.VisualOperation;
import org.jetlinks.community.rule.engine.visual.store.VisualVersion;
import org.jetlinks.rule.engine.api.RuleEngine;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.api.task.Task;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.jetlinks.community.rule.engine.visual.VisualFlowStore.*;

/**
 * One active scheduler per site. Reserve and finish are independent short transactions.
 * Subscriptions and tasks are always changed outside the database transaction.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualDeploymentService implements VisualRecovery {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private final VisualFlowStore store;
    private final VisualRunRegistry runs;
    private final RuleEngine engine;
    private final Set<String> localOperations = ConcurrentHashMap.newKeySet();

    public enum Action {
        start, stop, publish, rollback
    }

    private enum Outcome {
        RUNNING, STOPPED, ABORTED, CLEANUP_REQUIRED
    }

    private record Plan(VisualOperation operation, VisualVersion target, RuleModel model, boolean start, boolean publish) {
        String id() {
            return operation.getInstanceId();
        }
    }

    public Mono<VisualOperation> execute(String id, String actor, Action action, Control command) {
        if (command.requestId() == null || !command.requestId().matches("[a-zA-Z0-9_-]{1,64}")
            || command.controlRev() == null || command.expectedVersion() == null || command.expectedVersion() < 0
            || command.targetVersion() == null || command.targetVersion() < 0) {
            return Mono.error(invalid("请提供有效的请求 ID、控制修订号和版本"));
        }
        // Cache just this request to finish the operation even when the browser disconnects mid-deployment.
        return store.managed(id).flatMap(row -> previous(id, actor, action, command)
            .switchIfEmpty(Mono.defer(() -> submit(row, actor, action, command))
                .onErrorResume(error -> previous(id, actor, action, command).switchIfEmpty(Mono.error(error)))))
            .cache();
    }

    private Mono<VisualOperation> submit(Managed row, String actor, Action action, Control command) {
        if (action != Action.stop) {
            return prepare(row, actor, action, command).flatMap(this::apply);
        }
        // Only a command which saw the current revision may follow a racing transition.
        // A stale stop from an old browser tab cannot cancel a later, unrelated deployment.
        if (!command.controlRev().equals(row.draft().getControlRev()) || command.expectedVersion() != row.version()
            || !command.expectedVersion().equals(command.targetVersion())) {
            return Mono.error(conflict());
        }
        return store.noScene(row.id()).then(Mono.defer(() -> stop(row, actor, command)))
            .onErrorResume(BusinessException.class, error -> {
                if (error.getStatus() != 409) {
                    return Mono.error(error);
                }
                return previous(row.id(), actor, action, command).switchIfEmpty(Mono.defer(() ->
                    store.operations.createQuery().where(VisualOperation::getInstanceId, row.id())
                        .and(VisualOperation::getControlRev, command.controlRev())
                        .and().in(VisualOperation::getAction, List.of("start", "publish", "rollback"))
                        .fetchOne().switchIfEmpty(Mono.error(error))
                        .then(store.managed(row.id())).flatMap(current -> stop(current, actor, command))));
            });
    }

    private Mono<VisualOperation> stop(Managed row, String actor, Control command) {
        String pending = row.draft().getPending();
        var stop = operation(row, actor, Action.stop, new Control(command.requestId(),
            row.draft().getControlRev(), row.version(), row.version()));
        if (!command.controlRev().equals(stop.getControlRev())) {
            stop.setRequestedControlRev(command.controlRev());
            stop.setRequestedVersion(command.expectedVersion());
        }
        if (NONE.equals(pending)) {
            return apply(new Plan(stop, null, null, false, false));
        }
        // Serialize the stop with the owner's final commit. Do not launch a second scheduler transaction.
        return changed(store.operations.createUpdate()
            .set(VisualOperation::getStopId, stop.getId())
            .set(VisualOperation::getMessage, "已受理停用，正在取消切换")
            .where(VisualOperation::getInstanceId, row.id())
            .and(VisualOperation::getId, pending)
            .and(VisualOperation::getPhase, "pending")
            .and().in(VisualOperation::getAction, List.of("start", "publish", "rollback"))
            .and().isNull(VisualOperation::getStopId).execute())
            .then(changed(store.operations.insert(stop)))
            .as(store.transactions::transactional)
            .thenReturn(stop);
    }

    private Mono<VisualOperation> apply(Plan plan) {
        // Startup recovery runs asynchronously. A request accepted by this JVM while recovery
        // is scanning the database is live, even if it already committed a pending reservation.
        String operationId = plan.operation.getId();
        return Mono.defer(() -> {
            localOperations.add(operationId);
            return reserve(plan).flatMap(this::deploy);
        }).doFinally(signal -> localOperations.remove(operationId));
    }

    private Mono<VisualOperation> previous(String id, String actor, Action action, Control command) {
        return store.operations.createQuery().where(VisualOperation::getInstanceId, id)
            .and(VisualOperation::getActorId, actor)
            .and(VisualOperation::getRequestId, command.requestId()).fetchOne()
            .doOnNext(op -> {
                String revision = Objects.requireNonNullElse(op.getRequestedControlRev(), op.getControlRev());
                int before = Objects.requireNonNullElse(op.getRequestedVersion(), op.getPreviousVersion());
                int target = Objects.requireNonNullElse(op.getRequestedVersion(), op.getTargetVersion());
                if (!action.name().equals(op.getAction()) || command.targetVersion() != target
                    || command.expectedVersion() != before || !command.controlRev().equals(revision)) {
                    throw new BusinessException("相同请求 ID 的操作参数不一致", 409);
                }
            });
    }

    private VisualOperation operation(Managed row, String actor, Action action, Control command) {
        VisualOperation op = new VisualOperation();
        op.setId(token());
        op.setInstanceId(row.id());
        op.setActorId(actor);
        op.setAction(action.name());
        op.setRequestId(command.requestId());
        op.setControlRev(command.controlRev());
        op.setPreviousVersion(row.version());
        op.setTargetVersion(command.targetVersion());
        op.setPhase("pending");
        op.setUpdatedAt(System.currentTimeMillis());
        return op;
    }

    private Mono<Plan> prepare(Managed row, String actor, Action action, Control command) {
        row.checkControl(command.controlRev());
        boolean publish = action == Action.publish || action == Action.rollback;
        boolean start = action == Action.start || publish && row.instance().getState() == RuleInstanceState.started;
        if (row.version() != command.expectedVersion() || !publish && command.targetVersion() != row.version()) {
            throw conflict();
        }
        if (start && !store.settings.isRuntimeEnabled()) {
            throw invalid("站端未开启可视化规则运行，请检查运行开关");
        }
        var op = operation(row, actor, action, command);
        Mono<VisualVersion> version = publish
            ? store.version(row.id(), command.targetVersion()).filter(candidate ->
                "approved".equals(candidate.getReviewState()) && candidate.getPublishedAt() == null
                    && candidate.getBaseVersion() == row.version() && candidate.getVersionNo() > row.version()
                    && (candidate.getSourceVersion() > 0) == (action == Action.rollback))
                .switchIfEmpty(Mono.error(() -> invalid("需要基于当前发布版本且已批准的候选版本")))
            : store.published(row);
        return store.noScene(row.id()).then(version).map(candidate -> {
            RuleModel model = store.checked(candidate);
            model.setName(row.instance().getName());
            return new Plan(op, candidate, model, start, publish);
        }).delayUntil(plan -> store.actions.check(plan.model, true, plan.target.getSubmitterId())
            .then(publish ? Mono.empty() : store.projections.verify(plan.model)));
    }

    private Mono<Plan> reserve(Plan plan) {
        VisualOperation op = plan.operation;
        return changed(store.drafts.createUpdate()
                            .set(VisualDraft::getPending, op.getId())
                            .where(VisualDraft::getId, plan.id())
                            .and(VisualDraft::getControlRev, op.getControlRev())
                            .and(VisualDraft::getPending, NONE).execute())
            .then(changed(store.operations.insert(op)))
            .as(store.transactions::transactional)
            .thenReturn(plan)
            .onErrorResume(error -> {
                // The reservation can commit before its acknowledgement is lost. Only this
                // invocation generated op.id. A retry with the same requestId has a different
                // operation id and must only observe the original operation.
                return store.operations.findById(op.getId())
                    .filter(found -> plan.id().equals(found.getInstanceId()) && "pending".equals(found.getPhase()))
                    .flatMap(found -> store.managed(plan.id()))
                    .filter(current -> op.getId().equals(current.draft().getPending())
                        && op.getControlRev().equals(current.draft().getControlRev()))
                    .map(current -> plan)
                    .switchIfEmpty(Mono.error(error));
            });
    }

    private Mono<VisualOperation> deploy(Plan plan) {
        return Mono.defer(() -> {
            String id = plan.id();
            String run = plan.start ? runs.prepare(plan.model, plan.target.getVersionNo()) : NONE;
            return alreadyRunning(plan).flatMap(healthy -> {
                if (healthy) {
                    return finish(plan, Outcome.RUNNING, "已在运行");
                }
                if (plan.start) {
                    runs.begin(id, run);
                } else {
                    runs.deactivate(id);
                }
                Mono<Void> change = store.actions.drain(id).then(Mono.defer(() -> shutdown(id)));
                if (plan.start) {
                    change = change.then(Mono.defer(() -> store.actions.warm(plan.model)))
                                   .then(Mono.defer(() -> store.operations.findById(plan.operation.getId())
                                       .filter(current -> "pending".equals(current.getPhase()) && current.getStopId() == null)
                                       .switchIfEmpty(Mono.error(VisualFlowStore::conflict))))
                                   .then(Mono.defer(() -> engine.startRule(id, plan.model).then()))
                                   .then(Mono.defer(() -> verify(plan, run)));
                }
                return change.timeout(TIMEOUT)
                    .then(Mono.defer(() -> finish(plan, plan.start ? Outcome.RUNNING : Outcome.STOPPED, "操作已完成")))
                    .doOnSuccess(result -> {
                        if (plan.start) {
                            runs.activate(id, run);
                        }
                    });
            });
        }).onErrorResume(error -> compensate(plan, error));
    }

    private Mono<Boolean> alreadyRunning(Plan plan) {
        if (!plan.start || plan.publish) {
            return Mono.just(false);
        }
        return engine.getTasks(plan.id()).collectList().flatMap(tasks -> {
            if (tasks.size() != plan.model.getNodes().size() || !tasks.stream().allMatch(task ->
                runs.active(task.getJob()) && task.getJob().getRuleConfiguration(VisualRunRegistry.VERSION)
                                                   .filter(plan.target.getVersionNo()::equals).isPresent())) {
                return Mono.just(false);
            }
            return Flux.fromIterable(tasks).concatMap(task -> task.getState().defaultIfEmpty(Task.State.unknown))
                       .all(Task.State.running::equals);
        }).timeout(TIMEOUT);
    }

    private Mono<Void> verify(Plan plan, String run) {
        Set<String> expected = new HashSet<>();
        plan.model.getNodes().forEach(node -> expected.add(node.getId()));
        return engine.getTasks(plan.id()).concatMap(task -> task.getState().defaultIfEmpty(Task.State.unknown)
            .doOnNext(state -> {
                if (state != Task.State.running || !expected.remove(task.getJob().getNodeId())
                    || !run.equals(task.getJob().getRuleConfiguration(VisualRunRegistry.RUN).orElse(null))) {
                    throw invalid("任务的状态或运行版本不一致");
                }
            })).then(Mono.fromRunnable(() -> {
                if (!expected.isEmpty()) {
                    throw invalid("部分流程任务未启动 " + expected);
                }
            }));
    }

    private Mono<Void> shutdown(String id) {
        // LocalScheduler drops its per-instance index in doAfterTerminate. A synchronous
        // resubscription here can otherwise lose a newly deployed group of tasks.
        return engine.getTasks(id).hasElements().flatMap(active -> {
            if (!active) {
                return Mono.empty();
            }
            return engine.shutdown(id)
                         .then(Mono.defer(() -> Mono.delay(Duration.ofMillis(25))
                             .flatMap(tick -> engine.getTasks(id).hasElements()).filter(any -> !any))
                             .repeatWhenEmpty(repeats -> repeats.take(39)))
                         .switchIfEmpty(Mono.error(() -> invalid("仍有未停止的任务")))
                         .then();
        });
    }

    private Mono<VisualOperation> finish(Plan plan, Outcome outcome, String message) {
        VisualOperation operation = plan.operation;
        boolean running = outcome == Outcome.RUNNING;
        String phase = running || outcome == Outcome.STOPPED ? "done" : "failed";
        long now = System.currentTimeMillis();
        var draft = store.drafts.createUpdate()
                         .set(VisualDraft::getControlRev, token())
                         .set(VisualDraft::getPending, NONE);
        var instance = store.instances.createUpdate()
                            .set(RuleInstanceEntity::getState, running ? RuleInstanceState.started : RuleInstanceState.disable);
        Mono<Void> publication = Mono.empty();
        if ("done".equals(phase) && plan.publish) {
            VisualVersion version = plan.target;
            draft.set(VisualDraft::getPublishedRev, version.getRev());
            instance.set(RuleInstanceEntity::getModelMeta, version.getContent())
                    .set(RuleInstanceEntity::getModelVersion, version.getVersionNo());
            publication = store.projections.project(plan.id(), plan.model)
                .then(changed(store.versions.createUpdate().set(VisualVersion::getPublishedAt, now)
                                       .where(VisualVersion::getId, version.getId())
                                       .and(VisualVersion::getReviewState, "approved")
                                       .and().isNull(VisualVersion::getPublishedAt).execute()));
        }
        // Claim the operation first. A concurrent stop either wins this predicate or sees the
        // committed revision and stops it. No candidate becomes visible during compensation.
        var claim = store.operations.createUpdate()
            .set(VisualOperation::getPhase, phase)
            .set(VisualOperation::getUpdatedAt, now)
            .set(VisualOperation::getMessage, message)
            .where(VisualOperation::getId, operation.getId())
            .and(VisualOperation::getPhase, "pending");
        if ("done".equals(phase)) {
            claim.and().isNull(VisualOperation::getStopId);
        }
        return changed(claim.execute())
            .then(changed(draft.where(VisualDraft::getId, plan.id())
                            .and(VisualDraft::getPending, operation.getId())
                            .and(VisualDraft::getControlRev, operation.getControlRev()).execute()))
            .then(changed(instance.where(RuleInstanceEntity::getId, plan.id())
                                  .and(RuleInstanceEntity::getModelType, FORMAT)
                                  .and(RuleInstanceEntity::getModelVersion, operation.getPreviousVersion()).execute()))
            .then(publication)
            .then("failed".equals(phase) ? finishStop(operation, outcome, now) : Mono.empty())
            .as(store.transactions::transactional)
            .then(Mono.fromSupplier(() -> {
                operation.setPhase(phase);
                operation.setMessage(message);
                operation.setUpdatedAt(now);
                return operation;
            }));
    }

    private Mono<Void> finishStop(VisualOperation owner, Outcome outcome, long now) {
        boolean stopped = outcome == Outcome.ABORTED;
        return store.operations.findById(owner.getId()).mapNotNull(VisualOperation::getStopId)
            .flatMap(stop -> changed(store.operations.createUpdate()
                .set(VisualOperation::getPhase, stopped ? "done" : "failed")
                .set(VisualOperation::getMessage, stopped ? "切换已中断，流程已停用" : "输入已关闭，请重试停用以确认任务清理")
                .set(VisualOperation::getUpdatedAt, now)
                .where(VisualOperation::getId, stop)
                .and(VisualOperation::getInstanceId, owner.getInstanceId())
                .and(VisualOperation::getAction, "stop")
                .and(VisualOperation::getPhase, "pending").execute()));
    }

    private Mono<VisualOperation> compensate(Plan plan, Throwable error) {
        return store.operations.findById(plan.operation.getId()).flatMap(op -> {
            if (!"pending".equals(op.getPhase())) {
                // A commit acknowledgement can be lost after the database has accepted the change.
                if ("done".equals(op.getPhase()) && plan.start && plan.model != null) {
                    runs.activate(plan.id(), (String) plan.model.getConfiguration().get(VisualRunRegistry.RUN));
                }
                return Mono.just(op);
            }
            if (op.getStopId() == null) {
                log.error("可视化规则操作失败，实例 {}，操作 {}", plan.id(), op.getId(), error);
            }
            return abort(op, op.getStopId() == null ? "启动或切换失败，流程已停用，原发布版本保留" : "停用优先，切换已取消");
        });
    }

    private Mono<VisualOperation> abort(VisualOperation operation, String message) {
        String id = operation.getInstanceId();
        runs.deactivate(id);
        return store.actions.drain(id).then(Mono.defer(() -> shutdown(id))).timeout(TIMEOUT)
            .thenReturn(Outcome.ABORTED)
            .onErrorResume(failure -> {
                log.error("清理实例 {} 失败", id, failure);
                return Mono.just(Outcome.CLEANUP_REQUIRED);
            }).flatMap(outcome -> finish(new Plan(operation, null, null, false, false), outcome,
                outcome == Outcome.CLEANUP_REQUIRED ? "输入已关闭，任务清理未确认，请重试停用" : message));
    }

    public Mono<VisualOperation> operation(String id, String operationId) {
        return store.managed(id).then(store.operations.findById(operationId))
                    .filter(op -> id.equals(op.getInstanceId()))
                    .switchIfEmpty(Mono.error(VisualFlowStore::absent));
    }

    public Flux<VisualOperation> logs(String id, int page, int size) {
        checkPage(page, size);
        return store.managed(id).flatMapMany(row -> store.operations.createQuery()
                    .where(VisualOperation::getInstanceId, id).orderBy(SortOrder.desc(VisualOperation::getUpdatedAt))
                    .paging(page, size).fetch());
    }

    public Mono<List<VisualRunRegistry.Result>> events(String id, int page, int size) {
        checkPage(page, size);
        return store.managed(id).map(row -> runs.results(id, row.version(), page * size, size));
    }

    public Flux<Receipt> receipts(String id, int page, int size) {
        checkPage(page, size);
        return store.managed(id).flatMapMany(row -> store.actions.list(id, page, size));
    }

    private static void checkPage(int page, int size) {
        if (page < 0 || page > 100000 || size < 1 || size > 100) {
            throw invalid("分页参数超出范围");
        }
    }

    public Flux<TaskInfo> tasks(String id) {
        return store.managed(id).flatMapMany(row -> engine.getTasks(id)
            .filter(task -> VisualRunRegistry.isVisual(task.getJob()))
            .concatMap(task -> task.getState().defaultIfEmpty(Task.State.unknown).map(state ->
                new TaskInfo(task.getJob().getNodeId(), task.getJob().getName(), task.getJob().getExecutor(),
                             runs.active(task.getJob()) ? state.name() : "inactive",
                             ((Number) task.getJob().getRuleConfiguration(VisualRunRegistry.VERSION).orElse(0)).intValue()))));
    }

    private Mono<List<String>> recoveryPage(String after) {
        return store.drafts.createQuery().select(VisualDraft::getId)
            .where().gt(VisualDraft::getId, after)
            .orderBy(SortOrder.asc(VisualDraft::getId)).paging(0, 100)
            .fetch().map(VisualDraft::getId).collectList();
    }

    @Override
    public Mono<Void> recover() {
        // Only the existing scheduler startup hook calls this. We do not replay unconfirmed actions.
        return recoveryPage("vf-")
            .expand(page -> page.size() == 100 ? recoveryPage(page.get(page.size() - 1)) : Mono.empty())
            .concatMapIterable(page -> page, 1)
            .filter(VisualFlowStore::isManagedId)
            .concatMap(id -> store.managed(id).flatMap(row -> {
                if (!NONE.equals(row.draft().getPending())) {
                    if (localOperations.contains(row.draft().getPending())) {
                        return Mono.empty();
                    }
                    return operation(id, row.draft().getPending())
                        .filter(operation -> "pending".equals(operation.getPhase()))
                        .switchIfEmpty(Mono.error(VisualFlowStore::conflict))
                        .flatMap(operation -> abort(operation, "操作因服务中断未完成，已停用，请核对后重新启用"));
                }
                if (row.instance().getState() != RuleInstanceState.started || !store.settings.isRuntimeEnabled()) {
                    return Mono.empty();
                }
                var command = new Control(token(), row.draft().getControlRev(), row.version(), row.version());
                return execute(id, "system-recovery", Action.start, command)
                    .onErrorResume(error -> error instanceof VisualFlowException
                        || error instanceof BusinessException conflict && conflict.getStatus() == 422,
                        error -> unavailable(row, command));
            }).onErrorResume(err -> {
                log.error("可视化实例 {} 未恢复，请核对资源映射和已发布版本", id, err);
                return Mono.empty();
            })).then();
    }

    private Mono<VisualOperation> unavailable(Managed row, Control command) {
        // Validation failed before the normal reservation. Record this failed attempt and do
        // not automatically resume a disabled or reassigned business target on a later restart.
        var op = operation(row, "system-recovery", Action.start, command);
        return store.noScene(row.id())
            .then(reserve(new Plan(op, null, null, false, false)))
            .flatMap(plan -> abort(plan.operation, "未恢复，站端资源、执行器或版本校验未通过，核对后请手动启用"));
    }
}
