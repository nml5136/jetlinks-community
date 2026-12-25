package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.RuleDataHelper;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import org.jetlinks.rule.engine.api.task.TaskExecutor;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;
import org.jetlinks.rule.engine.defaults.FunctionTaskExecutor;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

record VisualActionExecutor(VisualNode type, VisualFlowStore store, VisualRunRegistry runs) implements TaskExecutorProvider {
    @Override
    public String getExecutor() {
        return type.executor();
    }

    @Override
    public Mono<TaskExecutor> createTask(ExecutionContext context) {
        var job = context.getJob();
        if (type == VisualNode.NOTIFY && VisualRef.template(job.getConfiguration().get("channel"))) {
            return new VisualWorker(type, store, runs).createTask(context);
        }
        if (!VisualRunRegistry.isVisual(job) || !VisualRunRegistry.isManagedId(job.getInstanceId())
            || !store.settings.isRuntimeEnabled() || !store.settings.isActionsEnabled()) {
            return Mono.error(VisualFlowStore.invalid("未授权的业务动作"));
        }
        return Mono.just(new FunctionTaskExecutor(type.label, context) {
            @Override
            protected Publisher<RuleData> apply(RuleData input) {
                if (!runs.active(job)) {
                    return Mono.empty();
                }
                // The local bus only transports data. Dispatch authority comes from the confirmed version and exact binding.
                return store.authorize(job, type)
                    .then(Mono.defer(() -> runs.active(job) && store.settings.isActionsEnabled()
                        ? store.actions.execute(job, RuleDataHelper.toContextMap(input)) : Mono.empty()))
                    .map(context::newRuleData)
                    .onErrorResume(error -> {
                        runs.reject(job, "binding-unavailable");
                        return Mono.empty();
                    });
            }
        });
    }
}
