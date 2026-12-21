package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.RuleDataHelper;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import org.jetlinks.rule.engine.api.task.TaskExecutor;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;
import org.jetlinks.rule.engine.defaults.AbstractTaskExecutor;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Local tasks own their subscriptions. Async I/O is detached from device and rule-engine event publishers. */
record VisualWorker(VisualNode type, VisualFlowStore store, VisualRunRegistry runs) implements TaskExecutorProvider {
    @Override
    public String getExecutor() {
        return type.executor();
    }

    private boolean external() {
        return type.connector() || type == VisualNode.NOTIFY;
    }

    @Override
    public Mono<TaskExecutor> createTask(ExecutionContext context) {
        var job = context.getJob();
        return Mono.fromCallable(() -> {
            if (!VisualRunRegistry.isVisual(job) || !type.executor().equals(job.getExecutor())
                || !VisualRunRegistry.isManagedId(job.getInstanceId()) || !store.settings.isRuntimeEnabled()
                || external() && !store.settings.isActionsEnabled()) {
                throw new IllegalStateException("该可视化任务尚未授权");
            }
            return new Worker(context);
        });
    }

    private final class Worker extends AbstractTaskExecutor {
        private final ScheduleJob job;
        private final Map<String, Object> config;
        private final VisualConnector adapter;

        Worker(ExecutionContext context) {
            super(context);
            this.job = context.getJob();
            this.config = job.getConfiguration();
            this.adapter = external() ? store.actions.catalog.connector(type, job.getNodeId()) : null;
        }

        @Override
        public String getName() {
            return type.label;
        }

        private boolean active() {
            return runs.active(job) && store.settings.isRuntimeEnabled()
                && (!external() || store.settings.isActionsEnabled());
        }

        private Mono<Void> authorize() {
            return store.authorize(job, type).doOnError(error -> runs.reject(job, "binding-unavailable"));
        }

        @Override
        protected Disposable doStart() {
            if (type == VisualNode.PLUGIN) {
                return runs.duringRun(job, Mono.defer(this::authorize)
                    .then(Mono.defer(() -> adapter.attach(context))).flux())
                    .subscribe(ignored -> {}, error -> runs.reject(job, "plugin-failed"));
            }
            Flux<Map<String, Object>> source;
            if (type.needsInput(config) || type == VisualNode.LINK_IN) {
                source = context.getInput().accept().map(rule -> {
                    var data = RuleDataHelper.toContextMap(rule);
                    if (type != VisualNode.FUNCTION || !"script".equals(config.get("mode"))) return data;
                    return VisualScript.message(rule, data);
                });
            } else if (type.listener() || type == VisualNode.INJECT) {
                source = runs.watch(job, type);
                if (type == VisualNode.INJECT) source = source.mergeWith(automatic());
            } else {
                // Subscribe after activation, check the approved binding before receiving external messages.
                source = runs.duringRun(job, Mono.defer(this::authorize).thenMany(Flux.defer(() -> adapter.subscribe(type, job))));
            }
            var input = source.filter(ignored -> active())
                .onBackpressureBuffer(64, ignored -> runs.reject(job, "input-overflow"))
                .publishOn(Schedulers.parallel(), 1);
            Flux<Void> execution;
            if (type == VisualNode.DATABASE && "batch".equals(config.get("operation"))) {
                int size = ((Number) config.get("buffer")).intValue();
                var timeout = Duration.ofMillis(((Number) config.get("timeoutMs")).longValue());
                execution = input.bufferTimeout(size, timeout, true).filter(rows -> !rows.isEmpty())
                    .concatMap(rows -> batch(rows).onErrorResume(error -> failed(rows.get(0))), 1);
            } else if (type == VisualNode.TRIGGER) {
                execution = triggers(input);
            } else if (type == VisualNode.KAFKA_OUT) {
                int concurrency = ((Number) config.getOrDefault("threadSize", 1)).intValue();
                execution = input.flatMap(data -> Mono.defer(() -> handle(data)).onErrorResume(error -> failed(data)), concurrency, 1);
            } else {
                execution = input.concatMap(data -> Mono.defer(() -> handle(data)).onErrorResume(error -> failed(data)), 0);
            }
            if (adapter != null) execution = adapter.duringJob(type, job, execution);
            return execution.subscribe(ignored -> {}, error -> runs.reject(job, "input-failed"));
        }

        private Flux<Map<String, Object>> automatic() {
            Flux<Long> ticks = Flux.empty();
            if (config.get("onceMs") instanceof Number ms) {
                ticks = Mono.delay(Duration.ofMillis(ms.longValue())).flux();
            }
            if (config.get("repeat") instanceof String seconds) {
                ticks = ticks.mergeWith(Flux.interval(Duration.ofSeconds(Long.parseLong(seconds))));
            }
            if (config.get("crontab") instanceof String cron) {
                ticks = ticks.mergeWith(NodeRedRuleModelParserStrategy.cron(job.getNodeId(), cron).flux());
            }
            return runs.duringRun(job, ticks.onBackpressureDrop().map(tick -> Map.of("timestamp", System.currentTimeMillis())));
        }

        private Mono<Void> batch(List<Map<String, Object>> rows) {
            return Mono.defer(this::authorize).then(Mono.defer(() -> {
                if (!active()) return Mono.empty();
                return adapter.batch(job, rows).timeout(Duration.ofSeconds(12))
                    .flatMap(count -> forward(VisualTransforms.result(rows.get(rows.size() - 1), Map.of("value", count, "affectedRows", count))));
            }));
        }

        private Mono<Void> failed(Map<String, Object> data) {
            runs.record(job, "failed", data);
            return Mono.empty();
        }

        private Mono<Void> handle(Map<String, Object> data) {
            if (!active()) {
                return Mono.empty();
            }
            if (Boolean.TRUE.equals(data.get("_visualDecodeError"))) return failed(data);
            if (type == VisualNode.DEBUG) {
                if (Boolean.FALSE.equals(config.get("active"))) return Mono.empty();
                String field = (String) config.get("field");
                var values = VisualTransforms.values(data);
                Object selected = VisualTransforms.resolve(values, field);
                if ("*".equals(field)) {
                    runs.record(job, "result", values);
                } else if (selected == null) {
                    runs.record(job, "missing-field", data);
                } else {
                    runs.record(job, "result", Map.of("value", selected));
                }
                return Mono.empty();
            }
            if (type == VisualNode.FUNCTION && "script".equals(config.get("mode"))) {
                return runs.script(job, data).concatMap(item -> {
                    if (!active()) return Mono.empty();
                    if (!config.containsKey("ports")) return forward(item.data());
                    runs.record(job, "output", item.data());
                    return Flux.fromIterable(VisualScript.targets(config, item.port()))
                        .concatMap(target -> context.getOutput().write(target, context.newRuleData(item.data()))).then();
                }).then();
            }
            if (adapter == null) {
                return forward(VisualTransforms.apply(type, job.getNodeId(), config, data));
            }
            return authorize().then(Mono.defer(() -> {
                if (!active()) {
                    return Mono.empty();
                }
                if (!type.needsInput(config)) {
                    return forward(data);
                }
                long timeout = ((Number) config.getOrDefault("timeoutMs", 12000)).longValue();
                return adapter.applyMany(type, job, data).timeout(Duration.ofMillis(timeout))
                    .concatMap(this::forward).then();
            }));
        }

        private Mono<Void> forward(Map<String, Object> data) {
            if (!active()) {
                return Mono.empty();
            }
            if (type.outputs == 0 && type != VisualNode.LINK_OUT) {
                runs.record(job, "sent", data);
                return Mono.empty();
            }
            if (!type.needsInput(config)) {
                runs.record(job, "input", data);
            }
            return context.getOutput().write(context.newRuleData(data)).then();
        }

        private Flux<Void> triggers(Flux<Map<String, Object>> input) {
            var keys = new java.util.HashSet<String>();
            return input.filter(data -> {
                    String key = VisualTrigger.key(config, data);
                    if (keys.size() >= 128 && !keys.contains(key)) {
                        runs.record(job, "dropped", data);
                        return false;
                    }
                    keys.add(key);
                    return true;
                })
                .groupBy(data -> VisualTrigger.key(config, data))
                .flatMap(group -> {
                    var state = new VisualTrigger(config);
                    return group.map(data -> Map.entry(state.accept(data), data))
                        .filter(event -> event.getKey() != VisualTrigger.Action.IGNORE)
                        .switchMap(event -> {
                            if (event.getKey() == VisualTrigger.Action.RESET) return Flux.empty();
                            Mono<Void> immediate = event.getKey() == VisualTrigger.Action.BEGIN
                                ? emit(state, false) : Mono.empty();
                            var duration = Duration.ofMillis(state.delay());
                            Flux<Void> later = state.mode("block") ? Flux.empty() : state.mode("loop")
                                ? Flux.interval(duration).onBackpressureDrop().concatMap(t -> emit(state, true))
                                : Mono.delay(duration).flatMap(t -> emit(state, true)).flux();
                            return immediate.thenMany(later).onErrorResume(error -> failed(event.getValue()));
                        });
                }, 128, 1);
        }

        private Mono<Void> emit(VisualTrigger state, boolean timeout) {
            return Mono.defer(() -> {
                var next = state.emit(timeout, System.currentTimeMillis());
                return next.isEmpty() ? Mono.empty() : forward(next);
            });
        }
    }
}
