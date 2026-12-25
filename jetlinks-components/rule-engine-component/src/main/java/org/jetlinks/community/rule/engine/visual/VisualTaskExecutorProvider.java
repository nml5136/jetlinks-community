package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.core.event.Subscription;
import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.RuleDataHelper;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import org.jetlinks.rule.engine.api.task.TaskExecutor;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;
import org.jetlinks.rule.engine.defaults.AbstractTaskExecutor;
import org.jetlinks.rule.engine.defaults.FunctionTaskExecutor;
import org.reactivestreams.Publisher;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RequiredArgsConstructor
public class VisualTaskExecutorProvider implements TaskExecutorProvider {
    private final VisualNode type;
    private final VisualRunRegistry runs;
    private final VisualRuleProperties properties;
    private final EventBus bus;

    private final DeviceRegistry registry;

    public VisualTaskExecutorProvider(VisualNode type, VisualRunRegistry runs, VisualRuleProperties properties, EventBus bus) {
        this(type, runs, properties, bus, null);
    }

    @Override
    public String getExecutor() {
        return type.executor();
    }

    @Override
    public Mono<TaskExecutor> createTask(ExecutionContext context) {
        return Mono.fromCallable(() -> {
            if (!properties.isRuntimeEnabled() || !VisualRunRegistry.isVisual(context.getJob())) {
                throw new IllegalStateException("可视化规则运行未开启");
            }
            return type.input ? new Router(context) : new LocalInput(context);
        });
    }

    private final class Router extends FunctionTaskExecutor {
        private final ThresholdWindow window = new ThresholdWindow();
        private final Mono<Void> authorization;

        Router(ExecutionContext context) {
            super(type.label, context);
            authorization = type == VisualNode.INFO && Boolean.TRUE.equals(context.getJob().getConfiguration().get("selected"))
                ? runs.inputGuard(context.getJob(), type) : Mono.empty();
        }

        @Override
        @SuppressWarnings("unchecked")
        protected Publisher<RuleData> apply(RuleData input) {
            var job = context.getJob();
            if (!runs.active(job)) {
                return Mono.empty();
            }
            Map<String, Object> data = RuleDataHelper.toContextMap(input);
            if (type == VisualNode.TRACE) {
                runs.record(job, "result", data);
                return Mono.empty();
            }
            Map<String, Object> config = job.getConfiguration();
            if (type == VisualNode.MAPPING) {
                var mapped = VisualFields.copy(config, data);
                if (mapped.isEmpty()) {
                    runs.record(job, "missing-field", data);
                    return Mono.empty();
                }
                return Mono.just(context.newRuleData(mapped));
            }
            if (type == VisualNode.INFO) {
                String alias = (String) config.get("source");
                boolean selected = Boolean.TRUE.equals(config.get("selected"));
                if (!selected && !alias.equals(data.get("source"))) {
                    return Mono.empty();
                }
                if (VisualNode.EVENT.type.equals(config.get("origin"))) {
                    alias = properties.event(alias, job.getNodeId()).source();
                }
                var source = properties.require(alias, job.getNodeId());
                if (!selected && !source.deviceId().equals(data.get("deviceId"))) {
                    return Mono.empty();
                }
                return authorization.then(Mono.defer(() -> VisualDevice.resolve(registry, source, job.getNodeId())))
                    .filter(ignored -> runs.active(job)).map(device -> {
                    Map<String, Object> result = new HashMap<>(data);
                    if (selected) result.put("deviceId", source.deviceId());
                    result.put("productId", device.productId());
                    result.put("deviceName", device.name());
                    return context.newRuleData(result);
                }).onErrorResume(error -> {
                    runs.record(job, "unavailable-device", data);
                    return Mono.empty();
                });
            }
            List<Integer> matched = type == VisualNode.SWITCH
                ? VisualConditions.ports(config, data)
                : window.accept(config, data);
            runs.record(job, matched.isEmpty() ? "filtered" : "ports " + matched, data);
            List<List<String>> ports = (List<List<String>>) config.get("ports");
            return Flux.fromIterable(matched)
                       .concatMapIterable(ports::get)
                       .concatMap(target -> context.getOutput().write(target, Mono.just(context.newRuleData(input))))
                       .then(Mono.empty());
        }
    }

    private final class LocalInput extends AbstractTaskExecutor {
        private final boolean dynamic;
        private final Mono<Void> authorization;

        LocalInput(ExecutionContext context) {
            super(context);
            var job = context.getJob();
            var field = type == VisualNode.ALARM_STATE ? "alarm" : "source";
            dynamic = job.getConfiguration().get(field) instanceof String value && value.startsWith("@");
            authorization = dynamic ? runs.inputGuard(job, type) : Mono.empty();
        }

        @Override
        public String getName() {
            return type.label;
        }

        @Override
        protected Disposable doStart() {
            var job = context.getJob();
            var samples = new VisualSamples();
            var binding = VisualSamples.bind(type, job.getConfiguration(), properties, job.getNodeId());
            var subscription = Subscription.builder()
                                 .subscriberId("visual:" + VisualRunRegistry.channel(job) + ":" + job.getNodeId())
                                 .topics(binding.topic()).local().build();
            // Read-only, synchronous branches need no handoff. A branch with device metadata or
            // business effects must never hold the device's own publication until its I/O completes.
            var ordered = dynamic || Boolean.TRUE.equals(job.getConfiguration().get("ordered"))
                ? new VisualOrderedInput(job, runs, this::forward) : null;
            try {
                var source = bus.subscribe(subscription, payload -> {
                    try {
                        if (!runs.active(job)) {
                            return Mono.empty();
                        }
                        if (!binding.equals(VisualSamples.bind(type, job.getConfiguration(), properties, job.getNodeId()))) {
                            runs.reject(job, "binding-unavailable");
                            return Mono.empty();
                        }
                        var data = samples.read(binding, payload.bodyToJson(true));
                        if (data.isEmpty()) {
                            return Mono.empty();
                        }
                        if (ordered != null) {
                            ordered.offer(data);
                            return Mono.empty();
                        }
                        return forward(data).onErrorResume(error -> context.onError(error, null));
                    } catch (VisualFlowException unavailable) {
                        runs.reject(job, "binding-unavailable");
                        return Mono.empty();
                    } catch (RuntimeException error) {
                        return context.onError(error, null);
                    }
                });
                return ordered == null ? source : Disposables.composite(source, ordered);
            } catch (RuntimeException error) {
                if (ordered != null) {
                    ordered.dispose();
                }
                throw error;
            }
        }

        private Mono<Void> forward(Map<String, Object> data) {
            return authorization.then(Mono.defer(() -> {
                var job = context.getJob();
                if (!runs.active(job)) {
                    return Mono.empty();
                }
                runs.record(job, "input", data);
                return context.getOutput().write(context.newRuleData(data)).then();
            }));
        }
    }
}
