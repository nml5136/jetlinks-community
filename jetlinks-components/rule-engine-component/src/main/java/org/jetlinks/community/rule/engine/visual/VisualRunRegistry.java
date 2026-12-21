package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/** Single active scheduler. Never mix delayed messages or diagnostics across deployments. */
public final class VisualRunRegistry {
    @FunctionalInterface
    public interface BindingGuard {
        Mono<Void> verify(ScheduleJob job, VisualNode type);
    }

    private final BindingGuard guard;

    public VisualRunRegistry() {
        this((job, type) -> Mono.error(new IllegalStateException("未装配资源权限检查")));
    }

    VisualRunRegistry(BindingGuard guard) {
        this.guard = guard;
    }

    // Each live input owns a short cache. Mutating actions always verify the approval again at dispatch.
    Mono<Void> inputGuard(ScheduleJob job, VisualNode type) {
        return Mono.defer(() -> guard.verify(job, type))
            .doOnError(error -> reject(job, "binding-unavailable"))
            .cache(java.time.Duration.ofSeconds(5));
    }

    public static final String RUN = "visualRun";
    public static final String VERSION = "visualVersion";
    private static final Pattern INSTANCE = Pattern.compile("vf-[a-f0-9]{32}");
    private static final Pattern TOPIC = Pattern.compile("/rule-engine/vf-[a-f0-9]{32}(?:/|$)");
    private final Map<String, String> current = new ConcurrentHashMap<>();
    private final Map<String, Lifecycle> lifecycle = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Sinks.Many<Signal>>> listeners = new ConcurrentHashMap<>();
    private final Deque<Result> history = new ArrayDeque<>();

    private record Lifecycle(String run, Sinks.One<Void> start, Sinks.One<Void> stop, VisualScript.Session scripts) {
        void close() {
            stop.tryEmitEmpty();
            scripts.close();
        }
    }
    private record Signal(String outcome, Map<String, Object> data) {}

    private long sequence;
    private static final int PAGE_LIMIT = 50;

    public record Result(String instanceId, int version, String nodeId, long timestamp, String outcome,
                         long sequence, String runId,
                         Map<String, Object> summary) {
    }

    public static boolean isManagedId(String id) {
        return id != null && id.startsWith("vf-") && INSTANCE.matcher(id).matches();
    }

    public static boolean isManagedTopic(CharSequence topic) {
        return topic != null && TOPIC.matcher(topic).lookingAt();
    }

    public static boolean isVisual(ScheduleJob job) {
        return job != null && NodeRedRuleModelParserStrategy.FORMAT.equals(job.getModelType())
            && job.getRuleConfiguration(RUN).isPresent();
    }

    public static String channel(ScheduleJob job) {
        return isVisual(job)
            ? job.getInstanceId() + ":" + job.getRuleConfiguration(RUN).orElseThrow()
            : job.getInstanceId();
    }

    public String prepare(RuleModel model, int version) {
        String run = UUID.randomUUID().toString();
        model.addConfiguration(RUN, run);
        model.addConfiguration(VERSION, version);
        model.addConfiguration("name", model.getName());
        return run;
    }

    public void begin(String instance, String run) {
        current.put(instance, "pending:" + run);
        Lifecycle old = lifecycle.put(instance, new Lifecycle(run, Sinks.one(), Sinks.one(), new VisualScript.Session()));
        if (old != null) {
            old.close();
        }
    }

    public void activate(String instance, String run) {
        // A later stop or replacement can win between the database commit and its acknowledgement.
        if (current.replace(instance, "pending:" + run, run)) {
            var state = lifecycle.get(instance);
            if (state != null && state.run.equals(run)) {
                state.start.tryEmitEmpty();
            }
        }
    }

    public void deactivate(String instance) {
        current.remove(instance);
        var state = lifecycle.remove(instance);
        if (state != null) {
            state.close();
        }
    }

    /** Broker consumers must not subscribe, consume or acknowledge messages until the publication commits. */
    public <T> Flux<T> duringRun(ScheduleJob job, Flux<T> input) {
        return Flux.defer(() -> {
            var state = lifecycle.get(job.getInstanceId());
            if (state == null || !state.run.equals(job.getRuleConfiguration(RUN).orElse(null))) {
                return Flux.empty();
            }
            return state.start.asMono().thenMany(input).takeUntilOther(state.stop.asMono());
        });
    }

    public Flux<Map<String, Object>> watch(ScheduleJob job, VisualNode type) {
        if (type == VisualNode.INJECT) return watch(job, type, job.getNodeId());
        return Flux.fromIterable(VisualNode.references(job.getConfiguration(), "watch"))
                   .flatMap(origin -> watch(job, type, origin), 128, 1);
    }

    private Flux<Map<String, Object>> watch(ScheduleJob job, VisualNode type, String origin) {
        String key = channel(job) + ":" + origin;
        return Flux.defer(() -> {
            Sinks.Many<Signal> sink = Sinks.many().unicast().onBackpressureBuffer(new java.util.concurrent.ArrayBlockingQueue<>(64));
            listeners.compute(key, (ignored, targets) -> {
                if (targets == null) {
                    targets = new ConcurrentHashMap<>();
                }
                targets.put(job.getNodeId(), sink);
                return targets;
            });
            var events = sink.asFlux().doFinally(ignored -> listeners.computeIfPresent(key, (k, targets) -> {
                targets.remove(job.getNodeId(), sink);
                return targets.isEmpty() ? null : targets;
            })).filter(signal -> active(job));
            if (type == VisualNode.STATUS) {
                events = events.filter(signal -> !"inject".equals(signal.outcome)).distinctUntilChanged(Signal::outcome);
            } else {
                events = events.filter(signal -> switch (type) {
                    case INJECT -> "inject".equals(signal.outcome);
                    case CATCH -> "error".equals(level(signal.outcome));
                    case COMPLETE -> Set.of("input", "output", "result", "sent", "filtered", "notify-delivered")
                        .contains(signal.outcome) || signal.outcome.startsWith("ports ");
                    default -> false;
                });
            }
            return events.map(signal -> {
                Map<String, Object> data = new LinkedHashMap<>(signal.data);
                data.putIfAbsent("timestamp", System.currentTimeMillis());
                data.put("status", signal.outcome);
                data.put("origin", origin);
                if (type == VisualNode.CATCH) {
                    data.put("error", signal.outcome);
                }
                return data;
            });
        });
    }

    public synchronized boolean inject(String instance, String run, String node) {
        if (run == null || !run.equals(generation(instance))) {
            return false;
        }
        var target = listeners.getOrDefault(instance + ":" + run + ":" + node, Map.of()).get(node);
        return target != null && target.tryEmitNext(new Signal("inject", Map.of())).isSuccess();
    }

    public boolean accepting(String instance) {
        String run = current.get(instance);
        return run != null && !run.startsWith("pending:");
    }

    public String generation(String instance) {
        String run = current.get(instance);
        return run == null || run.startsWith("pending:") ? null : run;
    }

    public boolean active(ScheduleJob job) {
        return isVisual(job) && job.getRuleConfiguration(RUN).orElseThrow().equals(current.get(job.getInstanceId()));
    }

    Flux<VisualScript.Output> script(ScheduleJob job, Map<String, Object> data) {
        return Mono.fromCallable(() -> {
            var state = lifecycle.get(job.getInstanceId());
            if (state == null || !state.run.equals(job.getRuleConfiguration(RUN).orElse(null)) || !active(job)) {
                return List.<VisualScript.Output>of();
            }
            return state.scripts.apply(job.getInstanceId(), job.getNodeId(), job.getConfiguration(), data);
        }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()).flatMapIterable(list -> list);
    }

    public void reject(ScheduleJob job, String outcome) {
        if (active(job)) {
            record(job, outcome, Map.of());
            Object run = job.getRuleConfiguration(RUN).orElseThrow();
            if (current.remove(job.getInstanceId(), run)) {
                lifecycle.computeIfPresent(job.getInstanceId(), (id, state) -> {
                    if (!state.run.equals(run)) return state;
                    state.close();
                    return null;
                });
            }
        }
    }

    public synchronized void record(ScheduleJob job, String outcome, Map<String, Object> data) {
        if (!active(job)) {
            return;
        }
        Map<String, Object> summary = new LinkedHashMap<>();
        for (String key : List.of("value", "times", "timestamp", "quality", "unit")) {
            Object value = data.get(key);
            if (value instanceof Number || value instanceof Boolean
                || ("quality".equals(key) || "unit".equals(key)) && value instanceof String s && s.length() < 32) {
                summary.put(key, value);
            }
        }
        if (history.size() >= 2048) {
            history.removeLast();
        }
        history.addFirst(new Result(job.getInstanceId(), ((Number) job.getRuleConfiguration(VERSION).orElseThrow()).intValue(),
                                    job.getNodeId(), System.currentTimeMillis(), outcome, ++sequence,
                                    shortId((String) job.getRuleConfiguration(RUN).orElseThrow()), Map.copyOf(summary)));
        var targets = listeners.get(channel(job) + ":" + job.getNodeId());
        if (targets != null) {
            var signal = new Signal(outcome, VisualTransforms.publicData(data));
            targets.values().forEach(sink -> sink.tryEmitNext(signal));
        }
    }

    public static String shortId(String run) {
        return run.substring(0, Math.min(8, run.length()));
    }

    public record Page(List<Result> events, long next, boolean gap, int dropped) {}

    // The browser holds a cursor, never an unbounded publisher or a copy of raw RuleData.
    public synchronized Page page(String instance, int version, String node, String stream, String runId, long after) {
        long cursor = after < 0 ? sequence : after;
        boolean gap = cursor > sequence || !history.isEmpty() && cursor < history.getLast().sequence() - 1;
        if (cursor > sequence) {
            cursor = 0;
        }
        List<Result> items = new ArrayList<>();
        int dropped = 0;
        for (var item : history) {
            if (item.sequence() <= cursor) {
                break;
            }
            if (!instance.equals(item.instanceId()) || !node.equals(item.nodeId()) || item.version() != version
                || !runId.equals(item.runId())) {
                continue;
            }
            String level = level(item.outcome());
            if (!"event/result".equals(stream) && !("logger/" + level).equals(stream)
                && !("event/error".equals(stream) && "error".equals(level))) {
                continue;
            }
            if (items.size() >= PAGE_LIMIT) {
                dropped++;
            } else {
                items.add(item);
            }
        }
        return new Page(items, sequence, gap || dropped > 0, dropped);
    }

    private static String level(String outcome) {
        if (outcome.equals("dropped") || outcome.equals("missing-field") || outcome.endsWith("-duplicate")) {
            return "warn";
        }
        if (outcome.equals("failed") || outcome.endsWith("-unavailable") || outcome.startsWith("unavailable-")
            || outcome.endsWith("-unconfirmed") || outcome.endsWith("-unknown") || outcome.endsWith("-notSubmitted")
            || outcome.endsWith("-failed") || outcome.equals("input-overflow")) {
            return "error";
        }
        return "info";
    }

    public synchronized List<Result> results(String instance, int version, int offset, int size) {
        return history.stream()
                      .filter(result -> result.instanceId.equals(instance) && result.version == version)
                      .skip(offset).limit(size).toList();
    }
}
