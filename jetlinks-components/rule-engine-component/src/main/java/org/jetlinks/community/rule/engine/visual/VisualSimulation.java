package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.api.model.RuleNodeModel;

import reactor.core.publisher.Mono;

import java.util.*;

/** Deterministic sample replay. No worker, bus, external executor, persistence or wall-clock waits. */
public final class VisualSimulation {
    public record Sample(String nodeId, long timestamp, Object value, String quality, String messageId, Long receivedAt) {
        public Sample(String nodeId, long timestamp, Number value, String quality) {
            this(nodeId, timestamp, value, quality, null, null);
        }
    }

    public record Step(String nodeId, long time, String type, List<String> targets, Map<String, Object> data) {
    }

    private record Input(long order, RuleNodeModel task, long time, Map<String, Object> data) {
    }

    private final Queue<Input> queue = new PriorityQueue<>(Comparator.comparingLong(Input::time).thenComparingLong(Input::order));
    private final Map<String, ThresholdWindow> windows = new HashMap<>();
    private final Map<String, VisualDelay> timing = new HashMap<>();
    private final Random random = new Random(0);
    private final Map<String, VisualTrigger> triggers = new HashMap<>();
    private final Map<String, Input> pending = new HashMap<>();
    private final Map<String, String> statuses = new HashMap<>();
    private long sequence;

    public static List<Step> run(RuleModel model, List<Sample> samples) {
        return run(model, samples, null);
    }

    public static List<Step> run(RuleModel model, List<Sample> samples, VisualRuleProperties settings) {
        // Synchronous entry point for offline callers. Reactive HTTP requests use simulate directly.
        return simulate(model, samples, settings).block(java.time.Duration.ofSeconds(30));
    }

    public static Mono<List<Step>> simulate(RuleModel model, List<Sample> samples, VisualRuleProperties settings) {
        if (samples == null || samples.isEmpty() || samples.size() > 100) {
            return Mono.error(new VisualFlowException(null, "samples", "需要 1 到 100 条输入样本"));
        }
        return Mono.using(VisualScript.Session::new, scripts ->
            new VisualSimulation().replay(model, samples, settings, scripts), VisualScript.Session::close)
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .timeout(java.time.Duration.ofSeconds(30),
                Mono.error(() -> new VisualFlowException(null, "samples", "模拟超过 30 秒，请减少样本数量")));
    }

    private final Map<String, org.jetlinks.reactor.ql.ReactorQL> queries = new HashMap<>();

    private Mono<List<Step>> replay(RuleModel model, List<Sample> samples, VisualRuleProperties settings, VisualScript.Session scripts) {
        for (Sample sample : samples) {
            if (sample == null || sample.timestamp <= 0 || sample.timestamp > 253402300799999L
                || sample.receivedAt != null && (sample.receivedAt < sample.timestamp || sample.receivedAt > 253402300799999L)) {
                throw new VisualFlowException(null, "timestamp", "样本时间应为毫秒时间戳");
            }
            RuleNodeModel task = model.getNode(sample.nodeId)
                                      .orElseThrow(() -> new VisualFlowException(sample.nodeId, "nodeId", "样本来源不存在"));
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("timestamp", sample.timestamp);
            if (sample.messageId != null && !sample.messageId.isBlank()) {
                if (sample.messageId.length() > 128) {
                    throw new VisualFlowException(task.getId(), "messageId", "消息 ID 不能超过 128 个字符");
                }
                data.put("messageId", sample.messageId);
            }
            var config = task.getConfiguration();
            var kind = VisualNode.ofExecutor(task.getExecutor());
            switch (kind) {
                case INJECT -> data.putAll(VisualTransforms.apply(kind, task.getId(), config, data));
                case HTTP_IN, MQTT_IN, KAFKA_IN, RABBIT_IN, TCP_IN, UDP_IN, WS_IN -> {
                    try {
                        if (sample.value == null) throw new IllegalArgumentException();
                        var bytes = VisualPayload.text(sample.value).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                        data.putAll(VisualPayload.receive(config, bytes));
                        // A typed sample in a legacy flow has already been decoded by the caller.
                        if (!config.containsKey("datatype") && !config.containsKey("wholemsg") && VisualSamples.scalar(sample.value)) {
                            data.put("value", sample.value);
                            data.put("payload", sample.value);
                        }
                        data.put("timestamp", sample.timestamp);
                        data.put("quality", VisualSamples.quality(sample.quality));
                    } catch (IllegalArgumentException error) {
                        throw new VisualFlowException(task.getId(), "value", "样本长度或内容不符合接收格式");
                    }
                }
                case POINT, GATEWAY -> {
                    if (kind.needsInput(config) || !VisualSamples.scalar(sample.value)) {
                        throw new VisualFlowException(task.getId(), "value", "请为订阅来源提供标量样本");
                    }
                    data.put("value", sample.value);
                    data.put("quality", VisualSamples.quality(sample.quality));
                    if (config.containsKey("topic")) {
                        data.put("topic", config.get("topic"));
                    }
                }
                case TIMER -> {
                    if (sample.value != null && !(sample.value instanceof Number)) {
                        throw new VisualFlowException(task.getId(), "value", "计数必须为数值");
                    }
                    data.put("times", sample.value == null ? sequence : ((Number) sample.value).longValue());
                    data.put("_now", sample.timestamp);
                }
                case PROPERTY, EVENT -> {
                    if (!VisualSamples.scalar(sample.value)) {
                        throw new VisualFlowException(task.getId(), "value", "请输入数值、布尔值或短文本");
                    }
                    String alias = (String) config.get("source");
                    data.put("source", alias);
                    data.put("value", sample.value);
                    if (kind == VisualNode.PROPERTY) {
                        data.put("quality", VisualSamples.quality(sample.quality));
                        if (settings != null) {
                            var source = settings.require(alias, task.getId());
                            data.put("property", source.property());
                            data.put("deviceId", source.deviceId());
                            data.put("productId", source.productId());
                            if (source.unit() != null) {
                                data.put("unit", source.unit());
                            }
                        }
                    } else if (settings != null) {
                        data.put("event", settings.event(alias, task.getId()).eventId());
                    }
                }
                case STATE, ALARM_STATE -> {
                    data.put("source", config.get(kind == VisualNode.STATE ? "source" : "alarm"));
                    String state = (String) config.get("state");
                    data.put("state", state);
                    data.put("value", "online".equals(state) || "record".equals(state));
                }
                default -> throw new VisualFlowException(task.getId(), "nodeId", "仅接受已配置的来源节点样本");
            }
            queue.add(new Input(++sequence, task, sample.receivedAt == null ? sample.timestamp : sample.receivedAt, data));
        }
        List<Step> steps = new ArrayList<>();
        return Mono.defer(() -> step(model, settings, scripts, steps))
            .repeat(() -> !queue.isEmpty()).then(Mono.just(steps));
    }

    private Mono<Void> step(RuleModel model, VisualRuleProperties settings, VisualScript.Session scripts, List<Step> steps) {
        if (steps.size() >= 1000) {
            throw new VisualFlowException(null, "samples", "模拟超过 1000 步，请减少样本数量");
        }
        Input item = queue.remove();
        RuleNodeModel task = item.task;
        Map<String, Object> config = task.getConfiguration();
        var type = VisualNode.ofExecutor(task.getExecutor());
        Map<String, Object> output = new LinkedHashMap<>(item.data);
        boolean failed = false;
        Input delivery = item;
        switch (type) {
            case QUERY -> {
                var query = queries.computeIfAbsent(task.getId(), key -> VisualQuery.create(key, (String) config.get("sql")));
                return VisualQuery.project(query, item.data).singleOrEmpty()
                    .doOnSuccess(row -> emit(model, steps, item, type, row == null ? item.data : row,
                        row == null ? List.of() : targets(task, row), false))
                    .onErrorMap(e -> new VisualFlowException(task.getId(), "sql", "消息查询执行失败")).then();
            }
            case DELAY -> {
                long wait;
                try {
                    wait = timing.computeIfAbsent(task.getId(), ignored -> new VisualDelay())
                        .waitMillis(config, item.data, item.time, random);
                } catch (IllegalArgumentException error) {
                    throw new VisualFlowException(task.getId(), "pauseType", "消息缺少有效的延迟时长或分组字段");
                }
                if (wait < 0) {
                    if (!Boolean.TRUE.equals(config.get("errorOnDrop"))) {
                        steps.add(new Step(task.getId(), item.time, type.type, List.of(), Map.of("status", "dropped")));
                        return Mono.empty();
                    }
                    failed = true;
                    output.put("error", "rate-failed");
                } else {
                    delivery = new Input(item.order, task, item.time + wait, item.data);
                }
            }
            case FUNCTION, TEMPLATE, RANGE, CHANGE -> {
                try {
                    if (type == VisualNode.FUNCTION && "script".equals(config.get("mode"))) {
                        for (var result : scripts.apply(model.getId(), task.getId(), config, item.data)) {
                            var targets = config.containsKey("ports") ? VisualScript.targets(config, result.port())
                                : targets(task, result.data());
                            emit(model, steps, item, type, result.data(), targets, false);
                        }
                        return Mono.empty();
                    }
                    output = VisualTransforms.apply(type, task.getId(), config, item.data);
                } catch (VisualFlowException error) {
                    if (model.getNodes().stream().noneMatch(n -> VisualNode.CATCH.executor().equals(n.getExecutor())
                        && VisualNode.references(n.getConfiguration(), "watch").contains(task.getId()))) {
                        throw error;
                    }
                    failed = true;
                    output.put("error", "failed");
                }
            }
            case DEBUG -> {
                if (Boolean.FALSE.equals(config.get("active"))) return Mono.empty();
                String field = (String) config.get("field");
                if (!"*".equals(field)) {
                    Object selected = VisualTransforms.resolve(VisualTransforms.values(item.data), field);
                    if (selected != null) output.put("value", selected);
                }
            }
            case TRIGGER -> {
                String key = task.getId() + ":" + VisualTrigger.key(config, item.data);
                var state = triggers.computeIfAbsent(key, unused -> new VisualTrigger(config));
                boolean timeout = pending.remove(key, item);
                if (!timeout) {
                    var action = state.accept(item.data);
                    if (action == VisualTrigger.Action.IGNORE) return Mono.empty();
                    Input old = pending.remove(key);
                    if (old != null) queue.remove(old);
                    if (action == VisualTrigger.Action.RESET) return Mono.empty();
                    // Preview one repeat for a loop. An infinite replay cannot be useful.
                    if (!state.mode("block")) {
                        var next = new Input(++sequence, task, item.time + state.delay(), item.data);
                        pending.put(key, next);
                        queue.add(next);
                    }
                    if (action == VisualTrigger.Action.EXTEND) return Mono.empty();
                }
                output = state.emit(timeout, item.time);
                if (output.isEmpty()) return Mono.empty();
            }
            case SEND -> {
                output.put("preview", type.type);
                if ("forget".equals(config.get("waitType"))) {
                    emit(model, steps, item, type, output, List.of(), false);
                    return Mono.empty();
                }
            }
            case HTTP_REQUEST, HTTP_RESPONSE, MQTT_OUT, KAFKA_OUT, RABBIT_OUT, DATABASE, PLUGIN,
                 TCP_OUT, TCP_REQUEST, UDP_OUT, WS_OUT ->
                output.put("preview", type.type);
            case POINT -> {
                if (type.needsInput(config)) output.put("preview", type.type);
            }
            case ALARM -> {
                output.put("preview", config.get("mode"));
                output.put("alarm", config.get("alarm"));
                output.put("firstAlarm", "trigger".equals(config.get("mode")));
            }
            case NOTIFY -> {
                output.put("preview", "notify");
                output.put("channel", config.get("channel"));
            }
            case MAPPING -> output = VisualFields.copy(config, item.data);
            case INFO -> {
                if (settings == null) {
                    throw new VisualFlowException(task.getId(), "source", "模拟设备信息需要站端来源映射");
                }
                String alias = (String) config.get("source");
                if (VisualNode.EVENT.type.equals(config.get("origin"))) {
                    alias = settings.event(alias, task.getId()).source();
                }
                var source = settings.require(alias, task.getId());
                output.put("deviceName", source.name() == null ? alias : source.name());
                if (Boolean.TRUE.equals(config.get("selected"))) output.put("deviceId", source.deviceId());
                output.put("productId", source.productId());
            }
            default -> { }
        }
        List<String> targets = new ArrayList<>();
        if (!output.isEmpty() && !failed) targets.addAll(targets(task, output));
        emit(model, steps, delivery, type, output, targets, failed);
        return Mono.empty();
    }

    private void emit(RuleModel model, List<Step> steps, Input item, VisualNode type, Map<String, Object> output,
                      List<String> routes, boolean failed) {
        var task = item.task;
        var targets = new ArrayList<>(routes);
        long time = item.time;
        for (String target : targets) {
            queue.add(new Input(++sequence, model.getNode(target).orElseThrow(), time, output));
        }
        String status = failed ? "failed" : type.outputs == 0 ? "sent" : type.input ? "output" : "input";
        for (var listener : model.getNodes()) {
            if (!VisualNode.references(listener.getConfiguration(), "watch").contains(task.getId())) continue;
            var kind = VisualNode.ofExecutor(listener.getExecutor());
            if (kind == VisualNode.STATUS ? status.equals(statuses.put(listener.getId() + ":" + task.getId(), status))
                : kind != (failed ? VisualNode.CATCH : VisualNode.COMPLETE)) continue;
            var signal = VisualTransforms.publicData(output);
            signal.put("origin", task.getId());
            signal.put("status", status);
            targets.add(listener.getId());
            queue.add(new Input(++sequence, listener, time, signal));
        }
        steps.add(new Step(task.getId(), time, type.type, targets, output));
    }

    @SuppressWarnings("unchecked")
    private List<String> targets(RuleNodeModel task, Map<String, Object> data) {
        Map<String, Object> config = task.getConfiguration();
        VisualNode type = VisualNode.ofExecutor(task.getExecutor());
        if (type == VisualNode.SWITCH || type == VisualNode.WINDOW) {
            List<Integer> matched = type == VisualNode.SWITCH
                ? VisualConditions.ports(config, data)
                : windows.computeIfAbsent(task.getId(), key -> new ThresholdWindow()).accept(config, data);
            List<List<String>> ports = (List<List<String>>) config.get("ports");
            return matched.stream().flatMap(index -> ports.get(index).stream()).toList();
        }
        return task.getOutputs().stream().map(edge -> edge.getTarget().getId()).toList();
    }
}
