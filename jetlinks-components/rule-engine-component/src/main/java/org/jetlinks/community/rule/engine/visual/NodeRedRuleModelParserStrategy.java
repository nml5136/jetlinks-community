package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.jetlinks.community.TimerSpec;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.api.model.RuleNodeModel;
import org.jetlinks.rule.engine.model.RuleModelParserStrategy;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Pattern;

/**
 * Single-sheet Node-RED interchange. A saved draft may be incomplete, but never carries
 * an executor name, a Java class, a subscriber address or a deployment instruction.
 */
public final class NodeRedRuleModelParserStrategy implements RuleModelParserStrategy {
    public static final String FORMAT = "node-red";
    public static final int MAX_BYTES = 192 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,63}");
    private static final Pattern TAG = Pattern.compile("<\\s*[!/?a-zA-Z]");
    private static final Set<String> RESERVED_IDS = Set.of("__proto__", "prototype", "constructor",
                                                          "hasOwnProperty", "valueOf", "toString");
    private static final Set<String> TAB = Set.of("id", "type", "label", "disabled", "info", "env");
    private static final Set<String> COMMON = Set.of("id", "type", "z", "name", "x", "y", "d", "wires", "info", "scheduleRule");
    private static final Set<String> RULE = Set.of("t", "v", "vt", "v2", "v2t", "case");
    private static final Set<String> CHANGE_RULE = Set.of("t", "p", "pt", "to", "tot", "from", "fromt", "toType", "reg");

    @Override
    public String getFormat() {
        return FORMAT;
    }

    public ArrayNode read(String json) {
        if (json == null || json.length() > MAX_BYTES) {
            throw error(null, "flows", "流程为空或超过大小限制");
        }
        try {
            JsonNode root = JSON.readTree(json);
            if (root != null && root.isObject()) {
                root = root.path("flows");
            }
            if (root instanceof ArrayNode flows) {
                return flows;
            }
        } catch (JsonProcessingException ignored) {
            // Do not return source snippets in HTTP errors.
        }
        throw error(null, "flows", "流程必须是 JSON 数组");
    }

    @Override
    public RuleModel parse(String json) {
        return compile(null, read(json));
    }

    public String draft(String id, ArrayNode flows) {
        Sheet sheet = index(id, flows);
        // Tab state is presentation only. Never write a deployment instruction into a revision.
        if (sheet.nodes.get(sheet.id).path("disabled").asBoolean()) {
            ArrayNode copy = flows.deepCopy();
            for (JsonNode node : copy) {
                if (sheet.id.equals(node.path("id").textValue())) {
                    ((ObjectNode) node).put("disabled", false);
                }
            }
            return copy.toString();
        }
        return flows.toString();
    }

    /** A foreign document is always copied. Never replace an existing instance by its external id. */
    public ArrayNode copyTo(String id, ArrayNode original) {
        ArrayNode flows = original.deepCopy();
        String previous = index(null, flows).id;
        for (JsonNode item : flows) {
            ObjectNode node = (ObjectNode) item;
            if (previous.equals(node.path("id").asText())) {
                node.put("id", id);
                node.put("disabled", false);
            } else if (node.has("z") && previous.equals(node.get("z").asText())) {
                node.put("z", id);
            }
        }
        compile(id, flows);
        return flows;
    }

    /** Import and export use a fresh node namespace, including configuration references. */
    public ArrayNode remap(ArrayNode original, String id, boolean exporting) {
        Sheet sheet = index(null, original);
        Map<String, String> ids = new LinkedHashMap<>();
        int sequence = 0;
        for (String key : sheet.nodes.keySet()) {
            ids.put(key, sheet.id.equals(key) ? id : exporting ? "node-" + ++sequence
                : "n-" + UUID.randomUUID().toString().replace("-", ""));
        }
        ArrayNode result = original.deepCopy();
        for (JsonNode raw : result) {
            ObjectNode node = (ObjectNode) raw;
            for (String field : List.of("id", "z", "scheduleRule", "watch", "link", "client", "server")) {
                if (node.hasNonNull(field) && !node.get(field).asText().isBlank()) {
                    String next = ids.get(node.get(field).asText());
                    if (next == null) {
                        throw error(node.path("id").asText(), field, "引用的节点不存在");
                    }
                    node.put(field, next);
                }
            }
            if ("tab".equals(node.get("type").asText())) {
                node.put("disabled", false);
            }
            for (String field : List.of("links", "scope")) {
                if (!(node.get(field) instanceof ArrayNode links)) continue;
                for (int i = 0; i < links.size(); i++) {
                    String target = ids.get(links.get(i).asText());
                    if (target == null) {
                        throw error(node.path("id").asText(), field, "引用节点不存在");
                    }
                    links.set(i, JSON.getNodeFactory().textNode(target));
                }
            }
            for (JsonNode port : node.path("wires")) {
                for (int i = 0; i < port.size(); i++) {
                    String next = ids.get(port.get(i).asText());
                    if (next == null) {
                        throw error(node.get("id").asText(), "wires", "连接目标不存在");
                    }
                    ((ArrayNode) port).set(i, JSON.getNodeFactory().textNode(next));
                }
            }
        }
        compile(id, result);
        return result;
    }

    private record Sheet(String id, Map<String, JsonNode> nodes) {
    }

    private Sheet index(String expected, ArrayNode flows) {
        if (flows == null || flows.isEmpty() || flows.size() > 129
            || flows.toString().getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
            throw error(null, "flows", "需要一个页签，最多 128 个节点、192 KiB");
        }
        Map<String, JsonNode> nodes = new LinkedHashMap<>();
        String tab = null;
        for (JsonNode node : flows) {
            String id = node.path("id").textValue();
            if (id == null || !ID.matcher(id).matches() || RESERVED_IDS.contains(id) || nodes.putIfAbsent(id, node) != null) {
                throw error(null, "id", "节点 ID 无效或重复");
            }
            String type = node.path("type").asText();
            if ("tab".equals(type)) {
                if (tab != null || expected != null && !id.equals(expected)) {
                    throw error(id, "id", "流程只能包含一个与实例 ID 相同的页签");
                }
                tab = id;
                if (node.has("disabled") && !node.get("disabled").isBoolean()) {
                    throw error(id, "disabled", "页签标记必须为布尔值");
                }
                if (node.has("env") && (!node.get("env").isArray() || !node.get("env").isEmpty())) {
                    throw error(id, "env", "不支持环境变量");
                }
                checkFields(node, id, TAB, Set.of());
            } else {
                VisualNode kind = VisualNode.of(type);
                if (kind == null) {
                    throw error(id, "type", "站端不支持此节点类型");
                }
                checkFields(node, id, COMMON, kind.fields);
                if (node.has("d") && !node.get("d").isBoolean()) {
                    throw error(id, "d", "禁用标记必须为布尔值");
                }
                if (node.has("wires")) {
                    checkWires(id, node.get("wires"));
                }
            }
        }
        if (tab == null) {
            throw error(null, "type", "缺少页签");
        }
        for (var entry : nodes.entrySet()) {
            JsonNode item = entry.getValue();
            if (tab.equals(entry.getKey())) {
                continue;
            }
            if (VisualNode.of(item.path("type").asText()).configuration() && item.path("z").asText("").isBlank()) {
                continue;
            }
            if (!tab.equals(item.path("z").textValue())) {
                throw error(entry.getKey(), "z", "节点不属于当前页签");
            }
        }
        return new Sheet(tab, nodes);
    }

    private static void checkFields(JsonNode node, String id, Set<String> common, Set<String> extra) {
        node.fields().forEachRemaining(entry -> {
            String key = entry.getKey();
            JsonNode value = entry.getValue();
            if (!common.contains(key) && !extra.contains(key)) {
                throw error(id, "configuration", "节点包含未支持的配置项");
            }
            if ("ignoreUpdateColumns".equals(key) && value.isArray()) {
                if (value.size() > 64) throw error(id, key, "最多选择 64 列");
                for (var column : value) {
                    if (!VisualSql.identifier(column.asText(""))) throw error(id, key, "列名格式不正确");
                }
            } else if ("links".equals(key) || "pointIds".equals(key) || "deviceIds".equals(key) || "scope".equals(key) && !value.isNull()
                && !"http request".equals(node.path("type").asText())) {
                if (!value.isArray() || value.size() > 32) {
                    throw error(id, key, "链接数量过多");
                }
                for (JsonNode linked : value) {
                    if (!linked.isTextual() || !VisualRuleProperties.segment(linked.asText())) {
                        throw error(id, key, "链接标识无效");
                    }
                }
            } else if ("rules".equals(key)) {
                if (!value.isArray() || value.size() > 8) {
                    throw error(id, key, "最多允许 8 个分支");
                }
                for (JsonNode condition : value) {
                    if (!condition.isObject()) {
                        throw error(id, key, "分支格式不正确");
                    }
                    checkFields(condition, id, "change".equals(node.path("type").asText()) ? CHANGE_RULE : RULE, Set.of());
                }
            } else if (!"wires".equals(key) && !"env".equals(key)) {
                int limit = switch (key) {
                    case "func" -> 16384;
                    case "sql" -> 8192;
                    case "info", "template", "options", "ignoreUpdateColumns", "payload", "headers", "params",
                         "variables", "body", "documentation" -> 2048;
                    case "source", "alarm", "resource", "channel" -> 480;
                    default -> 256;
                };
                if (value.isContainerNode() || value.asText("").length() > limit) {
                    throw error(id, key, "参数格式或长度不正确");
                }
                if ("func".equals(key) ? value.asText("").matches("(?is).*<\\s*/?\\s*script\\b.*")
                    : "sql".equals(key) ? TAG.matcher(value.asText("")).find() : value.asText("").contains("<")) {
                    throw error(id, key, "请使用纯文本配置");
                }
            }
        });
    }

    private static void checkWires(String id, JsonNode wires) {
        if (!wires.isArray() || wires.size() > 8) {
            throw error(id, "wires", "输出必须按端口分组");
        }
        for (int index = 0; index < wires.size(); index++) {
            JsonNode port = wires.get(index);
            String field = "wires[" + index + "]";
            if (!port.isArray() || port.size() > 32) {
                throw error(id, field, "每个端口最多连接 32 个节点");
            }
            for (JsonNode target : port) {
                if (!target.isTextual() || !ID.matcher(target.textValue()).matches() || RESERVED_IDS.contains(target.textValue())) {
                    throw error(id, field, "连接目标 ID 无效");
                }
            }
        }
    }

    public RuleModel compile(String expected, ArrayNode flows) {
        Sheet sheet = index(expected, flows);
        RuleModel model = new RuleModel();
        model.setType(FORMAT);
        model.setId(sheet.id);
        model.setName(sheet.nodes.get(sheet.id).path("label").asText(sheet.id));
        Map<String, RuleNodeModel> tasks = new LinkedHashMap<>();
        for (var entry : sheet.nodes.entrySet()) {
            JsonNode node = entry.getValue();
            String id = entry.getKey();
            if (sheet.id.equals(id) || node.path("d").asBoolean()) {
                continue;
            }
            VisualNode kind = VisualNode.of(node.path("type").asText());
            if (!kind.isTask()) {
                if (kind == VisualNode.WS_CLIENT || kind == VisualNode.WS_SERVER) {
                    VisualNodeSpec.compile(id, kind, node);
                }
                if (kind == VisualNode.SCHEDULE) {
                    String policy = node.path("scheduleType").asText("all");
                    String placement = node.path("configuration").asText("");
                    if ("fixed".equals(policy) ? !"local".equals(placement)
                        : !Set.of("all", "min_load").contains(policy) || !placement.isBlank()) {
                        throw error(id, "scheduleType", "单站仅支持本机调度，请确认节点位置");
                    }
                }
                if (!node.path("wires").isEmpty()) {
                    throw error(id, "wires", "注释和调度节点不能连接任务");
                }
                continue;
            }
            String schedule = node.path("scheduleRule").asText("");
            if (!schedule.isBlank()) {
                JsonNode target = sheet.nodes.get(schedule);
                if (target == null || target.path("d").asBoolean() || !"schedule-rule".equals(target.path("type").asText())) {
                    throw error(id, "scheduleRule", "无效的调度配置");
                }
            }
            RuleNodeModel task = new RuleNodeModel();
            task.setExecutor(kind.executor());
            task.setId(id);
            task.setRuleId(sheet.id);
            task.setName(node.path("name").asText("").isBlank() ? kind.label : node.get("name").asText());
            task.setConfiguration(new HashMap<>(convert(id, kind, node)));
            if (kind == VisualNode.WS_IN || kind == VisualNode.WS_OUT) {
                String mode = (String) task.getConfiguration().get("mode");
                String endpoint = (String) task.getConfiguration().get(mode);
                var binding = sheet.nodes.get(endpoint);
                var targetType = "client".equals(mode) ? VisualNode.WS_CLIENT : VisualNode.WS_SERVER;
                if (binding == null || binding.path("d").asBoolean() || !targetType.type.equals(binding.path("type").asText())) {
                    throw error(id, mode, "请选择有效的 WebSocket 连接配置");
                }
                task.getConfiguration().putAll(VisualNodeSpec.compile(endpoint, targetType, binding));
            }
            tasks.put(id, task);
            model.getNodes().add(task);
        }
        if (tasks.isEmpty()) {
            throw error(sheet.id, "flows", "至少需要一个已启用的来源节点");
        }
        link(sheet, tasks, model);
        validatePaths(tasks);
        VisualActionGraph.validate(tasks);
        VisualNetworkGraph.validate(tasks);
        return model;
    }

    private static void link(Sheet sheet, Map<String, RuleNodeModel> tasks, RuleModel model) {
        int edges = 0;
        for (RuleNodeModel task : tasks.values()) {
            String id = task.getId();
            JsonNode raw = sheet.nodes.get(id);
            JsonNode wires = raw.path("wires");
            VisualNode kind = VisualNode.ofExecutor(task.getExecutor());
            int outputs = switch (kind) {
                case SWITCH -> raw.path("rules").size();
                case FUNCTION -> (int) task.getConfiguration().getOrDefault("outputs", 1);
                default -> kind.outputs;
            };
            if (wires.size() > outputs || (outputs > 1 || kind == VisualNode.SWITCH) && wires.size() != outputs) {
                throw error(id, "wires[" + Math.min(wires.size(), outputs) + "]", "输出端口数量不匹配");
            }
            List<List<String>> ports = new ArrayList<>();
            Set<String> connected = new HashSet<>();
            for (JsonNode port : wires) {
                List<String> targets = new ArrayList<>();
                String field = "wires[" + ports.size() + "]";
                ports.add(targets);
                for (JsonNode targetId : port) {
                    String to = targetId.asText();
                    RuleNodeModel target = tasks.get(to);
                    if (target == null || !VisualNode.ofExecutor(target.getExecutor()).needsInput(target.getConfiguration())) {
                        throw error(id, field, "目标不存在、已禁用或不接收输入");
                    }
                    boolean first = connected.add(to);
                    if ((!first && (kind != VisualNode.FUNCTION || targets.contains(to))) || ++edges > 256) {
                        throw error(id, field, "存在重复连线或超过 256 条连线");
                    }
                    targets.add(to);
                    // A function may send two different values to the same downstream node. Its
                    // subscription is unique, while config.ports retains both directed routes.
                    if (first) model.link(task, target);
                }
            }
            if (outputs > 1 || kind == VisualNode.SWITCH) {
                task.addConfiguration("ports", ports);
            }
            if (kind == VisualNode.LINK_OUT) {
                for (String ref : VisualNode.references(task.getConfiguration(), "link")) {
                    var link = tasks.get(ref);
                    if (link == null || !VisualNode.LINK_IN.executor().equals(link.getExecutor()) || ++edges > 256) {
                        throw error(id, "link", "请选择可用的链接入口，并检查总连线数");
                    }
                    model.link(task, link);
                }
            }
        }
    }

    // Kahn traversal also caps fan-out amplification, including diamonds that merge downstream.
    private static void validatePaths(Map<String, RuleNodeModel> tasks) {
        Map<String, Integer> incoming = new HashMap<>();
        Map<String, Integer> paths = new HashMap<>();
        Set<String> nonPropertyPaths = new HashSet<>();
        Map<String, List<RuleNodeModel>> listeners = new HashMap<>();
        Deque<RuleNodeModel> ready = new ArrayDeque<>();
        // Resolve ordinary catch scopes before "uncaught", irrespective of the exported node order.
        var ordered = tasks.values().stream()
            .sorted(Comparator.comparing(n -> Boolean.TRUE.equals(n.getConfiguration().get("uncaught")))).toList();
        for (RuleNodeModel node : ordered) {
            int count = node.getInputs().size();
            var type = VisualNode.ofExecutor(node.getExecutor());
            if (type.listener()) {
                var config = node.getConfiguration();
                var scope = VisualNode.references(config, "watch");
                if (Boolean.TRUE.equals(config.get("watchAll"))) {
                    // Exclude the listener's own outputs, including indirect ones.
                    var excluded = new HashSet<String>();
                    var next = new ArrayDeque<RuleNodeModel>();
                    next.add(node);
                    while (!next.isEmpty()) {
                        var current = next.remove();
                        if (excluded.add(current.getId())) current.getOutputs().forEach(edge -> next.add(edge.getTarget()));
                    }
                    scope = tasks.values().stream().filter(n -> !excluded.contains(n.getId())
                        && !VisualNode.ofExecutor(n.getExecutor()).listener()).map(RuleNodeModel::getId).toList();
                }
                if (Boolean.TRUE.equals(config.get("uncaught"))) {
                    Set<String> caught = new HashSet<>();
                    tasks.values().stream().filter(task -> VisualNode.CATCH.executor().equals(task.getExecutor())
                        && !Boolean.TRUE.equals(task.getConfiguration().get("uncaught")))
                        .forEach(task -> caught.addAll(VisualNode.references(task.getConfiguration(), "watch")));
                    scope = scope.stream().filter(origin -> !caught.contains(origin)).toList();
                }
                if (scope.isEmpty()) throw error(node.getId(), "watch", "没有可用的监听对象");
                if (config.containsKey("watchAll") || config.containsKey("uncaught")) {
                    config.put("scope", scope);
                }
                for (String watch : scope) {
                    if (!tasks.containsKey(watch) || watch.equals(node.getId())) {
                        throw error(node.getId(), "watch", "请指定当前流程中其他已启用的节点");
                    }
                    listeners.computeIfAbsent(watch, key -> new ArrayList<>()).add(node);
                    count++;
                }
                nonPropertyPaths.add(node.getId());
            }
            incoming.put(node.getId(), count);
            if (count == 0) {
                if (type.needsInput(node.getConfiguration()) || type == VisualNode.LINK_IN) {
                    throw error(node.getId(), "wires", "缺少上游输入");
                }
                paths.put(node.getId(), 1);
                if (!VisualNode.PROPERTY.type.equals(node.getExecutor())) {
                    nonPropertyPaths.add(node.getId());
                }
                ready.add(node);
            }
        }
        int cost = 0;
        while (!ready.isEmpty()) {
            RuleNodeModel node = ready.removeFirst();
            if (nonPropertyPaths.contains(node.getId()) && VisualNode.WINDOW.type.equals(node.getExecutor())) {
                throw error(node.getId(), "wires", "持续阈值节点仅支持设备属性数据");
            }
            int count = paths.get(node.getId());
            if ((cost += count) > 512) {
                throw error(node.getId(), "wires", "单次触发路径过多");
            }
            incoming.remove(node.getId());
            List<RuleNodeModel> downstream = new ArrayList<>(listeners.getOrDefault(node.getId(), List.of()));
            node.getOutputs().forEach(edge -> downstream.add(edge.getTarget()));
            for (var next : downstream) {
                String target = next.getId();
                if (nonPropertyPaths.contains(node.getId())) {
                    nonPropertyPaths.add(target);
                }
                int branches = 1;
                if (VisualNode.FUNCTION.executor().equals(node.getExecutor()) && node.getConfiguration().get("ports") instanceof List<?> ports) {
                    branches = (int) ports.stream().filter(port -> ((List<?>) port).contains(target)).count();
                }
                paths.merge(target, count * Math.max(1, branches), Integer::sum);
                if (incoming.merge(target, -1, Integer::sum) == 0) {
                    ready.add(next);
                }
            }
        }
        if (!incoming.isEmpty()) {
            throw error(incoming.keySet().iterator().next(), "wires", "流程中存在环路");
        }
    }

    private static Map<String, Object> convert(String id, VisualNode type, JsonNode node) {
        return switch (type) {
            case TIMER -> {
                if (!"cron".equals(node.path("trigger").asText("cron"))) {
                    throw error(id, "trigger", "仅支持 Cron 定时");
                }
                String cron = node.path("cron").asText("").trim();
                cron(id, cron);
                yield Map.of("trigger", "cron", "cron", cron);
            }
            case DELAY -> VisualDelay.compile(id, node);
            case QUERY -> Map.of("sql", VisualConditions.sql(id, node.path("sql").asText("").trim()));
            case SWITCH -> VisualConditions.branches(id, node);
            case PROPERTY, EVENT, STATE -> {
                String source = node.path("source").asText("");
                if (!VisualRef.valid(source)) {
                    throw error(id, "source", "请选择站端允许的数据来源");
                }
                if (type == VisualNode.STATE) {
                    yield Map.of("source", source, "state", choice(id, node, "state", "online", "offline"));
                }
                yield Map.of("source", source);
            }
            case WINDOW -> {
                BigDecimal high = VisualConditions.number(id, "high", node.path("high").asText(""));
                BigDecimal low = VisualConditions.number(id, "low", node.path("low").asText(""));
                if (low.compareTo(high) >= 0) {
                    throw error(id, "low", "恢复阈值必须小于触发阈值");
                }
                yield Map.of("high", high.toPlainString(), "low", low.toPlainString(),
                             "count", positiveInt(node, "count", 100), "gap", positiveInt(node, "gap", 3600));
            }
            case ALARM_STATE -> Map.of("alarm", alias(id, node, "alarm"),
                                       "state", choice(id, node, "state", "record", "relieve"));
            case ALARM -> Map.of("alarm", alias(id, node, "alarm"),
                                 "mode", choice(id, node, "mode", "trigger", "relieve"),
                                 "_actionId", id.hashCode() & Integer.MAX_VALUE);
            case NOTIFY -> {
                String channel = alias(id, node, "channel");
                String variables = node.path("variables").asText("");
                if (variables.isBlank() || "{}".equals(variables)) yield Map.of("channel", channel);
                if (!VisualRef.template(channel)) throw error(id, "variables", "请先选择动态通知模板");
                yield Map.of("channel", channel, "variables", VisualPayload.options(id, "variables", variables, false));
            }
            case MAPPING -> VisualFields.mapping(id, node);
            case INFO -> {
                var source = node.path("source").asText("");
                if (source.isEmpty()) yield Map.of();
                VisualRef.parts(source, "d", 3, id, "source");
                yield Map.of("source", source, "selected", true);
            }
            case TRACE -> Map.of();
            default -> VisualNodeSpec.compile(id, type, node);
        };
    }

    private static String alias(String id, JsonNode node, String field) {
        String value = node.path(field).textValue();
        if (!VisualRef.valid(value)) {
            throw error(id, field, "请从站端配置中选择有效的资源");
        }
        return value;
    }

    private static String choice(String id, JsonNode node, String field, String first, String second) {
        String value = node.path(field).textValue();
        if (!first.equals(value) && !second.equals(value)) {
            throw error(id, field, "请选择有效的模式");
        }
        return value;
    }

    public static TimerSpec cron(String id, String expression) {
        if (expression != null && expression.length() <= 100 && !expression.isBlank()) {
            try {
                TimerSpec spec = TimerSpec.cron(expression);
                spec.toCron();
                return spec;
            } catch (RuntimeException ignored) {
                // A cron library exception may include the complete request.
            }
        }
        throw error(id, "cron", "Cron 表达式无效");
    }

    private static int positiveInt(JsonNode node, String field, int max) {
        String raw = node.path(field).asText("");
        if (raw.matches("[1-9][0-9]{0,4}") && Integer.parseInt(raw) <= max) {
            return Integer.parseInt(raw);
        }
        throw error(node.get("id").asText(), field, "请输入 1 到 " + max + " 之间的整数");
    }

    private static VisualFlowException error(String nodeId, String field, String message) {
        return new VisualFlowException(nodeId, field, message);
    }
}
