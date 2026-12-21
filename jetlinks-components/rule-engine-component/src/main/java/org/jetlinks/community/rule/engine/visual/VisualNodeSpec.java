package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;

/** The editor, imports and deployment share this parser. Connections always come from approved resources. */
final class VisualNodeSpec {
    private final String id;
    private final JsonNode raw;
    private final Map<String, Object> config = new LinkedHashMap<>();

    private VisualNodeSpec(String id, JsonNode raw) {
        this.id = id;
        this.raw = raw;
    }

    static Map<String, Object> compile(String id, VisualNode type, JsonNode raw) {
        return new VisualNodeSpec(id, raw).parse(type);
    }

    private String text(String field, String fallback) {
        String value = raw.path(field).asText(fallback);
        if (value == null) {
            throw error(field, "请填写节点参数");
        }
        config.put(field, value);
        return value;
    }

    private String choice(String field, String... values) {
        String value = text(field, values[0]);
        if (!Set.of(values).contains(value)) {
            throw error(field, "请选择有效的操作");
        }
        return value;
    }

    private void require(String field, String pattern) {
        if (!text(field, "").matches(pattern)) {
            throw error(field, "参数为空或格式不正确");
        }
    }

    private void resource(String name, int count) {
        String ref = text("resource", "");
        VisualRef.parts(ref, name, count, id, "resource");
    }

    private void path() {
        require("path", "/[A-Za-z0-9_./-]{0,190}");
        String path = (String) config.get("path");
        if (path.contains("//") || path.contains("..")) {
            throw error("path", "使用站内绝对路径，不支持跨主机或父路径");
        }
    }

    private void target() {
        if (!VisualTransforms.writable(text("target", "value"))) {
            throw error("target", "目标可选 value、payload 或 field_ 开头的自定义字段");
        }
    }

    private void template(String field, String fallback) {
        String value = text(field, fallback);
        try {
            VisualTransforms.render(value, Map.of());
        } catch (IllegalArgumentException e) {
            throw error(field, "模板包含不可用字段");
        }
    }

    private Map<String, Object> parse(VisualNode type) {
        switch (type) {
            case DEBUG -> {
                String complete = raw.path("complete").asText("");
                String fallback = switch (complete) {
                    case "", "false" -> "value";
                    case "true" -> "*";
                    default -> complete;
                };
                String field = text("field", fallback);
                if (!"*".equals(field) && !VisualTransforms.path(field)) {
                    throw error("field", "字段不可读取");
                }
                if (!raw.path("active").asBoolean(true)) config.put("active", false);
            }
            case CATCH, COMPLETE, STATUS -> {
                if (raw.path("watchAll").asBoolean(false) || raw.has("scope") && raw.path("scope").isNull()) {
                    config.put("watchAll", true);
                } else references("watch", "scope");
                if (type == CATCH && raw.path("uncaught").asBoolean(false)) config.put("uncaught", true);
            }
            case LINK_OUT -> references("link", "links");
            case LINK_IN -> { }
            case FUNCTION -> {
                if (raw.path("noerr").asInt(0) != 0) throw error("func", "请先修复脚本编辑器中的语法错误");
                String source = text("func", "");
                String mode = raw.path("mode").asText("");
                if (mode.isBlank()) mode = VisualScript.handler(source) ? "script" : "expression";
                String outputs = raw.path("outputs").asText("1");
                if (!outputs.matches("[0-8]") || "expression".equals(mode) && !"1".equals(outputs)) {
                    throw error("outputs", "脚本支持 0 到 8 个输出，数值表达式固定为一个输出");
                }
                if ("script".equals(mode)) {
                    VisualScript.validate(id, source);
                    config.put("mode", mode);
                    config.put("outputs", Integer.parseInt(outputs));
                } else if ("expression".equals(mode)) {
                    VisualExpression.parse(id, source);
                    target();
                } else {
                    throw error("mode", "请选择函数模式");
                }
            }
            case INJECT -> inject();
            case CHANGE -> config.putAll(VisualChanges.compile(id, raw));
            case RANGE -> {
                var min = VisualConditions.number(id, "minIn", text("minIn", raw.path("minin").asText("0")));
                var max = VisualConditions.number(id, "maxIn", text("maxIn", raw.path("maxin").asText("100")));
                if (min.compareTo(max) == 0) {
                    throw error("maxIn", "输入上下限不能相同");
                }
                VisualConditions.number(id, "minOut", text("minOut", raw.path("minout").asText("0")));
                VisualConditions.number(id, "maxOut", text("maxOut", raw.path("maxout").asText("1")));
                if (raw.hasNonNull("action") && !raw.path("action").asText().isEmpty()) {
                    config.put("clamp", String.valueOf("clamp".equals(choice("action", "clamp", "scale", "roll"))));
                } else choice("clamp", "true", "false");
                if (raw.has("property") && !VisualTransforms.writablePath(text("property", "value"))) {
                    throw error("property", "请选择可写的换算字段");
                }
                if (raw.path("round").asBoolean(false)) config.put("round", true);
            }
            case TEMPLATE -> {
                if (!"msg".equals(raw.path("fieldType").asText("msg")) ||
                    !VisualTransforms.writablePath(text("target", raw.path("field").asText("value")))) {
                    throw error("target", "请选择可写消息字段");
                }
                if (raw.hasNonNull("output")) choice("output", "str", "json");
                if (raw.hasNonNull("syntax")) choice("syntax", "mustache", "plain");
                template("template", "{{value}}");
            }
            case TRIGGER -> config.putAll(VisualTrigger.compile(id, raw));
            case SEND -> {
                String op = choice("operation", "read", "write", "invoke");
                resource("m", 5);
                var ref = config.get("resource").toString().split(":");
                if (!ref[3].equals(op)) {
                    throw error("resource", "请选择与操作一致的属性或功能");
                }
                if (raw.path("noerr").asInt(0) != 0) throw error("payload", "请先修正设备消息参数");
                if (raw.has("waitType")) choice("waitType", "sync", "forget");
                if (raw.has("stateOperator")) choice("stateOperator", "all", "ignoreOffline");
                String concurrency = raw.path("concurrency").asText("1");
                if (!concurrency.matches("[1-9][0-9]?") || Integer.parseInt(concurrency) > 64) {
                    throw error("concurrency", "并行度为 1 到 64");
                }
                if (raw.has("concurrency")) config.put("concurrency", Integer.parseInt(concurrency));
                var devices = new java.util.LinkedHashSet<String>();
                devices.add(ref[2]);
                raw.path("deviceIds").forEach(device -> devices.add(device.asText()));
                if (devices.size() > 32 || !devices.stream().allMatch(VisualRuleProperties::segment)) {
                    throw error("deviceIds", "最多选择同产品下的 32 台设备");
                }
                if (devices.size() > 1) config.put("deviceIds", java.util.List.copyOf(devices));
                if (!"read".equals(op)) {
                    template("payload", "write".equals(op) ? "{{value}}" : "{}");
                }
            }
            case POINT -> {
                if ("write".equals(raw.path("operation").asText())) {
                    throw error("operation", "本站采集驱动只提供读取与订阅，不提供写点命令");
                }
                choice("operation", "read", "subscribe");
                if (raw.path("resource").asText("").isEmpty() && raw.hasNonNull("channelId")) {
                    config.put("resource", "@point:" + raw.path("channelId").asText() + ":" + raw.path("collectorId").asText()
                        + ":" + raw.path("pointIds").path(0).asText(""));
                } else resource("point", 4);
                var ref = VisualRef.parts((String) config.get("resource"), "point", 4, id, "resource");
                var points = new java.util.LinkedHashSet<String>();
                points.add(ref[3]);
                raw.path("pointIds").forEach(point -> points.add(point.asText()));
                if (points.size() > 32 || !points.stream().allMatch(VisualRuleProperties::segment)) {
                    throw error("pointIds", "每个采集器最多选择 32 个有效点位");
                }
                if (points.size() > 1) config.put("pointIds", java.util.List.copyOf(points));
            }
            case GATEWAY -> resource("gateway", 2);
            case HTTP_IN, HTTP_REQUEST -> {
                resource(type == HTTP_IN ? "httpserver" : "httpclient", 2);
                String method = raw.path("method").asText("GET").toUpperCase(java.util.Locale.ROOT);
                if (!Set.of("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS").contains(method)) {
                    throw error("method", "请选择有效的 HTTP 方法");
                }
                config.put("method", method);
                path();
                if (type == HTTP_REQUEST) {
                    if (raw.has("authType")) {
                        String auth = choice("authType", "auto", "basic", "bearer", "none", "oauth2");
                        if ("oauth2".equals(auth)) {
                            require("tokenPath", "/[A-Za-z0-9_/-]{1,160}");
                            if (raw.hasNonNull("scope")) require("scope", "[A-Za-z0-9_.: /-]{0,128}");
                        }
                    }
                    if (raw.has("bodyType")) choice("bodyType", "jsonBody", "formBody", "text");
                    if (raw.has("ret")) choice("ret", "txt", "obj", "bin", "json");
                    if (raw.path("paytoqs").asBoolean()) config.put("paytoqs", true);
                    options("headers", true);
                    options("params", false);
                } else if (raw.has("queryKey")) require("queryKey", "[A-Za-z][A-Za-z0-9_]{0,62}");
            }
            case HTTP_RESPONSE -> {
                require("statusCode", "[2345][0-9]{2}");
                options("headers", true);
                if (raw.has("contentType")) choice("contentType", "text/plain", "application/json", "application/octet-stream");
            }
            case TCP_IN -> resource("tcpserver", 2);
            case TCP_OUT, TCP_REQUEST -> resource("tcp", 2);
            case UDP_IN -> resource("udpbind", 2);
            case UDP_OUT -> resource("udp", 2);
            case WS_CLIENT, WS_SERVER -> {
                resource(type == WS_CLIENT ? "ws" : "httpserver", 2);
                path();
                if (raw.path("wholemsg").asBoolean()) config.put("wholemsg", true);
            }
            case WS_IN, WS_OUT -> {
                String mode = choice("mode", "client", "server");
                require(mode, "[a-zA-Z0-9_.-]{1,64}");
            }
            case MQTT_IN, MQTT_OUT -> {
                resource("mqtt", 2);
                String topic = text("topic", "");
                if (topic.length() > 160 || !(topic.matches("[A-Za-z0-9_./-]+")
                    || type == MQTT_IN && topic.matches("/?[A-Za-z0-9_.-]+(?:/(?:[A-Za-z0-9_.-]+|\\+))*(?:/#)?")
                    || type == MQTT_OUT && topic.matches("/?[A-Za-z0-9_.-]+(?:/(?:[A-Za-z0-9_.-]+|\\{\\{[A-Za-z][A-Za-z0-9_.]*}}))+"))) {
                    throw error("topic", "请指定主题前缀，通配符只可用于订阅");
                }
                choice("qos", "0", "1", "2");
                if (type == MQTT_OUT && raw.path("retain").asBoolean()) config.put("retain", true);
            }
            case KAFKA_IN, KAFKA_OUT -> {
                resource("kafka", 2);
                require("topic", "[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}");
                if (type == KAFKA_IN) {
                    if (!text("group", raw.path("groupId").asText("")).matches("[A-Za-z0-9_-][A-Za-z0-9_.-]{0,95}")) {
                        throw error("group", "请填写有效的消费组");
                    }
                } else {
                    if (raw.has("key")) template("key", "");
                    if (raw.hasNonNull("threadSize")) {
                        require("threadSize", "[1-8]");
                        config.put("threadSize", Integer.parseInt(config.get("threadSize").toString()));
                    }
                }
            }
            case RABBIT_IN, RABBIT_OUT -> {
                resource("rabbit", 2);
                if (!raw.path("exchange").asText("").isBlank()) {
                    require("exchange", "[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}");
                    require("routingKey", type == RABBIT_IN ? "[A-Za-z0-9_*#.-]{1,128}" : "[A-Za-z0-9_.-]{1,128}");
                } else require("queue", "[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}");
                if (raw.path("persistent").asBoolean()) config.put("persistent", true);
            }
            case DATABASE -> database();
            case PLUGIN -> {
                resource("plugin", 2);
                text("options", "{}");
            }
            default -> throw error("type", "不支持的节点");
        }
        if (type.fields.contains("datatype") && raw.hasNonNull("datatype")) {
            choice("datatype", "auto", "text", "utf8", "string", "json", "buffer", "base64", "hex");
        }
        if (type.fields.contains("send") && raw.has("send")) {
            if ("template".equals(choice("send", "value", "payload", "message", "template"))) {
                template("body", "{{value}}");
                if (type == HTTP_REQUEST && "jsonBody".equals(config.getOrDefault("bodyType", "jsonBody"))
                    || type == HTTP_RESPONSE && "application/json".equals(config.get("contentType"))) {
                    try { VisualPayload.jsonBody(config, Map.of()); }
                    catch (IllegalArgumentException e) { throw error("body", "请填写合法 JSON，用双引号包围模板变量"); }
                }
            }
        }
        if (type.fields.contains("encoding")) {
            if (raw.path("base64").asBoolean(false)) config.put("encoding", "base64");
            else if (raw.has("encoding") && (type != HTTP_RESPONSE || "application/octet-stream".equals(config.get("contentType")))) {
                choice("encoding", "text", "base64", "hex");
            }
        }
        if ((type == TCP_IN || type == UDP_IN) && raw.has("topic")) text("topic", "");
        if (type.fields.contains("newline") && raw.hasNonNull("newline")) choice("newline", "lf", "crlf", "none");
        if (type == TCP_REQUEST && raw.has("out")) {
            if ("count".equals(choice("out", "line", "count", "chunk"))) {
                require("splitc", "[1-9][0-9]{0,3}");
                if (Integer.parseInt(config.get("splitc").toString()) > 4096) throw error("splitc", "最大 4096 字节");
            }
        }
        if (type == GATEWAY && !raw.path("messageType").asText("").isBlank()) require("messageType", "[A-Z_]{2,48}");
        if (type.fields.contains("timeout") && !raw.path("timeout").asText("").isBlank()) {
            try {
                long delay = VisualDelay.duration(raw.path("timeout").asText());
                if (delay < 50 || delay > 60000) throw new IllegalArgumentException();
                config.put("timeoutMs", delay);
            } catch (IllegalArgumentException ex) {
                throw error("timeout", "超时应为 50ms 到 60s");
            }
        }
        return config;
    }

    private void options(String name, boolean header) {
        var options = VisualPayload.options(id, name, raw.path(name).asText(""), header);
        if (!options.isEmpty()) config.put(name, options);
    }

    private void inject() {
        String payload = text("payload", "");
        String type = switch (raw.path("payloadType").asText("timestamp")) {
            case "timestamp", "date" -> "timestamp";
            case "number", "num" -> "number";
            case "string", "str" -> "string";
            case "boolean", "bool" -> "boolean";
            case "json" -> "json";
            default -> throw error("payloadType", "请选择有效的注入类型");
        };
        config.put("payloadType", type);
        switch (type) {
            case "number" -> VisualConditions.number(id, "payload", payload);
            case "boolean" -> choice("payload", "true", "false");
            case "json" -> {
                try { VisualTransforms.json(payload); }
                catch (IllegalArgumentException e) { throw error("payload", "请填写有效的 JSON 内容"); }
            }
            default -> { }
        }
        if (!raw.path("topic").asText("").isBlank()) text("topic", "");
        if (raw.path("once").asBoolean(false)) {
            var seconds = VisualConditions.number(id, "onceDelay", raw.path("onceDelay").asText("0.1"));
            if (seconds.signum() < 0 || seconds.doubleValue() > 86400) throw error("onceDelay", "启动延迟须为 0 到 86400 秒");
            config.put("onceMs", (long) (seconds.doubleValue() * 1000));
        }
        if (!raw.path("repeat").asText("").isBlank()) {
            require("repeat", "[1-9][0-9]{0,5}");
        }
        if (!raw.path("crontab").asText("").isBlank()) {
            if (config.containsKey("repeat")) throw error("repeat", "请选择间隔或 Cron 其中一种重复方式");
            String cron = raw.path("crontab").asText("").trim();
            if (cron.split("\\s+").length == 5) cron = "0 " + cron;
            NodeRedRuleModelParserStrategy.cron(id, cron);
            config.put("crontab", cron);
        }
    }

    private void references(String name, String array) {
        var refs = new java.util.LinkedHashSet<String>();
        for (var ref : raw.path(array)) {
            if (!refs.add(ref.asText())) throw error(name, "请勿重复选择");
        }
        if (refs.isEmpty()) refs.add(raw.path(name).asText(""));
        if (refs.stream().anyMatch(ref -> !VisualRuleProperties.segment(ref))) {
            throw error(name, "请选择关联节点");
        }
        config.put(name, refs.iterator().next());
        if (refs.size() > 1) config.put(array, java.util.List.copyOf(refs));
    }

    private void database() {
        String datasource = raw.path("datasourceId").asText("");
        if (datasource.isBlank()) {
            resource("db", 2);
        } else {
            String ref = "@db:" + datasource;
            VisualRef.parts(ref, "db", 2, id, "resource");
            if (!ref.equals(raw.path("resource").asText(ref))) throw error("resource", "请重新选择目标连接");
            config.put("resource", ref);
        }
        String op = raw.path("operation").asText(datasource.isBlank() ? "insert" : "batch");
        if (Set.of("insert", "query", "upsert").contains(op)) {
            if (!raw.path("sql").asText("").isBlank()) throw error("operation", "请先选择自定义 SQL");
            config.put("operation", op);
            template("key", "{{timestamp}}");
            return;
        }
        if ("@db:rule_flow_data".equals(config.get("resource"))) {
            throw error("resource", "请为自定义操作选择已授权的 PostgreSQL 目标表");
        }
        config.put("operation", op);
        String table = raw.path("table").asText("");
        if (!table.isBlank()) {
            if (!VisualSql.identifier(table)) throw error("table", "目标表名称无效");
            config.put("table", table);
        }
        if ("sql".equals(op)) {
            VisualSql.compile(id, text("sql", ""));
        } else if ("batch".equals(op)) {
            String size = raw.path("buffer").asText("100");
            if (!size.matches("[1-9][0-9]{0,2}") || Integer.parseInt(size) > 500) throw error("buffer", "每批为 1 到 500 条");
            config.put("buffer", Integer.parseInt(size));
            var timeout = java.util.regex.Pattern.compile("([1-9][0-9]{0,4})(ms|s)").matcher(raw.path("bufferTimeout").asText("2s"));
            if (!timeout.matches()) throw error("bufferTimeout", "请填写 50ms 到 60s 之间的等待时间");
            long ms = Long.parseLong(timeout.group(1)) * ("s".equals(timeout.group(2)) ? 1000L : 1L);
            if (ms < 50 || ms > 60000) throw error("bufferTimeout", "批次等待时间须在 50ms 到 60s 之间");
            config.put("timeoutMs", ms);
            var ignored = new java.util.LinkedHashSet<String>();
            var columns = raw.path("ignoreUpdateColumns");
            if (columns.isArray()) columns.forEach(col -> ignored.add(col.asText("")));
            else if (!columns.asText("").isBlank()) {
                for (var column : columns.asText().split(",")) ignored.add(column.trim());
            }
            if (ignored.size() > 64 || !ignored.stream().allMatch(VisualSql::identifier)) {
                throw error("ignoreUpdateColumns", "请填写有效的列名");
            }
            config.put("ignoreUpdateColumns", java.util.List.copyOf(ignored));
        } else {
            throw error("operation", "请选择有效的数据库操作");
        }
    }

    private VisualFlowException error(String field, String message) {
        return new VisualFlowException(id, field, message);
    }
}
