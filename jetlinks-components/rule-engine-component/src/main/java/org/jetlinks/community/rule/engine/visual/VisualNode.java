package org.jetlinks.community.rule.engine.visual;

import java.util.Arrays;
import java.util.Set;

/** Only this catalogue is exposed to the editor. Worker discovery is deliberately independent. */
public enum VisualNode {
    COMMENT("comment", "注释", false, 0, "info"),
    SCHEDULE("schedule-rule", "单站调度", false, 0, "scheduleType", "configuration"),
    TIMER("timer", "定时", false, 1, "cron", "trigger"),
    DELAY("delay", "延迟与限流", true, 1, "pauseType", "timeout", "timeoutUnits", "randomFirst", "randomLast",
          "randomUnits", "rate", "nbRateUnits", "rateUnits", "groupExpression", "errorOnDrop"),
    QUERY("reactor-ql", "数据过滤", true, 1, "sql", "documentation"),
    SWITCH("switch", "条件分支", true, -1, "property", "propertyType", "rules", "checkall", "outputs", "repair"),
    PROPERTY("device-property", "设备属性", false, 1, "source"),
    EVENT("device-event", "设备事件", false, 1, "source"),
    STATE("device-state", "设备上下线", false, 1, "source", "state"),
    ALARM_STATE("alarm-state", "告警状态", false, 1, "alarm", "state"),
    MAPPING("data-mapping", "字段映射", true, 1, "field", "target"),
    INFO("device-info", "设备信息", true, 1, "source"),
    ALARM("alarm", "设备告警", true, 1, "alarm", "mode"),
    NOTIFY("notify", "消息通知", true, 0, "channel", "variables"),
    WINDOW("threshold-window", "持续阈值", true, 2, "high", "low", "count", "gap"),
    TRACE("visual-trace", "结果跟踪", true, 0),
    DEBUG("debug", "调试", true, 0, "field", "active", "tosidebar", "console", "tostatus", "complete", "targetType"),
    CATCH("catch", "捕获错误", false, 1, "watch", "scope", "uncaught", "watchAll"),
    COMPLETE("complete", "监听完成", false, 1, "watch", "scope", "uncaught", "watchAll"),
    FUNCTION("function", "函数", true, 1, "func", "target", "mode", "outputs", "noerr", "block"),
    SEND("device-message-sender", "设备消息", true, 1, "resource", "operation", "payload", "timeout", "waitType",
         "stateOperator", "concurrency", "noerr", "deviceIds"),
    HTTP_IN("http in", "监听 HTTP", false, 1, "resource", "method", "path", "datatype", "queryKey"),
    HTTP_REQUEST("http request", "HTTP 请求", true, 1, "resource", "method", "path", "authType", "bodyType", "ret", "headers", "params", "body", "send", "timeout", "paytoqs", "tokenPath", "scope"),
    HTTP_RESPONSE("http response", "响应 HTTP", true, 0, "statusCode", "headers", "body", "send", "contentType", "encoding"),
    TCP_IN("tcp in", "监听 TCP", false, 1, "resource", "datatype", "topic", "newline"),
    TCP_OUT("tcp out", "发送 TCP", true, 0, "resource", "encoding", "base64", "newline", "send", "body"),
    TCP_REQUEST("tcp request", "TCP 请求", true, 1, "resource", "encoding", "send", "body", "datatype", "out", "splitc", "timeout", "newline"),
    UDP_IN("udp in", "监听 UDP", false, 1, "resource", "datatype", "topic"),
    UDP_OUT("udp out", "发送 UDP", true, 0, "resource", "base64", "encoding", "send", "body"),
    WS_CLIENT("websocket-client", "WebSocket 客户端", false, 0, "resource", "path", "wholemsg"),
    WS_SERVER("websocket-listener", "WebSocket 监听", false, 0, "resource", "path", "wholemsg"),
    WS_IN("websocket in", "接收 WebSocket", false, 1, "mode", "client", "server", "datatype"),
    WS_OUT("websocket out", "发送 WebSocket", true, 0, "mode", "client", "server", "send", "body"),
    MQTT_IN("mqtt in", "订阅 MQTT", false, 1, "resource", "topic", "qos", "datatype"),
    MQTT_OUT("mqtt out", "推送 MQTT", true, 0, "resource", "topic", "qos", "retain", "send", "body", "encoding"),
    KAFKA_IN("kafka-consumer", "订阅 Kafka", false, 1, "resource", "topic", "group", "groupId", "datatype"),
    KAFKA_OUT("kafka-producer", "写入 Kafka", true, 0, "resource", "topic", "key", "send", "body", "encoding", "threadSize"),
    POINT("point-collect", "点位采集", true, 1, "operation", "resource", "inputs",
          "pointIds", "channelId", "collectorId", "sourceMessage", "writeData"),
    DATABASE("rdb-operation", "数据库", true, 1, "resource", "operation", "key", "sql",
             "datasourceId", "table", "ignoreUpdateColumns", "buffer", "bufferTimeout"),
    PLUGIN("plugin", "插件", true, 1, "resource", "options"),
    GATEWAY("device-gateway", "设备网关", false, 1, "resource", "timeout", "messageType"),
    INJECT("inject", "注入", false, 1, "payload", "payloadType", "topic", "repeat", "crontab", "once", "onceDelay"),
    STATUS("status", "监听状态", false, 1, "watch", "scope", "watchAll"),
    LINK_IN("link in", "链接入口", false, 1, "links"),
    LINK_OUT("link out", "链接出口", true, 0, "link", "links"),
    CHANGE("change", "修改字段", true, 1, "operation", "field", "target", "value", "rules", "from", "valueType"),
    RANGE("range", "区间换算", true, 1, "minIn", "maxIn", "minOut", "maxOut", "clamp",
          "minin", "maxin", "minout", "maxout", "round", "action", "property"),
    TEMPLATE("template", "文本模板", true, 1, "template", "target", "field", "fieldType", "output", "syntax", "format"),
    TRIGGER("trigger", "触发器", true, 1, "seconds", "first", "last", "op1", "op2", "op1type", "op2type",
            "duration", "units", "extend", "reset", "bytopic", "behavior"),
    RABBIT_IN("rabbitmq-consumer", "订阅 RabbitMQ", false, 1, "resource", "queue", "exchange", "datatype", "routingKey"),
    RABBIT_OUT("rabbitmq-producer", "写入 RabbitMQ", true, 0, "resource", "queue", "exchange", "routingKey", "send", "body", "encoding", "persistent");

    public final String type;
    public final String label;
    public final boolean input;
    public final int outputs;
    final Set<String> fields;

    VisualNode(String type, String label, boolean input, int outputs, String... fields) {
        this.type = type;
        this.label = label;
        this.input = input;
        this.outputs = outputs;
        this.fields = Set.of(fields);
    }

    public boolean isTask() {
        return this != COMMENT && !configuration();
    }

    public boolean configuration() {
        return this == SCHEDULE || this == WS_CLIENT || this == WS_SERVER;
    }

    // Never route a visual task to an unrestricted scene, mapping or notification executor.
    public String executor() {
        return switch (this) {
            case TIMER, DELAY, QUERY, SWITCH, PROPERTY, STATE, EVENT, ALARM_STATE, WINDOW, TRACE, COMMENT, SCHEDULE -> type;
            default -> "visual-" + type.replace(' ', '-');
        };
    }

    public boolean needsInput(java.util.Map<String, Object> config) {
        return input && !(this == POINT && "subscribe".equals(config.get("operation")));
    }

    public boolean connector() {
        return fields.contains("resource") || this == HTTP_RESPONSE || this == WS_IN || this == WS_OUT;
    }

    public boolean listener() {
        return this == CATCH || this == COMPLETE || this == STATUS;
    }

    @SuppressWarnings("unchecked")
    static java.util.List<String> references(java.util.Map<String, Object> config, String key) {
        if (config.get("watch".equals(key) ? "scope" : "links") instanceof java.util.List<?> refs) return (java.util.List<String>) refs;
        return config.get(key) instanceof String id ? java.util.List.of(id) : java.util.List.of();
    }

    public static VisualNode ofExecutor(String executor) {
        return Arrays.stream(values()).filter(item -> item.executor().equals(executor)).findFirst().orElseThrow();
    }

    public static VisualNode of(String type) {
        return Arrays.stream(values()).filter(item -> item.type.equals(type)).findFirst().orElse(null);
    }
}
