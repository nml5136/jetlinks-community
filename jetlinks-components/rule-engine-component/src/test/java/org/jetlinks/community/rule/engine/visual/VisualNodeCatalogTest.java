package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.stream.Collectors;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;
import static org.junit.jupiter.api.Assertions.*;

class VisualNodeCatalogTest {
    private final NodeRedRuleModelParserStrategy parser = new NodeRedRuleModelParserStrategy();
    private final VisualRuleProperties settings = new VisualRuleProperties();

    private RuleModel graph(String nodes) {
        var model = parser.parse("[{\"type\":\"tab\",\"id\":\"f\",\"label\":\"测试\"}," + nodes + "]");
        settings.validate(model);
        return model;
    }

    private static VisualSimulation.Sample sample(String node, long time, int value) {
        return new VisualSimulation.Sample(node, time, value, "GOOD");
    }

    @Test
    void catalogIncludesTheRegisteredProTypesAndAdditionalPanelsWithoutDuplicateExecutors() {
        Set<String> registered = Set.of("catch", "complete", "comment", "debug", "delay", "device-message-sender",
            "function", "http in", "http request", "http response", "kafka-consumer", "kafka-producer",
            "mqtt in", "mqtt out", "notify", "plugin", "point-collect", "rdb-operation", "reactor-ql",
            "schedule-rule", "switch", "timer");
        Set<String> supplemental = Set.of("change", "device-gateway", "inject", "link in", "link out",
            "rabbitmq-consumer", "rabbitmq-producer", "range", "status", "template", "trigger",
            "tcp in", "tcp out", "tcp request", "udp in", "udp out", "websocket in", "websocket out",
            "websocket-client", "websocket-listener");
        Set<String> community = Set.of("alarm", "alarm-state", "data-mapping", "device-event", "device-info",
            "device-property", "device-state", "threshold-window", "visual-trace");
        Set<String> all = new HashSet<>(registered);
        all.addAll(supplemental);
        all.addAll(community);
        assertEquals(all, Arrays.stream(values()).map(node -> node.type).collect(Collectors.toSet()));
        for (VisualNode node : values()) {
            assertSame(node, ofExecutor(node.executor()));
            assertSame(node, of(node.type));
        }
    }

    @Test
    void handlesWatchersLinksAndValueTransformsInOneGraph() {
        String flow = """
            {"id":"src","type":"inject","payload":"7","payloadType":"number","z":"f","wires":[["calc"]]},
            {"id":"calc","type":"function","func":"return (msg.value + 3) * 2;","z":"f","wires":[["range"]]},
            {"id":"range","type":"range","minIn":"0","maxIn":"10","minOut":"10","maxOut":"99","clamp":"true","z":"f","wires":[["change"]]},
            {"id":"change","type":"change","operation":"copy","field":"value","target":"field_tmp","z":"f","wires":[["link"]]},
            {"id":"link","type":"link out","link":"entry","links":["entry"],"z":"f","wires":[]},
            {"id":"entry","type":"link in","links":["link"],"z":"f","wires":[["txt"]]},
            {"id":"txt","type":"template","template":"值={{field_tmp}}","z":"f","wires":[["out"]]},
            {"id":"out","type":"debug","z":"f","wires":[]},
            {"id":"done","type":"complete","watch":"calc","z":"f","wires":[[]]},
            {"id":"status","type":"status","watch":"calc","z":"f","wires":[[]]}
            """;
        var steps = VisualSimulation.run(graph(flow), List.of(sample("src", 1, 10), sample("src", 2, 8)));
        assertEquals(2, steps.stream().filter(s -> s.nodeId().equals("out") && "值=99".equals(s.data().get("value"))).count());
        assertEquals(2, steps.stream().filter(s -> s.nodeId().equals("done")).count());
        assertEquals(1, steps.stream().filter(s -> s.nodeId().equals("status")).count());
        assertThrows(VisualFlowException.class, () -> graph(flow.replace("\"watch\":\"calc\"", "\"watch\":\"done\"")));
        assertThrows(VisualFlowException.class, () -> graph(flow.replace("[[\"txt\"]]", "[[\"link\"]]")));
        assertThrows(VisualFlowException.class, () -> graph(flow.replace("\"field_tmp\",\"z\"", "\"deviceId\",\"z\"")));
    }

    @Test
    void catchesArithmeticFailureAndResetsThePendingTrigger() {
        var flow = graph("""
            {"id":"src","type":"mqtt in","resource":"@mqtt:m","qos":"1","topic":"test/read","z":"f","wires":[["fn"]]},
            {"id":"fn","type":"function","func":"100/value","z":"f","wires":[["wait"]]},
            {"id":"failed","type":"catch","watch":"fn","z":"f","wires":[[]]},
            {"id":"wait","type":"trigger","seconds":"2","first":"","last":"{{value}}","z":"f","wires":[["out"]]},
            {"id":"out","type":"visual-trace","z":"f","wires":[]}
            """);
        var steps = VisualSimulation.run(flow, List.of(sample("src", 100, 0), sample("src", 200, 1), sample("src", 900, 5)));
        assertEquals(1, steps.stream().filter(s -> s.nodeId().equals("failed") && "failed".equals(s.data().get("error"))).count());
        var output = steps.stream().filter(s -> s.nodeId().equals("out")).toList();
        assertEquals(1, output.size());
        assertEquals(2900L, output.get(0).time());
        assertEquals(20, ((Number) output.get(0).data().get("value")).intValue());
    }

    @Test
    void derivesAlarmReferencesEvenWhenNotificationAppearsBeforeItsSource() {
        String src = "@p:product:d1:temperature:" + VisualRef.unit("℃");
        var flow = graph("""
            {"id":"mail","type":"notify","channel":"@n:operator","z":"f","wires":[]},
            {"id":"tpl","type":"notify","channel":"@t:mail:calibration","z":"f","wires":[]},
            {"id":"trigger","type":"alarm","mode":"trigger","alarm":"@a:overheat","z":"f","wires":[["mail","tpl"]]},
            {"id":"relieve","type":"alarm","mode":"relieve","alarm":"@a:overheat","z":"f","wires":[[]]},
            {"id":"window","type":"threshold-window","high":"80","low":"75","count":2,"gap":30,"z":"f","wires":[["trigger"],["relieve"]]},
            {"id":"input","type":"device-property","source":"%s","z":"f","wires":[["window"]]}
            """.formatted(src));
        assertEquals("@a:overheat:" + src, flow.getNode("mail").orElseThrow().getConfiguration().get("alarm"));
        var results = VisualSimulation.run(flow, List.of(sample("input", 1000, 81), sample("input", 2000, 85),
            sample("input", 3000, 86), sample("input", 4000, 68), sample("input", 5000, 68)), settings);
        assertEquals(1, results.stream().filter(step -> step.nodeId().equals("trigger")).count());
        assertEquals(1, results.stream().filter(step -> step.nodeId().equals("relieve")).count());
        assertEquals(5000, results.stream().filter(step -> step.nodeId().equals("relieve")).findFirst().orElseThrow().time());
        assertEquals(2, results.stream().filter(step -> "notify".equals(step.data().get("preview"))).count());
        assertEquals("℃", settings.require(src, "input").unit());
    }

    @Test
    void explicitDeviceAndNoSideEffectPreviewNeedNoAliasesOrYaml() {
        var model = graph("""
            {"id":"src","type":"point-collect","operation":"subscribe","inputs":0,"resource":"@point:channel:meter:t1","z":"f","wires":[["info"]]},
            {"id":"info","type":"device-info","source":"@d:p1:d1","z":"f","wires":[["read","notify","db"]]},
            {"id":"read","type":"device-message-sender","operation":"read","resource":"@m:p1:d1:read:temperature","z":"f","wires":[[]]},
            {"id":"db","type":"rdb-operation","resource":"@db:rule_flow_data","operation":"query","key":"key","z":"f","wires":[[]]},
            {"id":"notify","type":"notify","channel":"@t:config:template","z":"f","wires":[]}
            """);
        var steps = VisualSimulation.run(model, List.of(sample("src", 1000, 8)), settings);
        assertEquals("d1", steps.get(1).data().get("deviceId"));
        assertEquals(Set.of("device-message-sender", "notify", "rdb-operation"), steps.stream()
            .map(step -> step.data().get("preview")).filter(Objects::nonNull).collect(Collectors.toSet()));
        assertThrows(VisualFlowException.class, () -> settings.require("@d:p:d:other", "info"));
        assertThrows(VisualFlowException.class, () -> settings.event("@p:p:d:temp:-", "src"));
        assertThrows(VisualFlowException.class, () -> settings.alarm("@a:selected", "alarm", true));
    }

    @Test
    void webSocketConfigurationIsRemappedAndRepliesRemainInTheSameSession() {
        String source = """
            {"id":"server","type":"websocket-listener","path":"/reading","resource":"@httpserver:listener"},
            {"id":"remote","type":"websocket-client","path":"/remote","resource":"@ws:peer"},
            {"id":"ws","type":"websocket in","mode":"server","server":"server","z":"f","wires":[["response","publish"]]},
            {"id":"response","type":"websocket out","mode":"server","server":"server","z":"f","wires":[]},
            {"id":"publish","type":"websocket out","mode":"client","client":"remote","z":"f","wires":[]}
            """;
        var model = graph(source);
        assertEquals(3, model.getNodes().size());
        assertEquals("/reading", model.getNode("response").orElseThrow().getConfiguration().get("path"));
        var exported = parser.remap(parser.read("[{\"type\":\"tab\",\"id\":\"f\"}," + source + "]"), "sheet", true);
        var rebound = parser.compile("sheet", exported);
        assertEquals(1, rebound.getNodes().stream().filter(n -> "@ws:peer".equals(n.getConfiguration().get("resource"))).count());
        assertThrows(VisualFlowException.class, () -> graph(source.replace("\"server\":\"server\"", "\"server\":\"remote\"")));
        assertThrows(VisualFlowException.class, () -> graph(source.replace("/remote", "/../admin")));
        assertThrows(VisualFlowException.class, () -> graph(source.replace("\"type\":\"websocket in\"", "\"type\":\"websocket in\",\"d\":true")));
        assertThrows(VisualFlowException.class, () -> graph("""
            {"id":"in","type":"udp in","resource":"@udpbind:test","z":"f","wires":[["out"]]},
            {"id":"out","type":"http response","statusCode":"200","z":"f","wires":[]}
            """));
        assertThrows(VisualFlowException.class, () -> graph("""
            {"id":"in","type":"http in","resource":"@httpserver:test","method":"GET","path":"/ping","z":"f","wires":[[]]}
            """));
    }

    @Test
    void rejectsMixedResourceTypesUnsafeParametersAndInternalFieldAccess() throws Exception {
        var json = new ObjectMapper();
        Map<VisualNode, String> bad = Map.of(
            HTTP_REQUEST, "{\"path\":\"//host/path\",\"resource\":\"@httpclient:c\"}",
            KAFKA_IN, "{\"resource\":\"@mqtt:broker\",\"topic\":\"events\",\"group\":\"g\"}",
            MQTT_OUT, "{\"resource\":\"@mqtt:broker\",\"topic\":\"#\",\"qos\":\"1\"}",
            SEND, "{\"resource\":\"@m:p:d:read:x\",\"operation\":\"write\"}",
            POINT, "{\"resource\":\"@point:c:p\"}",
            FUNCTION, "{\"func\":\"java.lang.System.exit(0)\"}",
            TEMPLATE, "{\"template\":\"{{_httpRequest}}\"}",
            CHANGE, "{\"operation\":\"delete\",\"target\":\"productId\"}",
            RANGE, "{\"minIn\":\"7\",\"maxIn\":\"7\"}");
        for (var entry : bad.entrySet()) {
            var node = json.readTree(entry.getValue());
            assertThrows(VisualFlowException.class, () -> VisualNodeSpec.compile("a", entry.getKey(), node), entry.toString());
        }
        assertEquals(Map.of("value", 5), VisualTransforms.publicData(Map.of(
            "value", 5, "_httpRequest", "hidden", "authorization", "hidden", "arbitrary", "hidden")));
    }
}
