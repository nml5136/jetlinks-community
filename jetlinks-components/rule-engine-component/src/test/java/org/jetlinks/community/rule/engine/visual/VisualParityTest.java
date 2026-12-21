package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class VisualParityTest {
    private final NodeRedRuleModelParserStrategy parser = new NodeRedRuleModelParserStrategy();
    private final ObjectMapper json = new ObjectMapper();

    private List<VisualSimulation.Step> replay(String body, long... times) {
        var model = parser.parse("[{\"id\":\"f\",\"type\":\"tab\"}," + body + "]");
        return VisualSimulation.run(model, Arrays.stream(times)
            .mapToObj(time -> new VisualSimulation.Sample("in", time, 5, "GOOD")).toList());
    }

    @Test
    void networkReplayUsesTheSelectedCodecAndLegacyNumbersRemainTyped() {
        var graph = """
            [{"id":"f","type":"tab"},{"id":"in","type":"mqtt in","z":"f","resource":"@mqtt:local",
             "topic":"site/+","qos":"1","datatype":"json","wires":[["d"]]},
             {"id":"d","type":"debug","z":"f","field":"payload.temp","wires":[]}]
            """;
        var model = parser.parse(graph);
        var samples = List.of(new VisualSimulation.Sample("in", 1L, Map.of("temp", 37), "GOOD", null, null));
        assertEquals(37, VisualSimulation.run(model, samples).get(1).data().get("value"));
        assertThrows(VisualFlowException.class, () -> VisualSimulation.run(model, List.of(
            new VisualSimulation.Sample("in", 2L, "invalid", "GOOD", null, null))));
    }

    @Test
    void localPlacementCannotClaimToUseAnUnknownWorker() {
        String graph = """
            [{"id":"f","type":"tab"},{"id":"site","type":"schedule-rule","scheduleType":"fixed","configuration":"local"},
             {"id":"in","type":"inject","scheduleRule":"site","z":"f","wires":[[]]}]
            """;
        assertNotNull(parser.parse(graph));
        assertNotNull(parser.parse(graph.replace("fixed", "min_load").replace("local", "")));
        assertThrows(VisualFlowException.class, () -> parser.parse(graph.replace("local", "foreign")));
    }

    @Test
    void jsonChangesScalingTemplateAndReactorQueryShareMessageFields() {
        var steps = replay("""
            {"id":"in","type":"inject","z":"f","payloadType":"json","payload":"{\\"temp\\":125,\\"sensor\\":\\"m1\\"}","wires":[["scale"]]},
            {"id":"scale","type":"range","z":"f","property":"payload.temp","minin":0,"maxin":100,"minout":0,"maxout":20,
             "round":true,"action":"roll","wires":[["edit"]]},
            {"id":"edit","type":"change","z":"f","rules":[{"t":"set","p":"value","tot":"msg","to":"payload.temp"},
               {"t":"change","p":"payload.sensor","from":"m","to":"motor-"}],"wires":[["tpl"]]},
            {"id":"tpl","type":"template","z":"f","target":"field_id","template":"{{payload.sensor}}","wires":[["query"]]},
            {"id":"query","type":"reactor-ql","z":"f","sql":"select value * 2 as value from this where value >= 5 and field_id = 'motor-1'","wires":[["out"]]},
            {"id":"out","type":"debug","z":"f","wires":[]}
            """, 100);
        var last = steps.get(steps.size() - 1);
        assertEquals("out", last.nodeId());
        assertEquals(10, ((Number) last.data().get("value")).intValue());
        assertEquals("motor-1", last.data().get("field_id"));
        assertThrows(VisualFlowException.class, () -> VisualConditions.sql("q","select * from other"));
        assertThrows(VisualFlowException.class, () -> VisualConditions.sql("q","select a from this union select * from other"));
    }

    @Test
    void triggerCanExtendUseLatestPayloadAndDisarmByReset() {
        var model = parser.parse("""
            [{"id":"f","type":"tab"},
             {"id":"in","type":"mqtt in","resource":"@mqtt:m","topic":"sample","z":"f","wires":[["t"]]},
             {"id":"t","type":"trigger","duration":100,"units":"ms","op1type":"nul","op2type":"payl","extend":true,
             "reset":"0","z":"f","wires":[["out"]]},
             {"id":"out","type":"debug","z":"f","wires":[]}]
            """);
        var steps = VisualSimulation.run(model, List.of(
            new VisualSimulation.Sample("in", 100, 3, "GOOD"), new VisualSimulation.Sample("in", 150, 5, "GOOD"),
            new VisualSimulation.Sample("in", 400, 4, "GOOD"), new VisualSimulation.Sample("in", 450, 0, "GOOD")));
        var out = steps.stream().filter(s -> s.nodeId().equals("out")).toList();
        assertEquals(1, out.size());
        assertEquals(250L, out.get(0).time());
        assertEquals(5, out.get(0).data().get("value"));
    }

    @Test
    void multipleDestinationsAndListenerReferencesSurviveIdRemappingWithoutCycles() {
        String graph = """
            [{"id":"f","type":"tab"},
             {"id":"in","type":"inject","z":"f","wires":[["send"]]},
             {"id":"send","type":"link out","z":"f","links":["a","b"],"wires":[]},
             {"id":"a","type":"link in","z":"f","wires":[["d1"]]},
             {"id":"b","type":"link in","z":"f","wires":[["d2"]]},
             {"id":"d1","type":"debug","z":"f","wires":[]},
             {"id":"d2","type":"debug","z":"f","wires":[]},
             {"id":"listen","type":"complete","z":"f","scope":["d1","d2"],"wires":[["result"]]},
             {"id":"result","type":"debug","z":"f","wires":[]}]
            """;
        var copy = parser.remap(parser.read(graph), "copy", true);
        assertEquals("node-5", copy.get(7).get("scope").get(0).asText());
        var steps = VisualSimulation.run(parser.compile("copy", copy), List.of(new VisualSimulation.Sample("node-1", 1, 0, "GOOD")));
        assertEquals(2, steps.stream().filter(s -> s.nodeId().equals("node-8")).count());
        assertThrows(VisualFlowException.class, () -> parser.parse(graph.replace("[\"d1\",\"d2\"]", "[\"result\",\"d2\"]")));
    }

    @Test
    void groupedRateLimitsUseIndependentWindowsAndOptionalFailureSignal() throws Exception {
        var config = VisualDelay.compile("limit", json.readTree("""
            {"pauseType":"group","groupExpression":"deviceId","rate":1,"nbRateUnits":1,"rateUnits":"seconds"}
            """));
        var delay = new VisualDelay();
        var random = new Random(17);
        assertEquals(0, delay.waitMillis(config, Map.of("deviceId","one"), 1, random));
        assertEquals(0, delay.waitMillis(config, Map.of("deviceId","two"), 1, random));
        assertEquals(-1, delay.waitMillis(config, Map.of("deviceId","one"), 1000, random));
        assertEquals(0, delay.waitMillis(config, Map.of("deviceId","one"), 1001, random));
        assertEquals(1500, VisualDelay.duration("1500ms"));
        assertThrows(IllegalArgumentException.class, () -> VisualDelay.duration("3d"));
        var steps = replay("""
            {"id":"in","type":"inject","z":"f","wires":[["d"]]},
            {"id":"d","type":"delay","pauseType":"rate","nbRateUnits":1,"rate":1,"errorOnDrop":true,"z":"f","wires":[["ok"]]},
            {"id":"ok","type":"debug","z":"f","wires":[]},
            {"id":"failed","type":"catch","scope":["d"],"z":"f","wires":[[]]}
            """, 1, 70, 1010);
        assertEquals(2, steps.stream().filter(s -> s.nodeId().equals("ok")).count());
        assertEquals(1, steps.stream().filter(s -> s.nodeId().equals("failed")).count());
    }

    @Test
    void handlesProBranchRulesAndNeverTreatsMissingDataAsElse() throws Exception {
        var branches = VisualConditions.branches("s", json.readTree("""
            {"property":"payload.temp","checkall":true,"rules":[{"t":"btwn","v":"2","v2":"5"},
              {"t":"eq","vt":"msg","v":"value"},{"t":"cont","v":"zero"},{"t":"regex","v":"z.*","case":true},
              {"t":"null"},{"t":"true"},{"t":"else"}]}
            """));
        assertEquals(List.of(0,1), VisualConditions.ports(branches, Map.of("payload", Map.of("temp", 4), "value", 4)));
        assertEquals(List.of(3), VisualConditions.ports(branches, Map.of("payload", Map.of("temp","Zero"))));
        assertEquals(List.of(4), VisualConditions.ports(branches, Map.of()));
        assertEquals(List.of(5), VisualConditions.ports(branches, Map.of("payload", Map.of("temp",true))));
        assertEquals(List.of(6), VisualConditions.ports(branches, Map.of("payload", Map.of("temp",18))));
    }
}
