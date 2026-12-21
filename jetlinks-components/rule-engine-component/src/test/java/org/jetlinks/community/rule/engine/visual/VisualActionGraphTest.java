package org.jetlinks.community.rule.engine.visual;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class VisualActionGraphTest {
    private final NodeRedRuleModelParserStrategy parser = new NodeRedRuleModelParserStrategy();
    private static final String FLOW = """
        [{"type":"tab","id":"motor-test"},
         {"type":"device-property","id":"sensor","z":"motor-test","source":"motor","wires":[["window"]]},
         {"type":"threshold-window","id":"window","z":"motor-test","high":"80","low":"75","count":2,"gap":5,
          "wires":[["hot"],["cool"]]},
         {"type":"alarm","id":"hot","z":"motor-test","alarm":"heat","mode":"trigger","wires":[["send"]]},
         {"type":"alarm","id":"cool","z":"motor-test","alarm":"heat","mode":"relieve","wires":[[]]},
         {"type":"notify","id":"send","z":"motor-test","channel":"shift","wires":[]}]
        """;

    @Test
    void simulationPreservesArrivalOrderAndDeduplicatesSamplesWithoutInvokingAChannel() {
        var model = parser.parse(FLOW);
        int[] values = {79, 80, 80, 83, 84, 77, 74, 74, 75, 70, 74, 81, 82};
        int[] seconds = {0, 1, 2, 3, 4, 5, 6, 7, 13, 2, 14, 15, 16};
        var samples = new ArrayList<VisualSimulation.Sample>();
        for (int i = 0; i < values.length; i++) {
            samples.add(new VisualSimulation.Sample("sensor", 1000L + seconds[i] * 1000L, values[i],
                i == 7 ? "BAD" : "GOOD", "m" + (i == 2 ? 1 : i), 1000L + Math.max(seconds[i], i == 9 ? 13 : 0) * 1000L));
        }
        var steps = VisualSimulation.run(model, samples);
        assertEquals(List.of("hot", "send", "cool", "hot", "send"), steps.stream()
            .filter(step -> step.data().containsKey("preview")).map(VisualSimulation.Step::nodeId).toList());
        assertEquals(List.of(4000L, 17000L), steps.stream().filter(step -> "send".equals(step.nodeId()))
            .map(step -> (Long) step.data().get("timestamp")).toList());
        assertTrue(steps.stream().noneMatch(step -> step.data().containsKey("notifierId")));
    }

    @Test
    void actionIdsAreStableAndNeitherTheTargetNorTheRecipientCanBeSpecifiedByTheGraph() {
        var model = parser.parse(FLOW);
        var hot = model.getNode("hot").orElseThrow();
        var cool = model.getNode("cool").orElseThrow();
        int action = (int) hot.getConfiguration().get("_actionId");
        assertTrue(action >= 0);
        assertNotEquals(action, cool.getConfiguration().get("_actionId"));
        var nodes = parser.read(FLOW);
        nodes.add(nodes.remove(3));
        assertEquals(action, parser.compile(null, nodes).getNode("hot").orElseThrow().getConfiguration().get("_actionId"));
        for (String invalid : List.of(
            FLOW.replace("\"hot\"],[\"cool\"", "\"cool\"],[\"hot\""),
            FLOW.replace("relieve", "trigger"),
            FLOW.replace("\"heat\",\"mode\":\"relieve\"", "\"other\",\"mode\":\"relieve\""),
            FLOW.replace("\"shift\"", "\"shift\",\"notifierId\":\"any\""),
            FLOW.replace("\"heat\"", "\"heat\",\"_actionId\":-1"),
            FLOW.replace("\"heat\"", "\"heat\",\"deviceId\":\"other\""),
            FLOW.replace("\"window\"]", "\"window\",\"send\"]"),
            FLOW.replace("\"window\"]", "\"window\",\"cool\"]"),
            FLOW.replace("\"window\"]", "\"window\",\"hot\"]"),
            FLOW.replace("\"alarm\",\"id\":\"hot\"", "\"visual-alarm\",\"id\":\"hot\""))) {
            assertThrows(VisualFlowException.class, () -> parser.parse(invalid), invalid);
        }
        var options = new VisualRuleProperties();
        options.setSources(Map.of("motor", new VisualRuleProperties.Source("p", "m1", "temperature", "测试电机", "℃")));
        assertThrows(VisualFlowException.class, () -> options.validate(model));
        options.setAlarms(Map.of("heat", new VisualRuleProperties.Alarm("other", "A-M01-TEST", "温升", true)));
        assertThrows(VisualFlowException.class, () -> options.validate(model));
        options.setAlarms(Map.of("heat", new VisualRuleProperties.Alarm("motor", "A-M01-TEST", "温升", true)));
        options.setNotifications(Map.of("shift", new VisualRuleProperties.Channel("heat", "inside-mail",
            "test-user", "temperature-v1", "值班站内信")));
        options.validate(model);
    }

    @Test
    void invalidBranchTypesCannotTakeTheFallbackPort() {
        var config = Map.<String, Object>of("property", "value", "checkall", false,
            "rules", List.of(Map.of("t", "gte", "vt", "num", "v", "80"), Map.of("t", "else")));
        assertTrue(VisualConditions.ports(config, Map.of("value", "broken")).isEmpty());
        assertTrue(VisualConditions.ports(config, Map.of("value", false)).isEmpty());
        assertEquals(List.of(1), VisualConditions.ports(config, Map.of("value", 30)));
    }
}
