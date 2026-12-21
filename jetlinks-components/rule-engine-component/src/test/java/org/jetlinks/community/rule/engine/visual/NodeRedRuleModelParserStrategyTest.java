package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.model.DefaultRuleModelParser;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class NodeRedRuleModelParserStrategyTest {
    static final String FLOW = """
        [{"id":"r1","type":"tab","label":"流程","disabled":true},
         {"id":"t.1","type":"timer","cron":"0/10 * * * * ?","z":"r1","x":42,"wires":[["s"]]},
         {"id":"s","type":"switch","property":"times","rules":[{"t":"gt","v":"1","vt":"num"},{"t":"else"}],"z":"r1","wires":[["d"],["q"]]},
         {"id":"d","type":"delay","timeout":"2","timeoutUnits":"seconds","z":"r1","wires":[["out"]]},
         {"id":"q","type":"reactor-ql","sql":"select * from this where times <= 1","z":"r1","wires":[["out"]]},
         {"id":"out","type":"visual-trace","z":"r1","wires":[]},
         {"id":"unused","type":"timer","d":true,"z":"r1","wires":[[]]},
         {"id":"desc","type":"comment","z":"r1","name":"说明","wires":[]}]
        """;
    private final NodeRedRuleModelParserStrategy strategy = new NodeRedRuleModelParserStrategy();

    @Test
    void buildsConnectedTasksAndPreservesPorts() {
        DefaultRuleModelParser parser = new DefaultRuleModelParser();
        parser.register(strategy);
        RuleModel model = parser.parse("node-red", FLOW);
        assertEquals("r1", model.getId());
        assertEquals(5, model.getNodes().size());
        assertEquals(2, model.getNode("out").orElseThrow().getInputs().size());
        var config = model.getNode("s").orElseThrow().getConfiguration();
        assertEquals(List.of(List.of("d"), List.of("q")), config.get("ports"));
        assertEquals(List.of(0), VisualConditions.ports(config, Map.of("times", 2)));
        assertEquals(List.of(1), VisualConditions.ports(config, Map.of("times", 0)));
        assertTrue(VisualConditions.ports(config, Map.of()).isEmpty());
        assertEquals("SECONDS", model.getNode("d").orElseThrow().getConfiguration().get("timeoutUnits"));
        assertFalse(model.getNode("t.1").orElseThrow().getConfiguration().containsKey("x"));
        var copy = strategy.copyTo("new", strategy.read(FLOW));
        assertEquals("new", copy.get(1).get("z").asText());
        assertEquals(42, copy.get(1).get("x").asInt());
    }

    @Test
    void draftsAllowIncompleteWorkButNeverOverrideRuntimeOrOtherInstances() {
        var flows = strategy.read("[{\"type\":\"tab\",\"id\":\"r1\"}]");
        assertEquals(flows.toString(), strategy.draft("r1", flows));
        assertThrows(VisualFlowException.class, () -> strategy.compile("r1", flows));
        assertThrows(VisualFlowException.class, () -> strategy.draft("r2", flows));
        assertThrows(VisualFlowException.class, () -> strategy.draft("r1", strategy.read(
            FLOW.replace("\"x\":42", "\"executor\":\"script\""))));
        var imported = strategy.read(FLOW);
        assertFalse(strategy.read(strategy.draft("r1", imported)).get(0).get("disabled").asBoolean());
        assertTrue(imported.get(0).get("disabled").asBoolean());
        assertThrows(VisualFlowException.class, () -> strategy.draft("r1",
            strategy.read(FLOW.replace("select * from this where times <= 1", "<script>"))));
    }

    @Test
    void invalidWiresIdentifyTheirExactOutputPort() {
        var error = assertThrows(VisualFlowException.class,
            () -> strategy.parse(FLOW.replace("[\"q\"]", "[\"missing\"]")));
        assertEquals("s", error.getNodeId());
        assertEquals("wires[1]", error.getField());
        var extra = assertThrows(VisualFlowException.class,
            () -> strategy.parse(FLOW.replace("[[\"s\"]]", "[[],[\"s\"]]")));
        assertEquals("t.1", extra.getNodeId());
        assertEquals("wires[1]", extra.getField());
    }

    @Test
    void rejectsBrokenReferencesCyclesUnsafeSqlAndExpressions() {
        for (String invalid : List.of(
            FLOW.replace("\"z\":\"r1\"", "\"z\":\"other\""),
            FLOW.replace("\"t.1\"", "\"r1\""),
            FLOW.replace("\"t.1\"", "\"__proto__\""),
            FLOW.replace("[[\"s\"]]", "[[\"s\",\"s\"]]"),
            FLOW.replace("[[\"s\"]]", "[[\"absent\"]]"),
            FLOW.replace("[[\"s\"]]", "[[\"unused\"]]"),
            FLOW.replace("[[\"out\"]]", "[[\"s\"]]"),
            FLOW.replace("[[\"s\"]]", "[[],[\"s\"]]"),
            FLOW.replace("\"num\"", "\"jsonata\""),
            FLOW.replace("\"timer\"", "\"function\""),
            FLOW.replace("this where times <= 1", "\"/device/**\"".replace("\"", "'")),
            FLOW.replace("this where times <= 1", "this; select * from secrets"),
            FLOW.replace("\"seconds\"", "\"months\""),
            FLOW.replace("0/10 * * * * ?", "bad")
        )) {
            assertThrows(VisualFlowException.class, () -> strategy.parse(invalid), invalid);
        }
    }
}
