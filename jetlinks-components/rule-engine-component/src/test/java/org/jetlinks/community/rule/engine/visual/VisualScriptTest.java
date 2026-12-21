package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class VisualScriptTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    private List<VisualSimulation.Step> simulate(String script, int count) throws Exception {
        String graph = """
            [{"id":"f","type":"tab"},
             {"id":"start","type":"inject","payloadType":"number","payload":"4","z":"f","wires":[["fn"]]},
             {"id":"fn","type":"function","func":%s,"outputs":2,"noerr":0,"block":true,"z":"f","wires":[["a"],["b"]]},
             {"id":"a","type":"debug","z":"f","wires":[]},
             {"id":"b","type":"debug","z":"f","wires":[]}]
            """.formatted(JSON.writeValueAsString(script));
        var model = new NodeRedRuleModelParserStrategy().parse(graph);
        return VisualSimulation.run(model, java.util.stream.IntStream.rangeClosed(1, count)
            .mapToObj(i -> new VisualSimulation.Sample("start", i, 1, "GOOD")).toList());
    }

    @Test
    void differentPortsConvergeWithoutOverwritingOrRepeatingTheSubscription() {
        var model = new NodeRedRuleModelParserStrategy().parse("""
            [{"id":"f","type":"tab"},
             {"id":"start","type":"inject","payloadType":"number","payload":"4","z":"f","wires":[["fn"]]},
             {"id":"fn","type":"function","func":"handler.onMessage(m => [{value:1},{value:2}])","outputs":2,
              "z":"f","wires":[["d"],["d"]]},
             {"id":"d","type":"debug","z":"f","wires":[]}]
            """);
        assertEquals(1, model.getNode("d").orElseThrow().getInputs().size());
        var steps = VisualSimulation.run(model, List.of(new VisualSimulation.Sample("start", 10L, 0, "GOOD")));
        assertEquals(List.of(1, 2), steps.stream().filter(step -> step.nodeId().equals("d"))
            .map(step -> step.data().get("value")).toList());
    }

    @Test
    void originalMessageCarriesOnlyApprovedHeadersAndNoTransportHandle() {
        var rule = new org.jetlinks.rule.engine.api.RuleData();
        rule.setId("msg-1");
        rule.setContextId("ctx");
        rule.addHeader("topic", "site/events");
        rule.addHeader("Authorization", "private");
        var input = VisualScript.message(rule, Map.of("value", 8, "_httpRequest", "internal"));
        try (var session = new VisualScript.Session()) {
            var config = Map.<String, Object>of("func", """
                handler.onMessage(function(m) {
                    return {value:m.getOriginal().getId(), payload:[m.getContextId(),m.getHeader('topic').get(),
                        m.getHeader('Authorization').orElse('absent'),m.data._httpRequest || 'absent']};
                })
                """);
            var data = session.apply("f", "a", config, input).get(0).data();
            assertEquals("msg-1", data.get("value"));
            assertEquals(List.of("ctx", "site/events", "absent", "absent"), data.get("payload"));
            assertFalse(data.containsKey("_scriptInput"));
            assertEquals("internal", data.get("_httpRequest"));
        }
    }

    @Test
    void proHandlerPreservesNullSlotsClosureAndPerNodeScopeAcrossMessages() throws Exception {
        var steps = simulate("""
            var seen = 0;
            handler.blocking().onMessage(function(msg) {
                var data = msg.dataToMap();
                if (data.get("value") < 1) return null;
                return context.node().counter().inc(data.value).map(function(total) {
                    ++seen;
                    if (seen === 1) return handler.newList(null, {value:total, tag:'ok'});
                    return [{value:total, field_n:seen},null];
                });
            });
            """, 2);
        assertEquals(List.of("start", "fn", "b", "start", "fn", "a"), steps.stream().map(VisualSimulation.Step::nodeId).toList());
        assertEquals(4, steps.get(2).data().get("value"));
        assertEquals(8, steps.get(5).data().get("value"));
        assertEquals(2, steps.get(5).data().get("field_n"));
        assertEquals(2L, steps.get(5).data().get("timestamp"));
    }

    @Test
    void multiplePortsCarryDistinctObjectsAndEmptyReturnStopsBranch() throws Exception {
        var steps = simulate("handler.onMessage(msg => [{value:msg.data.value+1}, {value:msg.getData().value*2}]);", 1);
        assertEquals(List.of(5, 8), steps.stream().filter(step -> step.type().equals("debug"))
            .map(step -> step.data().get("value")).toList());
        assertTrue(simulate("handler.onMessage(function(msg){return null;})", 1).stream()
            .noneMatch(step -> step.type().equals("debug")));
    }

    @Test
    void oneGenerationSharesOnlyItsOwnScopesAndPreservesTrustedMetadata() {
        var cfg = Map.<String,Object>of("func", """
            handler.onMessage(function(m) {
                return context.flow().counter("shared").inc(1).map(function(n) {
                    return { value:n, field_safe:typeof m.data._httpRequest, deviceId:'wrong', _httpRequest:'wrong' };
                });
            })
            """, "outputs", 1);
        var input = Map.<String,Object>of("deviceId","trusted","_httpRequest","private");
        try (var session = new VisualScript.Session()) {
            var first = session.apply("f", "a", cfg, input).get(0).data();
            assertEquals("trusted", first.get("deviceId"));
            assertEquals("private", first.get("_httpRequest"));
            assertEquals("undefined", first.get("field_safe"));
            assertEquals(1, first.get("value"));
            assertEquals(2, session.apply("f","b",cfg,input).get(0).data().get("value"));
        }
        try (var session = new VisualScript.Session()) {
            assertEquals(1, session.apply("f","a",cfg,input).get(0).data().get("value"));
        }
    }

    @Test
    void syntaxAndHostAccessRejectedBeforePublicationAndLoopIsTerminated() {
        for (String invalid : List.of("handler.onMessage(function(m){", "handler.onMessage(m=>Java.type('java.io.File'))",
             "handler.onMessage(function(){load('test')})", "handler.onMessage(m => java.lang.System.exit(1))")) {
            var failure = assertThrows(VisualFlowException.class, () -> simulate(invalid, 1));
            assertEquals("fn", failure.getNodeId());
            assertEquals("func", failure.getField());
        }
        assertTimeoutPreemptively(Duration.ofSeconds(10), () ->
            assertThrows(VisualFlowException.class, () -> simulate("handler.onMessage(function(){while(true){}})", 1)));
    }
}
