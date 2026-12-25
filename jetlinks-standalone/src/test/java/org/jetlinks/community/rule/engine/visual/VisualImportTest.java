package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.node.ArrayNode;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.enums.RuleInstanceState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.junit.jupiter.api.Assertions.*;

@Isolated
@Timeout(25)
class VisualImportTest {
    private static final Duration WAIT = Duration.ofSeconds(10);

    private static Import input(ArrayNode nodes, Map<String, String> mappings, String digest, String request) {
        return new Import("导入流程", "", nodes, mappings, digest, request, null, null);
    }

    @Test
    void proPanelFieldsKeepPayloadSemanticsWithoutReusingEndpointsOrSecrets() throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var http = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree("""
            {"id":"req","type":"http request","url":"https://old.invalid/device","connectTimeout":1200,
             "trustAll":"true","authType":"oauth2","tokenUrl":"https://old.invalid/token","client_id":"","password":""}
            """);
        VisualPanelImport.normalize(VisualNode.HTTP_REQUEST, http);
        assertFalse(http.toString().contains("old.invalid"));
        assertEquals("/device", http.path("path").asText());
        assertEquals("/token", http.path("tokenPath").asText());
        assertEquals("1200ms", http.path("timeout").asText());
        for (var url : java.util.List.of("https://user:secret@host/data", "https://host/path?token=abc", "file:///temp")) {
            var invalid = http.deepCopy().put("url", url);
            assertThrows(VisualFlowException.class, () -> VisualPanelImport.normalize(VisualNode.HTTP_REQUEST, invalid));
        }
        assertThrows(VisualFlowException.class, () -> VisualPanelImport.normalize(VisualNode.HTTP_REQUEST,
            http.deepCopy().put("url", "/data").put("token", "not-importable")));
        var mqtt = json.createObjectNode().put("clientId", "old").put("datatype", "JSON").put("qos", "1");
        VisualPanelImport.normalize(VisualNode.MQTT_IN, mqtt);
        assertEquals("json", mqtt.get("datatype").textValue());
        assertFalse(mqtt.has("clientId"));
        var response = json.createObjectNode();
        response.putObject("headers").put("Content-Type", "application/json").put("X-Site", "demo");
        VisualPanelImport.normalize(VisualNode.HTTP_RESPONSE, response);
        assertEquals("application/json", response.get("contentType").asText());
        assertEquals("{\"X-Site\":\"demo\"}", response.get("headers").asText());
    }

    @Test
    void everyExportedTargetMustBeReboundAndCannotChangeTheSelectedCommand() {
        try (var db = VisualFlowIntegrationTest.context()) {
            var store = db.getBean(VisualFlowStore.class);
            var imports = db.getBean(VisualImports.class);
            var graph = store.parser.read("""
                [{"id":"old","type":"tab"},
                 {"id":"start","type":"inject","z":"old","wires":[["cmd"]]},
                 {"id":"cmd","type":"device-message-sender","operation":"read","z":"old",
                  "resource":"@m:prod:first:read:fan","deviceIds":["secret2"],"wires":[[]]}]
                """);
            var exported = imports.export(graph);
            var text = exported.flows().toString();
            assertFalse(text.contains("first"));
            assertFalse(text.contains("secret2"));
            var preflight = imports.preview("actor", input(exported.flows(), null, null, null)).block(WAIT);
            assertEquals(2, preflight.resources().size());
            assertFalse(preflight.valid());
            var resources = Map.of("node-2", "@m:product:dev1:read:temp", "node-2:0", "@m:product:dev2:write:temp");
            var invalid = imports.preview("actor", input(exported.flows(), resources, null, null)).block(WAIT);
            assertFalse(invalid.valid());
            assertTrue(invalid.errors().stream().anyMatch(issue -> "deviceIds".equals(issue.field())));
        }
    }

    @Test
    void remapsAllReferencesAndRetriesRemainIdempotent() {
        try (var db = VisualFlowIntegrationTest.context()) {
            var store = db.getBean(VisualFlowStore.class);
            var imports = db.getBean(VisualImports.class);
            var graph = store.parser.read("""
                [{"id":"old.site","type":"tab","info":"confidential"},
                 {"id":"schedule.a","type":"schedule-rule","scheduleType":"all"},
                 {"id":"clock","type":"timer","z":"old.site","scheduleRule":"schedule.a","cron":"0 0 0 * * ?","wires":[["switch.a"]]},
                 {"id":"switch.a","type":"switch","z":"old.site","property":"times","rules":[{"t":"gt","v":"1","vt":"num"},{"t":"else"}],"wires":[["high"],["low"]]},
                 {"id":"high","type":"visual-trace","z":"old.site","wires":[]},
                 {"id":"low","type":"visual-trace","z":"old.site","wires":[]}]
                """);
            var preview = imports.preview("actor", input(graph, null, null, null)).block(WAIT);
            assertTrue(preview.valid());
            var request = input(graph, null, preview.digest(), "req1");
            var created = imports.create("actor", request).block(WAIT);
            assertEquals(created, imports.create("actor", request).block(WAIT));
            assertEquals(1, store.drafts.createQuery().count().block(WAIT));
            var row = store.managed(created.id()).block(WAIT);
            assertEquals(RuleInstanceState.disable, row.instance().getState());
            assertEquals(0, row.version());
            var nodes = store.parser.read(row.draft().getContent());
            assertEquals(nodes.get(1).get("id"), nodes.get(2).get("scheduleRule"));
            assertEquals(nodes.get(3).get("id"), nodes.get(2).at("/wires/0/0"));
            assertEquals(nodes.get(4).get("id"), nodes.get(3).at("/wires/0/0"));
            assertEquals(nodes.get(5).get("id"), nodes.get(3).at("/wires/1/0"));
            assertNotEquals("switch.a", nodes.get(3).get("id").textValue());
            assertThrows(BusinessException.class, () -> imports.create("other", request).block(WAIT));
            var changed = input(store.parser.read(graph.toString().replace("0 0 0", "0 0 1")), null, preview.digest(), "req1");
            assertEquals(409, assertThrows(BusinessException.class, () -> imports.create("actor", changed).block(WAIT)).getStatus());
            var exported = imports.export(nodes);
            assertEquals("node-red", exported.format());
            assertFalse(exported.flows().toString().contains("confidential"));
            assertFalse(exported.flows().toString().contains(created.id()));
            assertTrue(imports.preview("actor", input(exported.flows(), null, null, null)).block(WAIT).valid());
            assertNotEquals(created.id(), imports.create("actor", input(graph, null, preview.digest(), "req2")).block(WAIT).id());
            assertEquals(2, store.drafts.createQuery().count().block(WAIT));
        }
    }

    @Test
    void blocksPartialImportsAndBindsPreviewToTheDeviceMapping() throws Exception {
        try (var db = VisualFlowIntegrationTest.context()) {
            var store = db.getBean(VisualFlowStore.class);
            var imports = db.getBean(VisualImports.class);
            var bad = store.parser.read(Files.readString(Path.of("../jetlinks-manager/rule-engine-manager/examples/sample-c-unsupported.json")));
            var report = imports.preview("actor", input(bad, null, null, null)).block(WAIT);
            assertFalse(report.valid());
            assertEquals(4, report.errors().size());
            var mixed = bad.deepCopy();
            mixed.addObject().put("id", "reading").put("type", "device-property")
                .put("z", "check.only").put("source", "source-1").putArray("wires").addArray();
            var incomplete = imports.preview("actor", input(mixed, null, null, null)).block(WAIT);
            assertFalse(incomplete.valid());
            assertEquals(5, incomplete.errors().size());
            assertTrue(incomplete.errors().containsAll(report.errors()));
            assertTrue(incomplete.errors().stream().anyMatch(issue -> "source".equals(issue.field())));
            assertThrows(BusinessException.class, () -> imports.create("actor", input(bad, null, "a".repeat(64), "bad")).block(WAIT));
            var source = store.parser.read("""
                [{"id":"t","type":"tab"},{"id":"raw","type":"device-property","source":"old","z":"t","wires":[[]]}]
                """);
            store.settings.setSources(Map.of("motor", new VisualRuleProperties.Source("pump", "m1", "temp", "温升", "℃")));
            var missing = imports.preview("actor", input(source, null, null, null)).block(WAIT);
            assertFalse(missing.valid());
            assertEquals("motor", missing.resources().get(0).options().get(0).value());
            var mappings = Map.of("raw", "motor");
            var preview = imports.preview("actor", input(source, mappings, null, null)).block(WAIT);
            assertTrue(preview.valid());
            store.settings.setSources(Map.of("motor", new VisualRuleProperties.Source("pump", "m2", "temp", "温升", "℃")));
            var request = input(source, mappings, preview.digest(), "change");
            assertEquals(409, assertThrows(BusinessException.class, () -> imports.create("actor", request).block(WAIT)).getStatus());
            assertEquals(0, store.drafts.createQuery().count().block(WAIT));
            var accepted = imports.preview("actor", input(source, mappings, null, null)).block(WAIT);
            var created = imports.create("actor", input(source, mappings, accepted.digest(), "change")).block(WAIT);
            var exported = imports.export(store.parser.read(store.managed(created.id()).block(WAIT).draft().getContent()));
            assertFalse(exported.flows().toString().contains("motor"));
            assertTrue(exported.flows().get(1).get("source").asText().startsWith("source-"));

            // 本站实际别名可能恰好与导出占位符相同，不能自动选中。
            var property = exported.flows().get(1);
            String placeholder = property.get("source").asText();
            store.settings.setSources(Map.of(placeholder, store.settings.require("motor", "raw")));
            var unbound = imports.preview("actor", input(exported.flows(), null, null, null)).block(WAIT);
            assertFalse(unbound.valid());
            assertEquals("", unbound.resources().get(0).alias());
            var rebound = input(exported.flows(), Map.of(property.get("id").asText(), placeholder), null, null);
            assertTrue(imports.preview("actor", rebound).block(WAIT).valid());
        }
    }

    @Test
    void refusesUnrecognizedExportContractsBeforeCreatingDrafts() throws Exception {
        try (var db = VisualFlowIntegrationTest.context()) {
            var imports = db.getBean(VisualImports.class);
            var graph = VisualFlowStore.JSON.readTree("""
                [{"id":"tab","type":"tab"},{"id":"t","type":"timer","z":"tab","cron":"0 * * * * ?","wires":[[]]}]
                """);
            var bundle = VisualFlowStore.JSON.createObjectNode();
            bundle.set("flows", graph);
            bundle.put("format", "node-red").put("contract", 1);
            var compatible = VisualFlowStore.JSON.treeToValue(bundle, Import.class);
            assertTrue(imports.preview("actor", compatible).block(WAIT).valid());
            for (var key : java.util.List.of("contract", "format")) {
                var changed = bundle.deepCopy();
                if (key.equals("contract")) {
                    changed.put("contract", 99);
                } else {
                    changed.put("format", "different");
                }
                var unknown = VisualFlowStore.JSON.treeToValue(changed, Import.class);
                assertFalse(imports.preview("actor", unknown).block(WAIT).valid());
            }
        }
    }
}
