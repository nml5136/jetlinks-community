package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.FileSystemResource;
import org.springframework.http.MediaType;
import org.springframework.http.client.MultipartBodyBuilder;
import org.springframework.mock.http.server.reactive.MockServerHttpResponse;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.BodyInserters;
import reactor.core.publisher.Mono;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.jetlinks.community.media.analytics.AnalyticsTest.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Explicit integration target only. Use a disposable V4 lab with CLI init and
 * the panel_fixture built in it. Does not start/stop the external node.
 */
class AnalyticsV4IT {
    @Test
    void uploadAndReplayPreservesMediaTime() throws Exception {
        Path home = Path.of(System.getenv("V4_TEST_DIR")).toRealPath();
        var props = new AnalyticsProperties();
        props.setEndpoint("http://127.0.0.1:" + Integer.parseInt(System.getenv("V4_TEST_PORT")));
        var space = props.getTest();
        space.setTokenFile(home.resolve("access/lab.token").toString());
        space.setSourcesDirectory(home.resolve("sources/lab").toString());
        space.setSampleDirectory(java.nio.file.Files.createDirectories(home.resolve("uploads")).toString());
        var client = new AnalyticsClient(props);
        var editor = identity(Set.of("query", "save", "evidence"), Set.of("query"));
        var sources = new AnalyticsSources(props, new AnalysisDatabase().channels(), client);
        var ops = new AnalyticsOperations(props, client, sources);
        var api = new AnalyticsController(client, props, sources, ops, new LabSamples(props), null, null);
        var http = WebTestClient.bindToController(api)
            .webFilter((exchange, chain) -> chain.filter(exchange).contextWrite(editor))
            .configureClient().responseTimeout(Duration.ofSeconds(90)).build();
        var form = new MultipartBodyBuilder();
        form.part("file", new FileSystemResource(home.resolve("fixtures/calibration.mp4")));
        var res = http.post().uri(ROOT + "/test/samples")
            .contentType(MediaType.MULTIPART_FORM_DATA)
            .body(BodyInserters.fromMultipartData(form.build()))
            .exchange().expectStatus().isOk().expectBody().returnResult();
        String ref = JSON.readTree(res.getResponseBody()).path("ref").asText();
        assertTrue(ref.matches("sample-[a-f0-9]{32}"));
        http.get().uri(ROOT + "/test/samples/" + ref + "/media").exchange().expectStatus().isOk()
            .expectHeader().contentType("video/mp4").expectBody().consumeWith(b -> assertTrue(b.getResponseBody().length > 1000));
        String id = "upload-" + UUID.randomUUID().toString().substring(0, 8);
        var spec = (ObjectNode) JSON.readTree(home.resolve("panel-graph.json").toFile());
        spec.put("graph", id);
        ((ObjectNode)spec.at("/sources/0")).put("ref",ref);
        var body = JSON.createObjectNode().put("expected", 0);
        body.set("graph", spec);
        var preview = api.validate("test", Mono.just(body)).contextWrite(editor).block();
        body.put("preview", preview.path("digest").asText());
        var result = api.deploy("test", Mono.just(body)).contextWrite(editor).block();
        assertEquals(1, result.path("revision").asInt());
        try {
            api.state("test", id).contextWrite(viewer()).repeatWhen(r -> r.delayElements(Duration.ofMillis(200)))
                .filter(s -> "EOS".equals(s.at("/node/state").asText())).next().block(Duration.ofSeconds(40));
            var frames = api.trace(id, 0, 50).contextWrite(editor).block();
            assertEquals(20, frames.size());
            for (int i = 0; i < frames.size(); i++) {
                assertEquals(500 * i, frames.get(i).at("/frame/pts_ms").asInt(-1));
            }
            var records = api.events("test", id, 0, 100, "reading").contextWrite(editor).block().path("items");
            assertEquals(15, records.size());
            int invalid = 0;
            for (var entry : records) {
                long pts = entry.at("/frame/pts_ms").asLong(-1);
                if (pts == 4000 || pts == 3000) {
                    assertFalse(entry.at("/body/valid").asBoolean(true));
                    assertTrue(entry.at("/body/value").isMissingNode());
                    invalid++;
                } else if (entry.path("subject").asText().equals("TI-102")) {
                    assertEquals("-03.2", entry.at("/body/raw").asText());
                } else {
                    assertEquals(pts < 5000 ? 0.8 : 0.4, entry.at("/body/value").asDouble(), 0.02);
                }
            }
            assertEquals(3, invalid);
        } finally {
            api.stop("test", id, Mono.just(JSON.createObjectNode().put("expected",1))).contextWrite(editor).block();
        }
    }

    @Test
    void actualLabThroughCommunity() throws Exception {
        Path home = Path.of(System.getenv("V4_TEST_DIR")).toRealPath();
        int port = Integer.parseInt(System.getenv("V4_TEST_PORT"));
        String id = "bench-" + UUID.randomUUID().toString().substring(0, 10);
        var props = new AnalyticsProperties();
        props.setEndpoint("http://127.0.0.1:" + port);
        props.getTest().setTokenFile(home.resolve("access/lab.token").toString());
        props.getTest().setSamples(List.of(new AnalyticsProperties.Sample("panel-fixture", "仪表")));
        var client = new AnalyticsClient(props);
        var editor = identity(Set.of("query", "save", "review", "evidence"), Set.of("query"));
        try (var ctx = new AnnotationConfigApplicationContext(AnalysisDatabase.class,
                R2dbcSqlExecutorConfiguration.class, AnalysisRecords.class)) {
            var sources = new AnalyticsSources(props, ctx.getBean(AnalysisChannels.class), client);
            var ops = new AnalyticsOperations(props, client, sources);
            var api = new AnalyticsController(client, props, sources, ops, new LabSamples(props), ctx.getBean(AnalysisRecords.class), null);
            assertEquals("READY", api.status("test").contextWrite(viewer()).block().get("state"));
            assertTrue(api.discovery("test").contextWrite(viewer()).block().path("operator_metadata").has("inside"));
            var spec = (ObjectNode) JSON.readTree(home.resolve("panel-graph.json").toFile());
            spec.put("graph", id);
            var body = JSON.createObjectNode().put("expected", 0);
            body.set("graph", spec);
            var preview = api.validate("test", Mono.just(body)).contextWrite(editor).block();
            assertEquals(1, preview.path("revision").asInt());
            body.put("preview", preview.path("digest").asText());
            var result = api.deploy("test", Mono.just(body)).contextWrite(editor).block();
            assertEquals(1, result.path("revision").asInt());
            var finalStatus = api.state("test",id).contextWrite(viewer())
                .repeatWhen(f -> f.delayElements(Duration.ofMillis(200)))
                .filter(s -> "EOS".equals(s.at("/node/state").asText())).next().block(Duration.ofSeconds(40));
            assertTrue(finalStatus.at("/node/metrics/sources/process/nvdec").asBoolean());
            assertEquals(3, api.instruments("test",id).contextWrite(viewer()).block().size());
            var page = api.events("test", id, 0, 100, null).contextWrite(viewer()).block();
            String event = "";
            for (var item : page.get("items")) {
                if (item.path("evidence").asBoolean()) {
                    event = item.path("id").asText();
                    break;
                }
            }
            assertEquals(64,event.length());
            var jpg = new MockServerHttpResponse();
            api.evidence("test",id,event,false,jpg).contextWrite(editor).block();
            assertTrue(jpg.getBody().map(buffer -> {
                int bytes = buffer.readableByteCount();
                org.springframework.core.io.buffer.DataBufferUtils.release(buffer);
                return bytes;
            }).reduce(0,Integer::sum).block() > 1024);
            var input = JSON.createObjectNode().put("verdict","UNCERTAIN").put("note","测试回放");
            var entry = api.decide("test", id, event, Mono.just(input)).contextWrite(editor).block();
            assertEquals("human-1", entry.getReviewer());
            assertEquals(entry.getId(), api.decisions("test",id,event).contextWrite(viewer()).single().block().getId());
            assertEquals("STOPPED",api.stop("test", id, Mono.just(JSON.createObjectNode().put("expected",1)))
                .contextWrite(editor).block().get("state").asText());
        }
    }
}
