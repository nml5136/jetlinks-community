package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.simple.SimpleAuthentication;
import org.hswebframework.web.authorization.simple.SimplePermission;
import org.hswebframework.web.authorization.simple.SimpleUser;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpResponse;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AnalyticsTest {
    static final ObjectMapper JSON = new ObjectMapper();
    static final String KEY = "token-only-inside-the-station";
    static final String DIGEST = "5".repeat(64);
    static final String EVENT = "a".repeat(64);
    static final String ROOT = "/media/analytics";
    static final String CAPS = """
        {"version":"4.2.0","sdk":"DeepStream","gpu":["RTX"],"plugins":["nvurisrcbin","nvv4l2decoder","nvstreammux","nvinfer","nvtracker"]}
        """;
    @TempDir Path dir;
    final AnalyticsProperties props = new AnalyticsProperties();
    final AnalyticsClient client = new AnalyticsClient(props);
    final AnalysisChannels channels = mock(AnalysisChannels.class);
    final AnalyticsSources sources = new AnalyticsSources(props, channels, client);
    final AnalyticsOperations ops = new AnalyticsOperations(props, client, sources);
    final AnalyticsController api = new AnalyticsController(client, props, sources, ops, new LabSamples(props), null, null);
    final AtomicInteger requests = new AtomicInteger();
    final AtomicInteger writes = new AtomicInteger();
    HttpServer server;
    String origin;
    String auth;
    String graphBody;
    String answer = CAPS;
    int code = 200;

    static Context identity(Set<String> actions, Set<String> video) {
        var user = new SimpleUser();
        user.setId("human-1");
        var actor = new SimpleAuthentication();
        actor.setUser(user);
        actor.setPermissions(List.of(
            SimplePermission.builder().id("video-analytics").actions(actions).build(),
            SimplePermission.builder().id("video-binding").actions(video).build()));
        return Context.of(Authentication.class, actor);
    }

    static Context viewer() {
        return identity(Set.of("query"), Set.of("query"));
    }

    @BeforeEach
    void begin() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            auth = exchange.getRequestHeaders().getFirst("Authorization");
            String path = exchange.getRequestURI().getPath();
            String response = answer;
            String type = "application/json";
            String body = new String(exchange.getRequestBody().readAllBytes());
            if (path.equals("/v4/validate")) response = "{\"revision\":1,\"digest\":\"" + DIGEST + "\"}";
            if (path.equals("/v4/graphs") && exchange.getRequestMethod().equals("POST")) {
                writes.incrementAndGet();
                graphBody = body;
                response = "{\"revision\":1}";
            }
            if (path.endsWith("/evidence")) {
                type = "image/jpeg";
                response = "jpeg";
            }
            byte[] bytes = response.getBytes();
            exchange.getResponseHeaders().set("Content-Type", type);
            exchange.sendResponseHeaders(code, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        origin = "http://127.0.0.1:" + server.getAddress().getPort();
        when(channels.list()).thenReturn(Flux.empty());
    }

    void enable() throws Exception {
        props.setEndpoint(origin);
        props.getTest().setTokenFile(Files.writeString(dir.resolve("station.token"), KEY + "\n").toString());
        props.getTest().setSamples(List.of(new AnalyticsProperties.Sample("movie", "bench")));
    }

    @AfterEach
    void end() {
        ops.stop();
        server.stop(0);
    }

    @Test
    void optionalRegistrationAndRealScopeChecks() throws Exception {
        ops.start();
        assertFalse(ops.isRunning());
        StepVerifier.create(api.status("test").contextWrite(viewer()))
            .assertNext(info -> assertEquals("UNREGISTERED", info.get("state"))).verifyComplete();
        enable();
        StepVerifier.create(api.status("test").contextWrite(identity(Set.of("query"), Set.of())))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(api.status("test").contextWrite(identity(Set.of(), Set.of("query"))))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(api.stop("live","gate", Mono.just(JSON.createObjectNode())).contextWrite(viewer()))
            .expectError(BusinessException.class).verify();
        assertEquals(0, requests.get());
        var http = WebTestClient.bindToController(api)
            .webFilter((exchange, chain) -> chain.filter(exchange).contextWrite(viewer())).build();
        http.get().uri(ROOT + "/status?space=live").header("X-Access-Token", "station-user")
            .exchange().expectStatus().isOk().expectBody()
            .jsonPath("$.state").isEqualTo("READY").jsonPath("$.space").isEqualTo("test")
            .jsonPath("$.actions.length()").isEqualTo(1)
            .consumeWith(reply -> assertFalse(new String(reply.getResponseBody()).contains(KEY)));
        assertEquals("Bearer " + KEY, auth);
        assertEquals(1, requests.get());
    }

    @Test
    void credentialsDoNotCrossLaboratoryAndProduction() throws Exception {
        enable();
        var copy = Files.writeString(dir.resolve("copy.token"), KEY);
        props.getLive().setTokenFile(copy.toString());
        for (String space : List.of("test", "live")) {
            var state = api.status(space).contextWrite(viewer()).block();
            assertEquals("UNAVAILABLE", state.get("state"));
            assertFalse(state.toString().contains(KEY));
            assertFalse(state.toString().contains(dir.toString()));
        }
        Files.writeString(copy, "another-credential-for-production");
        var identity = JSON.createObjectNode().put("sha256", AnalyticsSources.sha(KEY));
        var actor = identity.putObject("principal").put("tenant", "station").put("role", "admin").put("test", false);
        Path metadata = dir.resolve("station.json");
        JSON.writeValue(metadata.toFile(), identity);
        var editor = identity(Set.of("query", "save"), Set.of("query"));
        StepVerifier.create(api.stop("test", "gate", Mono.just(JSON.createObjectNode().put("expected", 2)))
            .contextWrite(editor)).expectError(BusinessException.class).verify();
        actor.put("test", true);
        identity.put("sha256", "b".repeat(64));
        JSON.writeValue(metadata.toFile(), identity);
        assertEquals("UNAVAILABLE", api.status("test").contextWrite(viewer()).block().get("state"));
        assertEquals(0, requests.get());
        identity.put("sha256", AnalyticsSources.sha(KEY));
        JSON.writeValue(metadata.toFile(), identity);
        assertEquals("READY", api.status("test").contextWrite(viewer()).block().get("state"));
        assertEquals(1, requests.get());
        assertEquals("Bearer " + KEY, auth);
    }

    @Test
    void releasesRequireCurrentMappedSourcesAndPermission() throws Exception {
        enable();
        var payload = JSON.readTree("""
            {"id":"plan","groups":[[{"graph":"door","expected":2}]]}
            """);
        var editor = identity(Set.of("query", "publish", "save"), Set.of("query", "play"));
        var noVideo = identity(Set.of("query", "publish", "save"), Set.of("query"));
        var noPublish = identity(Set.of("query", "save"), Set.of("query", "play"));
        for (var context : List.of(viewer(), noVideo, noPublish)) {
            StepVerifier.create(api.create("test", Mono.just(payload)).contextWrite(context))
                .expectError(BusinessException.class).verify();
        }
        var duplicate = JSON.readTree("""
            {"groups":[[{"graph":"door","expected":1}],[{"graph":"door","expected":2}]]}
            """);
        StepVerifier.create(api.create("test", Mono.just(duplicate)).contextWrite(editor))
            .expectError(BusinessException.class).verify();
        assertEquals(0, requests.get());
        answer = """
            {"graph":"door","test":true,"sources":[{"id":"view","ref":"unknown"}]}
            """;
        StepVerifier.create(api.create("test", Mono.just(payload)).contextWrite(editor))
            .expectError(BusinessException.class).verify();
        assertEquals(1, requests.get());
        answer = answer.replace("unknown", "movie");
        api.create("test", Mono.just(payload)).contextWrite(editor).block();
        assertEquals(3, requests.get());
        answer = "{\"version\":2,\"request\":" + payload + "}";
        var advance = JSON.createObjectNode().put("action", "advance").put("expected", 1);
        StepVerifier.create(api.step("test", "plan", Mono.just(advance)).contextWrite(editor))
            .expectError(BusinessException.class).verify();
        assertEquals(4, requests.get());
        verify(channels, never()).retain(anyString(), anyLong(), anyBoolean());
    }

    @Test
    void staleIncompatibleAndOfflineServiceDoNotBreakStatus() throws Exception {
        enable();
        answer = "{\"version\":\"3.0.0\"}";
        assertEquals("INCOMPATIBLE", api.status("test").contextWrite(viewer()).block().get("state"));
        answer = "{\"version\":\"4.2.0\",\"gpu\":[]}";
        assertEquals("NOT_READY", api.status("test").contextWrite(viewer()).block().get("state"));
        code = 401;
        answer = "{\"detail\":\"" + KEY + "\"}";
        var unavailable = api.status("test").contextWrite(viewer()).block();
        assertEquals("UNAVAILABLE", unavailable.get("state"));
        assertFalse(unavailable.toString().contains(KEY));
        server.stop(0);
        assertEquals("UNAVAILABLE", api.status("test").contextWrite(viewer()).block().get("state"));
    }

    @Test
    void destinationAndRouteAreNotControlledByCaller() throws Exception {
        enable();
        for (var key : List.of("..", "../x", "a/b", "a?x", "a%2fb", "a#b", "你好", "a\nb")) {
            assertThrows(BusinessException.class, () -> api.state("test", key));
        }
        assertThrows(BusinessException.class, () -> api.provenance("test", "graph", "not-an-event"));
        assertThrows(BusinessException.class, () -> api.events("test", "ok", -1, 50, null));
        assertThrows(BusinessException.class, () -> api.events("test", "ok", 0, 600, null));
        StepVerifier.create(api.graphs("bad").contextWrite(viewer())).expectError(BusinessException.class).verify();
        assertEquals(0, requests.get());
        code = 422;
        answer = "{\"detail\":\"rtsp://operator:secret@camera.invalid\"}";
        StepVerifier.create(api.graphs("test").contextWrite(viewer())).expectErrorSatisfies(error -> {
            assertFalse(error.getMessage().contains("operator"));
            assertInstanceOf(BusinessException.class, error);
        }).verify();
    }

    @Test
    void preflightAndPublishedRevisionMustMatch() throws Exception {
        enable();
        var input = (com.fasterxml.jackson.databind.node.ObjectNode) JSON.readTree("""
            {"graph":{"graph":"gate","test":true,"sources":[{"id":"cam","ref":"movie"}]},"expected":0}
            """);
        var editor = identity(Set.of("save","query"),Set.of("query"));
        assertEquals(DIGEST, api.validate("test", Mono.just(input)).contextWrite(editor).block().get("digest").asText());
        input.put("preview", "0".repeat(64));
        StepVerifier.create(api.deploy("test", Mono.just(input)).contextWrite(editor)).expectError(BusinessException.class).verify();
        assertEquals(0, writes.get());
        input.put("preview", DIGEST);
        StepVerifier.create(api.deploy("test", Mono.just(input)).contextWrite(editor))
            .assertNext(result -> assertEquals(1, result.path("revision").asInt())).verifyComplete();
        assertEquals(1, writes.get());
        assertFalse(graphBody.contains("preview"));
        assertFalse(graphBody.contains(KEY));
        StepVerifier.create(api.deploy("live", Mono.just(input)).contextWrite(editor)).expectError(BusinessException.class).verify();
        input.withObject("/graph").put("test", false);
        StepVerifier.create(api.deploy("test", Mono.just(input)).contextWrite(editor)).expectError(BusinessException.class).verify();
        input.withObject("/graph").put("test", true).withArray("sources").removeAll().addObject().put("ref", "other");
        StepVerifier.create(api.deploy("test", Mono.just(input)).contextWrite(editor)).expectError(BusinessException.class).verify();
        assertEquals(1, writes.get());
    }

    @Test
    void importsOnlyStationRelayAndRechecksBinding() throws Exception {
        enable();
        props.getTest().setSourcesDirectory(dir.toString());
        props.setRelays(List.of(new AnalyticsProperties.Relay("http://node", "rtsp://relay:8554")));
        var active = new AnalysisChannels.Channel("cam1", "test", 18, true);
        when(channels.list()).thenReturn(Flux.just(active));
        when(channels.streamRoute("test")).thenReturn(Mono.just(new AnalysisChannels.Route("http://node", "app", "uuid")));
        when(channels.retain("cam1", 18, true)).thenReturn(Mono.empty());
        var camera = api.cameras("test").contextWrite(viewer()).single().block();
        assertFalse(JSON.writeValueAsString(camera).contains("rtsp"));
        var graph = JSON.createObjectNode().put("test",true);
        graph.putArray("sources").addObject().put("ref",camera.ref());
        sources.prepare("test",graph,false,false).block();
        verify(channels, never()).retain(anyString(), anyLong(), anyBoolean());
        StepVerifier.create(sources.prepare("test",graph,true,false)).expectError(BusinessException.class).verify();
        assertEquals("{\"test\":true,\"uri\":\"rtsp://relay:8554/app/uuid\"}", Files.readString(dir.resolve(camera.ref()+".json")));
        sources.prepare("test",graph,true,true).block();
        verify(channels).retain("cam1",18,true);
        StepVerifier.create(AnalyticsSources.write(dir.toString(),camera.ref(),"file:///not-allowed",true))
            .expectError(BusinessException.class).verify();
        props.getTest().setCameras(List.of(new AnalyticsProperties.Camera("cam1", 17, "stale")));
        assertEquals("REBIND", sources.cameras("test").single().block().reason());
        StepVerifier.create(sources.prepare("test", graph, true, true)).expectError(BusinessException.class).verify();
    }

    @Test
    void evidenceIsPrivateTypedAndIndependentlyGranted() throws Exception {
        enable();
        var out = new MockServerHttpResponse();
        StepVerifier.create(api.evidence("test","graph",EVENT,false,out).contextWrite(viewer()))
            .expectError(BusinessException.class).verify();
        assertEquals(0, requests.get());
        var grant = identity(Set.of("query","evidence"), Set.of("query"));
        api.evidence("test","graph",EVENT,false,out).contextWrite(grant).block();
        assertEquals(MediaType.IMAGE_JPEG, out.getHeaders().getContentType());
        assertTrue(out.getHeaders().getCacheControl().contains("no-store"));
        assertEquals("jpeg",out.getBodyAsString().block());
        StepVerifier.create(api.evidence("test","graph",EVENT,true,new MockServerHttpResponse()).contextWrite(grant))
            .expectError(BusinessException.class).verify();
    }

    @Test
    void samplePlaybackRequiresBothGrantsAndNeverFollowsArbitraryFiles() throws Exception {
        enable();
        props.getTest().setSampleDirectory(dir.toString());
        props.getTest().setSourcesDirectory(dir.toString());
        String ref = "sample-" + "a".repeat(32);
        String link = "sample-" + "b".repeat(32);
        var file = Files.writeString(dir.resolve(ref + ".mp4"), "fixture");
        Files.createSymbolicLink(dir.resolve(link + ".mp4"), file);
        var editor = identity(Set.of("query","save","evidence"), Set.of("query"));
        var noEvidence = identity(Set.of("query","save"), Set.of("query"));
        var noSave = identity(Set.of("query","evidence"), Set.of("query"));
        for (var auth : List.of(viewer(), noSave, noEvidence)) {
            StepVerifier.create(api.sampleMedia(ref, new MockServerHttpResponse()).contextWrite(auth))
                .expectError(BusinessException.class).verify();
        }
        for (var wrong : List.of(link, "../station.token", "movie", "sample-" + "f".repeat(32))) {
            StepVerifier.create(api.sampleMedia(wrong, new MockServerHttpResponse()).contextWrite(editor))
                .expectError(BusinessException.class).verify();
        }
        assertEquals(2, api.samples().contextWrite(viewer()).block().size());
        var out = new MockServerHttpResponse();
        api.sampleMedia(ref, out).contextWrite(editor).block();
        assertEquals("video/mp4", out.getHeaders().getContentType().toString());
        assertTrue(out.getHeaders().getCacheControl().contains("no-store"));
        assertEquals("fixture", out.getBodyAsString().block());
    }

    @Test
    void independentAppendOnlyReviewHistoryWithRealRepository() throws Exception {
        try (var ctx = new AnnotationConfigApplicationContext(AnalysisDatabase.class,
            R2dbcSqlExecutorConfiguration.class, AnalysisRecords.class)) {
            var records = ctx.getBean(AnalysisRecords.class);
            var proof = JSON.createObjectNode().put("event_id", EVENT).put("graph", "gate");
            var decision = JSON.createObjectNode().put("verdict", "UNCERTAIN").put("note","夜间反光");
            records.append("test","gate", EVENT, proof, "reviewer",decision).block();
            records.append("test","gate", EVENT, proof, "supervisor",decision.put("verdict","CONFIRMED")).block();
            assertEquals(2, records.history("test","gate",EVENT).count().block());
            assertEquals(0, records.history("live","gate",EVENT).count().block());
            assertEquals(0, records.history("test","west",EVENT).count().block());
            StepVerifier.create(records.append("test","west",EVENT,proof,"reviewer",decision))
                .expectError(BusinessException.class).verify();
        }
    }
}
