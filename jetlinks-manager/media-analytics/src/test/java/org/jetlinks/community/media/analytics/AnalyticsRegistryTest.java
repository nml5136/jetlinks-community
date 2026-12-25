package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import org.hswebframework.web.exception.BusinessException;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AnalyticsRegistryTest {
    private static final String KEY = "isolated-station-test-value-1234567";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ORIGIN = "rtsp://approved:8554";
    @TempDir Path dir;
    HttpServer server;
    AnalyticsProperties props;
    AnalyticsRegistry registry;
    AnalyticsClient client;
    AnalyticsController controller;
    AnalyticsOperations operations;
    AnalyticsSources sources;
    AnalysisChannels channels = mock(AnalysisChannels.class);
    String origin;
    volatile boolean running, busy, restarted, production;
    volatile String upstream, header;
    AtomicInteger calls = new AtomicInteger();

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            calls.incrementAndGet();
            header = exchange.getRequestHeaders().getFirst("Authorization");
            Object data = switch (exchange.getRequestURI().getPath()) {
                case "/healthz" -> JSON.createObjectNode().put("service","aistation-control").put("status","ok").put("version","4.2.0");
                case "/v4/station" -> JSON.readTree("{\"principal\":{\"tenant\":\"lab\",\"test\":" + !production +
                    ",\"role\":\"admin\"}, \"resources\":true,\"restart\":true,\"relays\":[\"" + ORIGIN + "\"]}");
                case "/v4/capabilities" -> JSON.readTree(AnalyticsTest.CAPS);
                case "/v4/station/resources" -> {
                    var dataNode = JSON.createObjectNode().put("instance","active").put("restart",true)
                        .put("busy",busy).put("secret",KEY);
                    dataNode.putArray("gpus").addObject().put("index",0).put("name","QA GPU")
                        .put("utilization",38).put("secret",KEY);
                    yield dataNode;
                }
                case "/v4/station/restart" -> {
                    restarted = true;
                    yield JSON.createObjectNode().put("accepted",true).put("instance","active");
                }
                case "/v4/station/sources" -> {
                    upstream = new String(exchange.getRequestBody().readAllBytes());
                    yield JSON.createObjectNode().put("ref",JSON.readTree(upstream).path("ref").asText());
                }
                case "/v4/graphs" -> JSON.readTree(running ? "[{\"target\":\"RUNNING\"}]" : "[]");
                default -> JSON.createObjectNode();
            };
            var response = JSON.writeValueAsBytes(data);
            exchange.getResponseHeaders().set("Content-Type","application/json");
            exchange.sendResponseHeaders(200,response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        origin = "http://127.0.0.1:" + server.getAddress().getPort();
        when(channels.list()).thenReturn(Flux.just(new AnalysisChannels.Channel("west","source",23,true)));
        when(channels.streamRoute("source")).thenReturn(Mono.just(new AnalysisChannels.Route("http://zlm","live","west-01")));
        when(channels.retain("west",23,true)).thenReturn(Mono.empty());
        initialize();
    }

    void initialize() {
        props = new AnalyticsProperties();
        props.setTrustedEndpoints(List.of(origin));
        props.setRegistryFile(dir.resolve("station.enc").toString());
        props.setKeyFile(dir.resolve("station.key").toString());
        client = new AnalyticsClient(props);
        sources = new AnalyticsSources(props,channels,client);
        operations = new AnalyticsOperations(props,client,sources);
        registry = new AnalyticsRegistry(props,client,sources,operations,new StationProfileStore(props));
        controller = new AnalyticsController(client,props,sources,operations,new LabSamples(props),null,registry);
        StepVerifier.create(props.initialize).verifyComplete();
    }

    @AfterEach
    void end() {
        operations.stop();
        server.stop(0);
    }

    ObjectNode request() {
        return JSON.createObjectNode().put("expected",props.revision()).put("space","test").put("endpoint",origin).put("token",KEY);
    }

    void register() {
        StepVerifier.create(registry.connect(request(),true))
            .assertNext(view -> assertFalse(view.toString().contains(KEY))).verifyComplete();
    }

    @Test
    void testDoesNotChangeStateAndRecoveryUsesEncryptedConfiguration() throws Exception {
        StepVerifier.create(registry.connect(request(),false)).expectNextCount(1).verifyComplete();
        assertFalse(props.configured("test"));
        assertFalse(Files.exists(dir.resolve("station.enc")));
        register();
        assertEquals(1,props.revision());
        assertFalse(Files.readString(dir.resolve("station.enc")).contains(KEY));
        initialize();
        assertTrue(props.configured("test"));
        StepVerifier.create(registry.configuration("test")).assertNext(c -> {
            assertFalse(c.toString().contains(KEY));
            assertEquals("STORED",c.get("credential"));
            assertEquals("lab",c.get("tenant"));
        }).verifyComplete();
        StepVerifier.create(client.probe("test")).expectNextCount(1).verifyComplete();
        assertEquals("Bearer "+KEY,header);
        StepVerifier.create(Mono.defer(() -> registry.connect(request().put("expected",0),true)))
            .expectError(BusinessException.class).verify();
        var changed = request().put("token","another-secure-test-value-12345");
        StepVerifier.create(registry.connect(changed,true)).expectNextCount(1).verifyComplete();
        initialize();
        StepVerifier.create(client.probe("test")).expectNextCount(1).verifyComplete();
        assertEquals("Bearer another-secure-test-value-12345",header);
        Files.delete(dir.resolve("station.key"));
        initialize();
        assertTrue(props.unavailable);
        assertFalse(props.configured("test"));
        assertFalse(Files.exists(dir.resolve("station.key")));
    }

    @Test
    void rejectsUnknownOriginsBadIdentitiesAndInvalidRelayMappings() {
        assertThrows(BusinessException.class,()->registry.connect(request().put("endpoint",origin+"/other"),true));
        assertThrows(BusinessException.class,()->registry.connect(request().put("endpoint","https://unapproved.invalid"),false));
        assertEquals(0,calls.get());
        production=true;
        StepVerifier.create(registry.connect(request(),true)).expectError(BusinessException.class).verify();
        production=false;
        var body=request();
        body.putObject("links").put("1".repeat(32),"rtsp://unapproved");
        StepVerifier.create(registry.connect(body,true)).expectError(BusinessException.class).verify();
        assertFalse(props.configured("test"));
        register();
        production=true;
        StepVerifier.create(registry.connect(request().put("space","live"),true)).expectError(BusinessException.class).verify();
        assertFalse(props.configured("live"));
    }

    @Test
    void firstRegistrationEnablesLeasesAndRemovalIsVersioned() {
        operations.start();
        assertFalse(operations.isRunning());
        register();
        assertTrue(operations.isRunning());
        var removal = request().put("confirm",true);
        running=true;
        StepVerifier.create(registry.remove(removal)).expectError(BusinessException.class).verify();
        assertTrue(props.configured("test"));
        running=false;
        StepVerifier.create(registry.remove(removal)).expectNextCount(1).verifyComplete();
        assertFalse(operations.isRunning());
        initialize();
        assertFalse(props.configured("test"));
        assertEquals(2,props.revision());
    }

    @Test
    void appliesGraphThroughCurrentStationChannelOnly() {
        register();
        var mapping = sources.cameras("test").single().block();
        assertNotNull(mapping);
        assertEquals("REMOTE",mapping.mode());
        var graph=JSON.createObjectNode().put("test",true);
        graph.putArray("sources").addObject().put("ref",mapping.ref());
        StepVerifier.create(sources.prepare("test",graph,false,false)).verifyComplete();
        assertTrue(upstream.contains(ORIGIN) && upstream.contains("west-01"));
        verify(channels,never()).retain(anyString(),anyLong(),anyBoolean());
        StepVerifier.create(sources.prepare("test",graph,true,true)).verifyComplete();
        verify(channels).retain("west",23,true);
        when(channels.list()).thenReturn(Flux.just(new AnalysisChannels.Channel("west","source",24,true)));
        StepVerifier.create(sources.prepare("test",graph,true,true)).expectError(BusinessException.class).verify();
    }

    @Test
    void manualDiscoveryRequiresPrivateTlsOrOperatorApprovalAndDoesNotSendCredentials() {
        for (var uri : List.of("https://10.1.2.3", "https://192.168.1.210:8443", "https://172.31.0.7:443")) {
            assertTrue(AnalyticsRegistry.privateHttps(uri));
        }
        for (var uri : List.of("https://172.32.0.1", "https://10.0.0.1:22", "https://192.168.0.1/test",
            "https://10.16.0.099", "https://10.256.0.1", "https://10.0.0.1@external",
            "http://10.0.0.1", "https://127.0.0.1", "https://169.254.169.254", "https://10.0.0.1.invalid")) {
            assertThrows(BusinessException.class, () -> registry.probe(uri));
        }
        props.setPrivateHttps(false);
        assertThrows(BusinessException.class, () -> registry.probe("https://10.0.0.1"));
        assertEquals(0,calls.get());
        StepVerifier.create(controller.probe(Mono.just(request())).contextWrite(AnalyticsTest.viewer()))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(registry.probe(origin + "/")).assertNext(row -> assertEquals(true,row.get("compatible")))
            .verifyComplete();
        assertEquals(1,calls.get());
        assertNull(header);
    }

    @Test
    void aSecondVideoServerNeverInheritsTheFirstRelay() {
        register();
        when(channels.list()).thenReturn(Flux.just(new AnalysisChannels.Channel("west","source",23,true),
            new AnalysisChannels.Channel("east","source2",1,true)));
        when(channels.streamRoute("source2")).thenReturn(Mono.just(new AnalysisChannels.Route("http://east","live","east-01")));
        StepVerifier.create(sources.cameras("test")).assertNext(camera -> assertEquals("REMOTE",camera.mode()))
            .assertNext(camera -> assertEquals("NO_RELAY",camera.reason())).verifyComplete();
        StepVerifier.create(registry.connect(request(),true)).expectError(BusinessException.class).verify();
        var row = request();
        row.putObject("links").put(AnalyticsSources.serverKey("http://zlm"), ORIGIN)
            .put(AnalyticsSources.serverKey("http://east"), ORIGIN);
        StepVerifier.create(registry.connect(row,true)).expectNextCount(1).verifyComplete();
        StepVerifier.create(sources.cameras("test").filter(c -> c.ref()!=null)).expectNextCount(2).verifyComplete();
    }

    @Test
    void camerasCanBeAddedAfterRegistrationAndStaleLinksAreRejected() {
        when(channels.list()).thenReturn(Flux.empty());
        var stale = request();
        stale.putObject("links").put("1".repeat(32),ORIGIN);
        StepVerifier.create(registry.connect(stale,true)).expectError(BusinessException.class).verify();
        register();
        when(channels.list()).thenReturn(Flux.just(new AnalysisChannels.Channel("west","source",23,true)));
        StepVerifier.create(sources.cameras("test")).assertNext(camera -> assertEquals("REMOTE",camera.mode()))
            .verifyComplete();
    }

    @Test
    void operatorAndConfigurationPermissionsAreIndependent() {
        var view=AnalyticsTest.viewer();
        var config=AnalyticsTest.identity(Set.of("query","configure"),Set.of("query"));
        var operator=AnalyticsTest.identity(Set.of("query","operate"),Set.of("query"));
        StepVerifier.create(controller.configure(Mono.just(request())).contextWrite(view)).expectError(BusinessException.class).verify();
        StepVerifier.create(controller.configuration("test").contextWrite(operator)).expectError(BusinessException.class).verify();
        assertEquals(0,calls.get());
        StepVerifier.create(controller.configure(Mono.just(request())).contextWrite(config)).expectNextCount(1).verifyComplete();
        StepVerifier.create(controller.resources("test").contextWrite(view))
            .assertNext(result -> {
                assertFalse(result.path("restart").asBoolean());
                assertEquals(38,result.path("gpus").get(0).path("utilization").asInt());
                assertFalse(result.toString().contains(KEY));
            }).verifyComplete();
        var body = request().put("confirm",true).put("instance","active");
        StepVerifier.create(controller.restart("test",Mono.just(body)).contextWrite(config)).expectError(BusinessException.class).verify();
        busy=true;
        StepVerifier.create(controller.restart("test",Mono.just(body)).contextWrite(operator)).expectError(BusinessException.class).verify();
        busy=false;
        StepVerifier.create(controller.restart("test",Mono.just(body.deepCopy().put("instance","stale"))).contextWrite(operator))
            .expectError(BusinessException.class).verify();
        assertFalse(restarted);
        StepVerifier.create(controller.restart("test",Mono.just(body)).contextWrite(operator)).expectNextCount(1).verifyComplete();
        assertTrue(restarted);
    }
}
