package org.jetlinks.community.media;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.entity.VideoBindingEntity;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Set;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VideoAnalyticsTest {
    private final VideoMonitor monitor = mock(VideoMonitor.class);
    private final VideoDeviceAdapter devices = mock(VideoDeviceAdapter.class);
    private final ZlmClient zlm = mock(ZlmClient.class);
    private final VideoBinding camera = new VideoBinding("cam", "nvr", "03", "trusted", true, 7);
    private final ObjectMapper mapper = new ObjectMapper();
    private final String token = "x".repeat(32);
    private final Map<String, JsonNode> requests = new ConcurrentHashMap<>();
    private HttpServer server;
    private VideoAnalytics analytics;
    private boolean testEvent;
    private volatile boolean hasPlan = true;

    @BeforeEach
    void setup() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String op = exchange.getRequestURI().getPath();
            assertEquals(token, exchange.getRequestHeaders().getFirst("X-Station-Token"));
            requests.put(op, mapper.readTree(exchange.getRequestBody()));
            var result = switch (op) {
                case "/plans" -> Map.of("plans", hasPlan
                    ? new Object[]{Map.of("deviceId", "cam", "id", "p", "version", 7)} : new Object[0]);
                case "/tick" -> Map.of("events", new Object[]{Map.of("eventId", "evt", "taskId", "p", "test", testEvent)});
                default -> Map.of("id", "trial-1");
            };
            byte[] json = mapper.writeValueAsBytes(result);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, json.length);
            exchange.getResponseBody().write(json);
            exchange.close();
        });
        server.start();
        analytics = new VideoAnalytics(monitor, devices, zlm, mapper, token, server.getAddress().getPort());
        when(monitor.analysisBinding("cam", 7)).thenReturn(Mono.just(camera));
        when(monitor.<JsonNode>analysisStream(eq(camera), any())).thenAnswer(invocation ->
            invocation.<java.util.function.Supplier<Mono<JsonNode>>>getArgument(1).get());
        when(zlm.analysisStream("trusted")).thenReturn(Mono.just("http://localhost/stream.live.mp4"));
    }

    @AfterEach
    void close() {
        server.stop(0);
    }

    @Test
    void sharedStationFileRequiresPrivateRegularFile(@TempDir Path dir) throws Exception {
        var file = dir.resolve("station.token");
        assertEquals("", VideoAnalytics.localToken(file));
        Files.writeString(file, token + System.lineSeparator());
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        assertEquals(token, VideoAnalytics.localToken(file));
        var local = new VideoAnalytics(monitor, devices, zlm, mapper, "", server.getAddress().getPort(), file.toString());
        StepVerifier.create(local.session("detail", "cam", 7, "")).expectNextCount(1).verifyComplete();
        assertTrue(requests.containsKey("/detail"));
        var link = Files.createSymbolicLink(dir.resolve("alias"), file);
        assertEquals("", VideoAnalytics.localToken(link));
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-r-----"));
        assertEquals("", VideoAnalytics.localToken(file));
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        Files.writeString(file, "short");
        assertEquals("", VideoAnalytics.localToken(file));
    }

    @Test
    void restoredPlanStartsAnIdleHybridCameraAndDisablingItReleasesTheStream() {
        var station = new VideoMonitor(devices, zlm, null, true, Duration.ofSeconds(5), 2);
        var source = new VideoBindingEntity();
        source.setId("cam");
        source.setEnabled(true);
        source.setRevision(7L);
        source.setPullMode("hybrid");
        source.setSignal("healthy");
        source.setSourceId("trusted");
        station.install(source);
        when(devices.validate(any())).thenReturn(Mono.empty());
        when(devices.report(any(), anyString(), isNull(), anyLong())).thenReturn(Mono.empty());
        when(devices.reportAnalysis(any(), anyMap())).thenReturn(Mono.empty());
        when(zlm.sources()).thenReturn(Set.of("trusted"));
        when(zlm.ensure("trusted")).thenReturn(Mono.just(true));
        when(zlm.stop("trusted")).thenReturn(Mono.empty());
        var bridge = new VideoAnalytics(station, devices, zlm, mapper, token, server.getAddress().getPort());
        assertEquals("idle", station.view(source).state());
        bridge.scan().block(Duration.ofSeconds(5));
        assertTrue(station.view(source).keepAlive());
        assertTrue(requests.containsKey("/tick"));
        assertTrue(requests.containsKey("/ack"));
        verify(zlm).ensure("trusted");
        bridge.session("disable", "cam", 7, "p").block(Duration.ofSeconds(5));
        hasPlan = false;
        bridge.scan().then(station.scan()).block(Duration.ofSeconds(5));
        assertEquals("idle", station.view(source).state());
        verify(zlm).stop("trusted");
    }

    @Test
    void trialResolvesOnlyTheBoundStreamAndDoesNotRequireNewDeviceMetadata() {
        WebTestClient.bindToController(new VideoAnalyticsController(analytics)).build()
            .post().uri("/media/analytics/cam/trials?version=7")
            .bodyValue(Map.of("algorithm", "v08-video-health", "points", new double[0]))
            .exchange().expectStatus().isOk().expectBody().jsonPath("$.id").isEqualTo("trial-1")
            .jsonPath("$.uri").doesNotExist();
        assertEquals("http://localhost/stream.live.mp4", requests.get("/trial").get("uri").asText());
        assertEquals("03", requests.get("/trial").get("channelId").asText());
        verify(monitor).analysisHeartbeat("cam", 7, "trial-1");
        verifyNoInteractions(devices);
    }

    @Test
    void invalidVersionAndMissingMetadataFailBeforeSubmission() {
        when(monitor.analysisBinding("cam", 6)).thenReturn(Mono.error(new BusinessException("expired")));
        StepVerifier.create(analytics.session("poll", "cam", 6, "trial")).expectError(BusinessException.class).verify();
        when(devices.validateAnalysis(camera, true)).thenReturn(Mono.error(new BusinessException("no meter")));
        StepVerifier.create(analytics.launch("cam", 7, mapper.createObjectNode().put("algorithm", "read-digital"), true))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(new VideoAnalytics(monitor, devices, zlm, mapper, "", 0).scan())
            .expectError(BusinessException.class).verify();
        assertTrue(requests.isEmpty());
    }

    @Test
    void deliveryRequiresNativeAcceptanceAndNeverForwardsTrials() {
        testEvent = true;
        StepVerifier.create(analytics.scan()).verifyComplete();
        verifyNoInteractions(devices);
        assertFalse(requests.containsKey("/ack"));
        testEvent = false;
        when(devices.reportAnalysis(eq(camera), anyMap()))
            .thenReturn(Mono.error(new BusinessException("rejected")), Mono.empty());
        StepVerifier.create(analytics.scan()).verifyComplete();
        assertFalse(requests.containsKey("/ack"));
        StepVerifier.create(analytics.scan()).verifyComplete();
        assertEquals("evt", requests.get("/ack").path("eventId").asText());
        verify(devices, times(2)).reportAnalysis(eq(camera), anyMap());
        verify(monitor, atLeastOnce()).updatePlans(Map.of("cam", 7L));
        verify(monitor, atLeastOnce()).analysisHeartbeat("cam", 7, "p");
    }
}
