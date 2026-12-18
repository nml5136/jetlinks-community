package org.jetlinks.community.media.zlm;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class ZlmClientTest {
    private static final String SECRET = "sample secret+&";
    private static final String CAMERA = "rtsp://user:pass@camera.example:554/main?channel=1&profile=2";
    private static final String EMPTY = "{\"code\":0}";
    private static final String MEDIA = """
        {"code":0,"data":[{"app":"station","vhost":"__defaultVhost__","stream":"$stream","schema":"fmp4"}]}
        """;
    private static final String ADDED = """
        {"code":0,"data":{"key":"__defaultVhost__/station/$stream"}}
        """;

    private final Queue<Reply> replies = new ConcurrentLinkedQueue<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private String base;
    private ZlmClient client;
    private String stream;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
        base = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
                "media.zlm.base-url", base + "/",
                "media.zlm.secret", SECRET,
                "media.zlm.app", "station",
                "media.zlm.sources.cam-1", CAMERA
            )));
            context.register(ZlmClient.class);
            context.refresh();
            client = context.getBean(ZlmClient.class);
        }
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    @Test
    void onlyConfiguredAliasesCanStartRequests() {
        assertEquals(Set.of("cam-1"), client.sources());
        assertTrue(new ZlmClient(new ZlmProperties()).sources().isEmpty());
        StepVerifier.create(client.ensure(CAMERA)).expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(client.live("../etc")).expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(client.stop("missing")).expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(client.snapshot("missing")).expectError(IllegalArgumentException.class).verify();
        client.ensure("cam-1");
        assertTrue(requests.isEmpty());
    }

    @Test
    void rejectsUnsafeConfigurationWithoutRepeatingItsValues() {
        var settings = new ZlmProperties();
        settings.setBaseUrl(base);
        settings.setSecret(SECRET);
        settings.setSources(Map.of("cam-1", "http://cam.example/video"));
        assertThrows(IllegalArgumentException.class, () -> new ZlmClient(settings));
        settings.setSources(Map.of("cam-1", CAMERA + " invalid"));
        var failure = assertThrows(IllegalArgumentException.class, () -> new ZlmClient(settings));
        assertFalse(failure.getMessage().contains("pass"));
        assertNull(failure.getCause());
        settings.setSources(Map.of("cam-1", CAMERA));
        settings.setBaseUrl("https://user:pass@server.example/api");
        assertThrows(IllegalArgumentException.class, () -> new ZlmClient(settings));
    }

    @Test
    void startsOnceChecksMediaAndReleasesOnlyItsOwnKey() {
        json(EMPTY, ADDED, MEDIA, MEDIA, "{\"code\":0,\"data\":{\"flag\":true}}",
             "{\"code\":0,\"data\":{\"flag\":false}}");
        StepVerifier.create(client.ensure("cam-1")).expectNext(true).verifyComplete();
        StepVerifier.create(client.ensure("cam-1")).expectNext(true).verifyComplete();
        StepVerifier.create(client.stop("cam-1").then(client.stop("cam-1"))).verifyComplete();
        assertEquals(List.of("getMediaList", "addStreamProxy", "getMediaList", "getMediaList",
                             "delStreamProxy", "delStreamProxy"),
                     requests.stream().map(r -> r.uri.substring("/index/api/".length())).toList());
        assertNotEquals("cam-1", stream);
        for (Request request : requests) {
            assertEquals("POST", request.method);
            assertFalse(request.uri.contains("?"));
            assertTrue(request.type.startsWith("application/x-www-form-urlencoded"));
            assertEquals(SECRET, request.form.get("secret"));
            if (request.uri.endsWith("delStreamProxy")) {
                assertEquals("__defaultVhost__/station/" + stream, request.form.get("key"));
            } else {
                assertEquals("__defaultVhost__", request.form.get("vhost"));
                assertEquals("station", request.form.get("app"));
                assertEquals(stream, request.form.get("stream"));
            }
        }
        assertEquals("fmp4", requests.get(0).form.get("schema"));
        assertEquals(CAMERA, requests.get(1).form.get("url"));
        assertEquals("1", requests.get(1).form.get("enable_fmp4"));
    }

    @Test
    void registrationDeterminesPendingDisconnectedAndConcurrentStarts() {
        json(EMPTY, ADDED, EMPTY,
             EMPTY, "{\"code\":-1,\"msg\":\"connection refused\"}", EMPTY,
             EMPTY, "{\"code\":-1,\"msg\":\"This stream already exists\"}", MEDIA);
        StepVerifier.create(client.ensure("cam-1")).expectNext(false).verifyComplete();
        StepVerifier.create(client.ensure("cam-1")).expectNext(false).verifyComplete();
        StepVerifier.create(client.ensure("cam-1")).expectNext(true).verifyComplete();
    }

    @Test
    void rejectsWrongIdentityApiFailureAndMalformedResponseWithoutCredentials() {
        json(MEDIA.replace("station", "another"), MEDIA.replace("__defaultVhost__", "other"),
             MEDIA.replace("\"app\"", "\"originUrl\":\"rtsp://old.example\",\"app\""),
             EMPTY, ADDED.replace("station", "other"),
             EMPTY, "{\"code\":-100,\"msg\":\"" + CAMERA + "\"}",
             "{\"data\":[]}", CAMERA);
        replies.add(new Reply(503, "text/plain", SECRET.getBytes(StandardCharsets.UTF_8)));
        for (int i = 0; i < 8; i++) {
            StepVerifier.create(client.ensure("cam-1"))
                        .expectErrorSatisfies(error -> {
                            assertInstanceOf(IllegalStateException.class, error);
                            assertFalse(error.toString().contains(CAMERA));
                            assertFalse(error.toString().contains(SECRET));
                            assertNull(error.getCause());
                        })
                        .verify();
        }
        json("{\"code\":-1}");
        StepVerifier.create(client.stop("cam-1")).expectError(IllegalStateException.class).verify();
    }

    @Test
    void relaysFmp4AndCapturesOnlyFromTheStationProxy() {
        byte[] jpeg = {(byte) 0xff, (byte) 0xd8, 1, (byte) 0xff, (byte) 0xd9};
        replies.add(new Reply(200, "video/mp4; charset=utf-8", new byte[]{1, 2, 3}));
        replies.add(new Reply(200, "image/jpeg", jpeg));
        json(EMPTY, EMPTY);
        StepVerifier.create(client.live("cam-1").next())
                    .assertNext(buffer -> {
                        try {
                            assertEquals(1, buffer.read());
                        } finally {
                            DataBufferUtils.release(buffer);
                        }
                    })
                    .verifyComplete();
        Request live = requests.get(0);
        assertEquals("GET", live.method);
        assertTrue(live.uri.matches("/station/[a-f0-9-]+\\.live\\.mp4"));
        StepVerifier.create(client.snapshot("cam-1"))
                    .expectNextMatches(bytes -> Arrays.equals(jpeg, bytes))
                    .verifyComplete();
        assertEquals(base + live.uri, requests.get(1).form.get("url"));
        assertEquals(SECRET, requests.get(1).form.get("secret"));
        StepVerifier.create(client.snapshot("cam-1")).expectError(IllegalStateException.class).verify();
        StepVerifier.create(client.live("cam-1")).expectError(IllegalStateException.class).verify();
    }

    @Test
    void previewAndSnapshotUseOnlyTheCurrentGatewayMediaServer() {
        var station = new ZlmClient(new ZlmProperties());
        String id = "gw-" + java.util.UUID.randomUUID();
        station.attach(id, CAMERA, null, client).block();
        byte[] jpeg = {(byte) 0xff, (byte) 0xd8, 1, (byte) 0xff, (byte) 0xd9};
        replies.add(new Reply(200, "video/mp4", new byte[]{1, 2}));
        replies.add(new Reply(200, "image/jpeg", jpeg));
        json(EMPTY);
        StepVerifier.create(station.live(id).next()).assertNext(DataBufferUtils::release).verifyComplete();
        assertArrayEquals(jpeg, station.snapshot(id).block());
        assertEquals(base + requests.get(0).uri, requests.get(1).form.get("url"));
        assertEquals(SECRET, requests.get(1).form.get("secret"));
        var pending = station.snapshot(id);
        station.detach(id).block();
        StepVerifier.create(pending).expectError(IllegalArgumentException.class).verify();
        assertEquals(3, requests.size());
    }

    private void json(String... bodies) {
        for (String body : bodies) {
            replies.add(new Reply(200, "application/json", body.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            Map<String, String> form = new HashMap<>();
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            if (!body.isEmpty()) {
                for (String pair : body.split("&")) {
                    String[] parts = pair.split("=", 2);
                    form.put(parts[0], URLDecoder.decode(parts[1], StandardCharsets.UTF_8));
                }
            }
            if (stream == null) {
                stream = form.get("stream");
            }
            requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                                     exchange.getRequestHeaders().getFirst("Content-Type"), form));
            Reply reply = replies.remove();
            byte[] bytes = reply.body;
            if ("application/json".equals(reply.type) && stream != null) {
                bytes = new String(bytes, StandardCharsets.UTF_8).replace("$stream", stream).getBytes(StandardCharsets.UTF_8);
            }
            exchange.getResponseHeaders().set("Content-Type", reply.type);
            exchange.sendResponseHeaders(reply.status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    private record Request(String method, String uri, String type, Map<String, String> form) {
    }

    private record Reply(int status, String type, byte[] body) {
    }
}
