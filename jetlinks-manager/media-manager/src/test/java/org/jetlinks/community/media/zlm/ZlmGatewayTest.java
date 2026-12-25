package org.jetlinks.community.media.zlm;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Verify gateway-owned aliases against a loopback ZLM HTTP endpoint. */
@Timeout(15)
class ZlmGatewayTest {
    private final String alias = "gw-" + UUID.randomUUID();
    private final List<String> operations = new CopyOnWriteArrayList<>();
    private final AtomicInteger invites = new AtomicInteger();
    private final AtomicInteger byes = new AtomicInteger();
    private volatile Map<String, String> opened;
    private volatile Map<String, String> proxy;
    private volatile boolean online;
    private volatile boolean rejectInvite;
    private ZlmClient media;
    private HttpServer http;

    private final ZlmClient.RtpSession session = new ZlmClient.RtpSession() {
        @Override
        public Mono<Void> invite(int port, String ssrc) {
            return Mono.defer(() -> {
                assertEquals(38002, port);
                assertEquals(opened.get("ssrc"), ssrc);
                assertTrue(ssrc.matches("0[0-9]{9}"));
                invites.incrementAndGet();
                return rejectInvite ? Mono.error(new IllegalStateException("refused")) : Mono.empty();
            });
        }

        @Override
        public Mono<Void> bye() {
            return Mono.fromRunnable(byes::incrementAndGet);
        }
    };

    @BeforeEach
    void setUp() throws IOException {
        http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        http.createContext("/index/api/", this::respond);
        http.start();
        var properties = new ZlmProperties();
        properties.setBaseUrl("http://127.0.0.1:" + http.getAddress().getPort());
        properties.setSecret("test-secret");
        media = new ZlmClient(properties);
    }

    @AfterEach
    void tearDown() {
        http.stop(0);
    }

    @Test
    void gatewaySpecificMediaServiceWorksWithoutStationProperties() {
        var station = new ZlmClient(new ZlmProperties());
        station.attach(alias, "rtsp://localhost/one", null, media).block();
        assertTrue(station.ensure(alias).block());
        assertEquals("rtsp://localhost/one", proxy.get("url"));
        station.detach(alias).block();
        assertFalse(station.managed(alias));
        assertFalse(online);
        assertEquals(1, count("delStreamProxy"));
        station.attach(alias, null, session, media).block();
        assertFalse(station.ensure(alias).block());
        assertEquals(1, invites.get());
        station.stop(alias).block();
        assertEquals(1, byes.get());
        station.detach(alias).block();
    }

    @Test
    void attachesAndReplacesOnvifRtspWithoutPublishingItsCredential() {
        String location = "rtsp://test:example@localhost/video?profile=1&token=2";
        media.attach(alias, location, null).block();
        assertTrue(media.managed(alias));
        assertTrue(media.sources().isEmpty());
        assertTrue(media.ensure(alias).block());
        assertEquals(location, proxy.get("url"));
        media.attach(alias, location, null).block();
        assertTrue(media.ensure(alias).block());
        assertEquals(List.of("getMediaList", "addStreamProxy", "getMediaList", "getMediaList"), operations);
        String replacement = "rtsp://localhost/secondary";
        media.attach(alias, replacement, null).block();
        assertFalse(online);
        assertTrue(media.ensure(alias).block());
        assertEquals(replacement, proxy.get("url"));
        media.detach(alias).block();
        media.detach(alias).block();
        assertFalse(online);
        assertFalse(media.managed(alias));
        assertEquals(2, count("delStreamProxy"));
        assertThrows(IllegalArgumentException.class, () -> media.ensure(alias).block());
    }

    @Test
    void pollingColdStartDoesNotStartASecondProxyOrInvite() {
        media.attach(alias, "rtsp://localhost/one", null).block();
        assertFalse(media.registered(alias).block());
        assertEquals(List.of("getMediaList"), operations);
        assertTrue(media.ensure(alias).block());
        assertTrue(media.registered(alias).block());
        assertEquals(1, count("addStreamProxy"));
        media.attach(alias, null, session).block();
        assertFalse(media.registered(alias).block());
        assertEquals(0, invites.get());
    }

    @Test
    void opensRtpOnceThenChecksRegistrationBeforeReusingTheSession() {
        media.attach(alias, null, session).block();
        assertFalse(media.ensure(alias).block());
        assertEquals(List.of("closeRtpServer", "openRtpServer", "getMediaList"), operations);
        assertEquals("0", opened.get("port"));
        assertEquals("0", opened.get("tcp_mode"));
        assertEquals("__defaultVhost__", opened.get("vhost"));
        assertEquals("jetlinks", opened.get("app"));
        assertNotNull(opened.get("stream_id"));
        assertFalse(opened.containsKey("stream"));
        online = true;
        assertTrue(media.ensure(alias).block());
        assertTrue(media.ensure(alias).block());
        assertEquals(1, count("openRtpServer"));
        assertEquals(1, invites.get());
        media.stop(alias).block();
        media.stop(alias).block();
        assertTrue(media.managed(alias));
        assertEquals(1, byes.get());
        assertEquals(2, count("closeRtpServer"));
        media.detach(alias).block();
        assertFalse(media.managed(alias));
        assertEquals(1, byes.get());
    }

    @Test
    void rejectedInviteReleasesTheAllocatedPortAndAllowsRetry() {
        media.attach(alias, null, session).block();
        rejectInvite = true;
        assertEquals("refused", assertThrows(IllegalStateException.class, () -> media.ensure(alias).block()).getMessage());
        assertEquals(List.of("closeRtpServer", "openRtpServer", "closeRtpServer"), operations);
        assertEquals(1, byes.get());
        rejectInvite = false;
        assertFalse(media.ensure(alias).block());
        assertEquals(2, invites.get());
        media.detach(alias).block();
        assertEquals(2, byes.get());
        assertEquals(4, count("closeRtpServer"));
        assertFalse(media.managed(alias));
    }

    @Test
    void enforcesAliasAndTransportOwnershipBeforeContactingZlm() {
        assertThrows(IllegalArgumentException.class, () -> media.attach("plain", null, session).block());
        assertThrows(IllegalArgumentException.class, () -> media.attach(alias, "http://localhost/", null).block());
        assertThrows(IllegalArgumentException.class, () -> media.attach(alias, "rtsp://localhost/", session).block());
        assertThrows(IllegalArgumentException.class, () -> media.attach(alias, null, null).block());
        assertFalse(media.managed(alias));
        assertTrue(operations.isEmpty());
    }

    private long count(String operation) {
        return operations.stream().filter(operation::equals).count();
    }

    private void respond(HttpExchange exchange) throws IOException {
        try (exchange) {
            String op = exchange.getRequestURI().getPath().substring("/index/api/".length());
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Map<String, String> form = new HashMap<>();
            for (String entry : body.split("&")) {
                String[] pair = entry.split("=", 2);
                form.put(pair[0], URLDecoder.decode(pair[1], StandardCharsets.UTF_8));
            }
            operations.add(op);
            String result = exchange.getRequestURI().getRawQuery() == null && "test-secret".equals(form.get("secret"))
                ? execute(op, form) : "{\"code\":-100}";
            byte[] json = result.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, json.length);
            exchange.getResponseBody().write(json);
        }
    }

    private String execute(String operation, Map<String, String> form) {
        String stream = UUID.nameUUIDFromBytes(alias.getBytes(StandardCharsets.UTF_8)).toString();
        String key = "__defaultVhost__/jetlinks/" + stream;
        String invalid = "{\"code\":-300}";
        switch (operation) {
            case "getMediaList":
                if (!stream.equals(form.get("stream")) || !"fmp4".equals(form.get("schema"))) {
                    return invalid;
                }
                return online ? """
                    {"code":0,"data":[{"vhost":"__defaultVhost__","app":"jetlinks","schema":"fmp4","stream":"%s"}]}
                    """.formatted(stream) : "{\"code\":0}";
            case "addStreamProxy":
                proxy = form;
                online = true;
                return "{\"code\":0,\"data\":{\"key\":\"" + key + "\"}}";
            case "delStreamProxy":
                online = false;
                return key.equals(form.get("key")) ? "{\"code\":0,\"data\":{\"flag\":true}}" : invalid;
            case "openRtpServer":
                opened = form;
                return stream.equals(form.get("stream_id")) ? "{\"code\":0,\"port\":38002}" : invalid;
            case "closeRtpServer":
                online = false;
                return stream.equals(form.get("stream_id")) ? "{\"code\":0,\"hit\":1}" : invalid;
            default:
                return invalid;
        }
    }
}
