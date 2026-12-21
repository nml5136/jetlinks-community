package org.jetlinks.community.standalone.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.ByteBufUtil;
import org.jetlinks.community.network.DefaultNetworkType;
import org.jetlinks.community.network.mqtt.client.MqttClient;
import org.jetlinks.community.rule.engine.visual.VisualPayload;
import org.jetlinks.community.rule.engine.visual.store.VisualConnection;
import org.jetlinks.core.message.codec.MqttMessage;
import org.jetlinks.core.message.codec.SimpleMqttMessage;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.http.server.HttpServer;
import reactor.netty.tcp.TcpServer;

import java.net.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Exercise real codecs and sockets, with only the approved connection lookup replaced. */
class VisualTransportTest {
    private static final Duration WAIT = Duration.ofSeconds(8);
    private static final String HOST = "127.0.0.1";
    private final VisualConnections connections = mock(VisualConnections.class);

    private void target(String kind, int port) {
        var row = new VisualConnection();
        row.setHost(HOST);
        row.setPort(port);
        row.setTls(false);
        when(connections.target(kind, "loop")).thenReturn(Mono.just(new VisualConnections.Target(row, "client", "test")));
        when(connections.removal("loop")).thenReturn(Mono.never());
    }

    static ScheduleJob job(String kind, Map<String, Object> options) {
        ScheduleJob job = new ScheduleJob();
        job.setNodeId("node");
        var config = new HashMap<>(options);
        config.put("resource", "@" + kind + ":loop");
        job.setConfiguration(config);
        return job;
    }

    @Test
    void httpJsonVariablesQueryHeadersAndSameHostClientCredentials() throws Exception {
        var token = new AtomicReference<String>();
        var body = new AtomicReference<String>();
        var url = new AtomicReference<String>();
        var auth = new AtomicReference<String>();
        var header = new AtomicReference<String>();
        var server = HttpServer.create().host(HOST).port(0).route(routes -> routes
            .post("/token", (in, out) -> in.receive().aggregate().asString().flatMap(raw -> {
                token.set(in.requestHeaders().get("Authorization") + " " + raw);
                return out.header("Content-Type", "application/json")
                    .sendString(Mono.just("{\"access_token\":\"test-token\"}")).then();
            }))
            .post("/data", (in, out) -> in.receive().aggregate().asString().flatMap(raw -> {
                url.set(in.uri());
                auth.set(in.requestHeaders().get("Authorization"));
                header.set(in.requestHeaders().get("X-Local"));
                body.set(raw);
                return out.status(201).sendString(Mono.just("{\"ok\":true}")).then();
            }))
            .get("/redirect", (in, out) -> out.sendRedirect("/never"))
        ).bindNow(WAIT);
        try {
            target("httpclient", server.port());
            var client = new VisualHttpClient(connections);
            var job = job("httpclient", Map.of(
                "method", "POST", "path", "/data", "headers", Map.of("X-Local", "{{deviceId}}"),
                "params", Map.of("arg", "{{payload.q}}"), "send", "template", "ret", "obj",
                "body", "{\"n\":\"{{value}}\",\"txt\":\"{{payload.q}}\"}",
                "authType", "oauth2", "tokenPath", "/token", "scope", "iot.read"));
            String text = "a&b=\"42\"";
            var data = Map.<String, Object>of("deviceId", "sensor", "payload", Map.of("q", text), "value", 7);
            var result = client.apply(HTTP_REQUEST, job, data).block(WAIT);
            assertEquals(201, result.get("statusCode"));
            assertEquals(Map.of("ok", true), result.get("payload"));
            assertEquals("sensor", header.get());
            assertEquals("Bearer test-token", auth.get());
            assertTrue(token.get().startsWith("Basic "));
            assertTrue(token.get().contains("grant_type=client_credentials"));
            assertTrue(token.get().contains("scope=iot.read"));
            assertEquals("/data?arg=a%26b%3D%2242%22", url.get());
            assertEquals(Map.of("n", 7, "txt", text), new ObjectMapper().readValue(body.get(), Map.class));
            assertFalse(result.containsValue("test-token"));

            var form = job("httpclient", Map.of("method", "POST", "path", "/data", "bodyType", "formBody", "authType", "bearer"));
            client.apply(HTTP_REQUEST, form, data).block(WAIT);
            assertTrue(body.get().contains("value=7"));
            assertEquals("Bearer test", auth.get());
            var redirect = job("httpclient", Map.of("method", "GET", "path", "/redirect", "authType", "none"));
            assertEquals(302, client.apply(HTTP_REQUEST, redirect, data).block(WAIT).get("statusCode"));
        } finally {
            server.disposeNow(WAIT);
        }
    }

    @Test
    void tcpFixedLengthFragmentedBinaryAndCrlf() {
        var sent = new AtomicReference<String>();
        var server = TcpServer.create().host(HOST).port(0).handle((in, out) -> in.receive().asString().next()
            .doOnNext(sent::set).thenMany(out.sendByteArray(Flux.just(new byte[]{0}, new byte[]{-1, 7})
                .delayElements(Duration.ofMillis(15)))).then()).bindNow(WAIT);
        try {
            target("tcp", server.port());
            var adapter = new VisualSocketResources(null, connections);
            var request = job("tcp", Map.of("newline", "crlf", "out", "count", "splitc", "3", "datatype", "hex"));
            var reply = adapter.apply(TCP_REQUEST, request, Map.of("value", 10)).block(WAIT);
            assertEquals("10\r\n", sent.get());
            assertEquals("00ff07", reply.get("value"));
            assertEquals(reply.get("value"), reply.get("payload"));
        } finally {
            server.disposeNow(WAIT);
        }
    }

    @Test
    void udpBinaryDatagramAndListenerDoesNotStopOnInvalidJson() throws Exception {
        var adapter = new VisualSocketResources(null, connections);
        InetAddress host = InetAddress.getByName(HOST);
        int port;
        try (var socket = new DatagramSocket(0, host)) {
            port = socket.getLocalPort();
            socket.setSoTimeout(5000);
            target("udp", port);
            var job = job("udp", Map.of("encoding", "base64"));
            adapter.apply(UDP_OUT, job, Map.of("value", "AP8=")).block(WAIT);
            var packet = new DatagramPacket(new byte[8], 8);
            socket.receive(packet);
            assertArrayEquals(new byte[]{0, -1}, Arrays.copyOf(packet.getData(), packet.getLength()));
        }
        target("udpbind", port);
        var events = adapter.subscribe(UDP_IN, job("udpbind", Map.of("datatype", "json"))).take(2).collectList().toFuture();
        try (var socket = new DatagramSocket(0, host)) {
            // Retry the pair until the asynchronous listener has bound the local address.
            for (int i = 0; i < 50 && !events.isDone(); i++) {
                for (String text : List.of("invalid", "{\"v\":2}")) {
                    var bytes = text.getBytes(StandardCharsets.UTF_8);
                    socket.send(new DatagramPacket(bytes, bytes.length, host, port));
                }
                Thread.sleep(40);
            }
            var rows = events.get(2, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(rows.stream().anyMatch(row -> Boolean.TRUE.equals(row.get("_visualDecodeError"))));
            assertTrue(rows.stream().anyMatch(row -> Map.of("v", 2).equals(row.get("value"))));
        } finally {
            events.cancel(true);
        }
    }

    @Test
    void websocketWholeMessageUsesOnlyPublicFields() {
        Sinks.One<String> sent = Sinks.one();
        var server = HttpServer.create().host(HOST).port(0).route(routes -> routes
            .ws("/receive", (in, out) -> out.sendString(Mono.just("{\"value\":24,\"area\":\"room\"}")).then())
            .ws("/send", (in, out) -> in.receive().asString().next().doOnNext(sent::tryEmitValue).then())
        ).bindNow(WAIT);
        try {
            target("ws", server.port());
            var adapter = new VisualSocketResources(null, connections);
            var incoming = job("ws", Map.of("mode", "client", "path", "/receive", "wholemsg", true));
            var data = adapter.subscribe(WS_IN, incoming).next().block(WAIT);
            assertEquals(24, data.get("value"));
            data.put("_httpRequest", "private");
            var outgoing = job("ws", Map.of("mode", "client", "path", "/send", "wholemsg", true));
            adapter.apply(WS_OUT, outgoing, data).block(WAIT);
            var json = sent.asMono().block(WAIT);
            assertTrue(json.contains("\"area\":\"room\""));
            assertFalse(json.contains("private"));
        } finally {
            server.disposeNow(WAIT);
        }
    }

    @Test
    void mqttRetainQosAndWildcardUseTheSelectedClient() {
        var networks = mock(VisualNetworkResources.class, CALLS_REAL_METHODS);
        var mqtt = mock(MqttClient.class);
        doReturn(Mono.just(mqtt)).when(networks).network(DefaultNetworkType.MQTT_CLIENT, "loop");
        var captured = new AtomicReference<MqttMessage>();
        when(mqtt.publish(any(MqttMessage.class))).thenAnswer(call -> {
            captured.set(call.getArgument(0));
            return Mono.empty();
        });
        var publish = job("mqtt", Map.of("topic", "site/{{deviceId}}", "qos", "2", "retain", true, "encoding", "hex"));
        networks.apply(MQTT_OUT, publish, Map.of("deviceId", "d1", "value", "00ff")).block(WAIT);
        var message = captured.get();
        assertEquals("site/d1", message.getTopic());
        assertTrue(message.isRetain());
        assertEquals(2, message.getQosLevel());
        assertArrayEquals(new byte[]{0, -1}, ByteBufUtil.getBytes(message.getPayload()));
        when(mqtt.subscribe(List.of("site/+"), 1)).thenReturn(Flux.just(
            SimpleMqttMessage.builder().topic("another/d1").payload(message.getPayload()).build(), message));
        var read = job("mqtt", Map.of("topic", "site/+", "qos", "1", "datatype", "hex"));
        assertEquals("00ff", networks.subscribe(MQTT_IN, read).single().block(WAIT).get("value"));
        assertFalse(VisualPayload.topicMatches("site/#", "sites/abc"));
        message.getPayload().release();
    }
}
