package org.jetlinks.community.standalone.visual;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelOption;
import io.netty.channel.socket.DatagramPacket;
import io.netty.handler.codec.LineBasedFrameDecoder;
import lombok.RequiredArgsConstructor;
import org.jetlinks.community.network.DefaultNetworkType;
import org.jetlinks.community.network.http.server.HttpServer;
import org.jetlinks.community.network.http.server.WebSocketExchange;
import org.jetlinks.community.network.tcp.server.TcpServer;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.http.HttpHeaders;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.client.WebsocketClientSpec;
import reactor.netty.tcp.TcpClient;
import reactor.netty.tcp.TcpSslContextSpec;
import reactor.netty.udp.UdpClient;
import reactor.netty.udp.UdpServer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;

/** Fixed destinations. No destination, socket, or credential is obtained from a message. */
@RequiredArgsConstructor
final class VisualSocketResources implements VisualConnector {
    private static final int MAX_BYTES = 4096;
    private final VisualNetworkResources nativeNetworks;
    private final VisualConnections connections;
    private final Set<String> listeners = ConcurrentHashMap.newKeySet();
    private final Map<String, WebSocketExchange> sessions = new ConcurrentHashMap<>();

    public Set<VisualNode> nodes() {
        return Set.of(TCP_IN, TCP_OUT, TCP_REQUEST, UDP_IN, UDP_OUT, WS_IN, WS_OUT);
    }

    private static String id(ScheduleJob job) {
        return job.getConfiguration().get("resource").toString().split(":")[1];
    }

    private static Map<String, Object> frame(ScheduleJob job, ByteBuf body) {
        var config = job.getConfiguration();
        var bytes = io.netty.buffer.ByteBufUtil.getBytes(body);
        if ("auto".equals(config.getOrDefault("datatype", "auto")) && !Boolean.TRUE.equals(config.get("wholemsg"))) {
            bytes = new String(bytes, StandardCharsets.UTF_8).stripTrailing().getBytes(StandardCharsets.UTF_8);
        }
        return VisualPayload.frame(config, bytes);
    }

    private static Mono<Void> close(Connection connection) {
        return Mono.fromRunnable(connection::dispose);
    }

    @Override
    public Flux<Map<String, Object>> subscribe(VisualNode type, ScheduleJob job) {
        String id = id(job);
        if (type == TCP_IN) {
            return nativeNetworks.<TcpServer>network(DefaultNetworkType.TCP_SERVER, id)
                .flatMapMany(server -> server.handleConnection()
                    .flatMap(client -> client.subscribe()
                        .filter(packet -> packet.getPayload().readableBytes() <= MAX_BYTES)
                        .map(packet -> frame(job, packet.getPayload())).onErrorComplete(), 128));
        }
        if (type == UDP_IN) {
            return connections.target("udpbind", id).flatMapMany(target -> Flux.usingWhen(
                UdpServer.create().host(target.row().getHost()).port(target.row().getPort())
                    .option(ChannelOption.RCVBUF_ALLOCATOR, new io.netty.channel.FixedRecvByteBufAllocator(MAX_BYTES + 1)).bind(),
                socket -> socket.inbound().receiveObject().ofType(DatagramPacket.class)
                    .filter(packet -> packet.content().readableBytes() <= MAX_BYTES)
                    .map(packet -> frame(job, packet.content())), VisualSocketResources::close))
                .takeUntilOther(connections.removal(id));
        }
        String path = (String) job.getConfiguration().get("path");
        if ("client".equals(job.getConfiguration().get("mode"))) {
            return connections.target("ws", id).flatMapMany(target ->
                client(target, path).handle((in, out) -> in.aggregateFrames(MAX_BYTES).receive()
                    .filter(body -> body.readableBytes() <= MAX_BYTES).map(body -> frame(job, body))))
                .takeUntilOther(connections.removal(id));
        }
        String endpoint = id + ":" + path;
        return nativeNetworks.<HttpServer>network(DefaultNetworkType.HTTP_SERVER, id).flatMapMany(server -> {
            if (!listeners.add(endpoint)) return Flux.error(new IllegalStateException("WebSocket 路径已被使用"));
            return Flux.defer(() -> server.handleWebsocket(path))
                .flatMap(exchange -> receive(job, exchange), 128)
                .doFinally(signal -> listeners.remove(endpoint));
        });
    }

    private static String key(ScheduleJob job, Object session) {
        return VisualRunRegistry.channel(job) + ":" + job.getConfiguration().get("server") + ":" + session;
    }

    private Flux<Map<String, Object>> receive(ScheduleJob job, WebSocketExchange exchange) {
        String session = UUID.randomUUID().toString();
        String key = key(job, session);
        return Flux.usingWhen(Mono.just(exchange), socket -> {
            sessions.put(key, socket);
            return socket.receive().filter(msg -> msg.getPayload().readableBytes() <= MAX_BYTES)
                .map(msg -> {
                    var data = frame(job, msg.getPayload());
                    data.put("_websocket", session);
                    return data;
                }).onErrorComplete();
        }, socket -> {
            sessions.remove(key, socket);
            return socket.isAlive() ? socket.close().onErrorComplete() : Mono.empty();
        });
    }

    private static HttpClient.WebsocketReceiver<?> client(VisualConnections.Target target, String path) {
        var row = target.row();
        HttpClient http = HttpClient.newConnection().followRedirect(false)
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000);
        if (!target.username().isEmpty()) {
            String auth = HttpHeaders.encodeBasicAuth(target.username(), target.password(), StandardCharsets.UTF_8);
            http = http.headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, "Basic " + auth));
        }
        return http.websocket(WebsocketClientSpec.builder().maxFramePayloadLength(MAX_BYTES).build())
            .uri((row.getTls() ? "wss://" : "ws://") + row.getHost() + ":" + row.getPort() + path);
    }

    @Override
    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        String id = id(job);
        var config = job.getConfiguration();
        byte[] bytes = VisualPayload.encode(config, data);
        if (bytes.length > MAX_BYTES) {
            return Mono.error(new IllegalArgumentException("报文长度超出限制"));
        }
        if (type == UDP_OUT) {
            return connections.target("udp", id).flatMap(target -> Mono.usingWhen(
                UdpClient.create().host(target.row().getHost()).port(target.row().getPort()).connect(),
                socket -> socket.outbound().sendByteArray(Mono.just(bytes)).then().thenReturn(data),
                VisualSocketResources::close));
        }
        if (type == WS_OUT) {
            String value = new String(bytes, StandardCharsets.UTF_8);
            String path = (String) job.getConfiguration().get("path");
            if ("client".equals(job.getConfiguration().get("mode"))) {
                return connections.target("ws", id).flatMap(target ->
                    client(target, path).handle((in, out) -> out.sendString(Mono.just(value)).then()).then().thenReturn(data));
            }
            var socket = sessions.get(key(job, data.get("_websocket")));
            if (socket == null || !socket.isAlive()) return Mono.error(new IllegalStateException("会话已关闭"));
            return socket.send(socket.textMessage(value)).thenReturn(data);
        }
        String suffix = switch (config.getOrDefault("newline", "lf").toString()) {
            case "none" -> "";
            case "crlf" -> "\r\n";
            default -> "\n";
        };
        if (!suffix.isEmpty()) {
            for (byte value : bytes) {
                if (value == '\r' || value == '\n') return Mono.error(new IllegalArgumentException("每次仅支持一行 TCP 数据"));
            }
        }
        byte[] packet = java.util.Arrays.copyOf(bytes, bytes.length + suffix.length());
        System.arraycopy(suffix.getBytes(StandardCharsets.US_ASCII), 0, packet, bytes.length, suffix.length());
        return connections.target("tcp", id).flatMap(target -> {
            var row = target.row();
            TcpClient client = TcpClient.create().host(row.getHost()).port(row.getPort())
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                .doOnConnected(socket -> {
                    if ("count".equals(config.get("out"))) {
                        socket.addHandlerLast(new io.netty.handler.codec.FixedLengthFrameDecoder(Integer.parseInt(config.get("splitc").toString())));
                    } else if (!"chunk".equals(config.get("out"))) {
                        socket.addHandlerLast(new LineBasedFrameDecoder(MAX_BYTES));
                    }
                });
            if (row.getTls()) {
                client = client.secure(spec -> spec.sslContext(TcpSslContextSpec.forClient()).handlerConfigurator(handler -> {
                    var parameters = handler.engine().getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    handler.engine().setSSLParameters(parameters);
                }));
            }
            return Mono.usingWhen(client.connect(), socket -> {
                var send = socket.outbound().sendByteArray(Mono.just(packet)).then();
                if (type == TCP_OUT) return send.thenReturn(data);
                return send.then(socket.inbound().receive().map(body -> frame(job, body))
                    .next().switchIfEmpty(Mono.error(() -> new IllegalStateException("连接关闭，未收到响应")))
                    .timeout(Duration.ofMillis(((Number) config.getOrDefault("timeoutMs", 6000)).longValue())).map(reply -> {
                        if (reply.containsKey("_visualDecodeError")) throw new IllegalArgumentException("TCP 响应格式错误");
                        Map<String, Object> output = new LinkedHashMap<>(data);
                        output.put("value", reply.get("value"));
                        if (config.containsKey("datatype")) output.put("payload", reply.get("payload"));
                        return output;
                    }));
            }, VisualSocketResources::close);
        });
    }
}
