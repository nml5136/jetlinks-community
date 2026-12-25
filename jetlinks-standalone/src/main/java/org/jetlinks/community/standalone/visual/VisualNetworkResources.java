package org.jetlinks.community.standalone.visual;

import io.netty.buffer.Unpooled;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.Authentication;
import org.jetlinks.community.gateway.DeviceGatewayManager;
import org.jetlinks.community.network.DefaultNetworkType;
import org.jetlinks.community.network.Network;
import org.jetlinks.community.network.NetworkManager;
import org.jetlinks.community.network.http.server.HttpExchange;
import org.jetlinks.community.network.http.server.HttpServer;
import org.jetlinks.community.network.manager.entity.DeviceGatewayEntity;
import org.jetlinks.community.network.manager.entity.NetworkConfigEntity;
import org.jetlinks.community.network.manager.enums.DeviceGatewayState;
import org.jetlinks.community.network.manager.enums.NetworkConfigState;
import org.jetlinks.community.network.manager.service.DeviceGatewayService;
import org.jetlinks.community.network.manager.service.NetworkConfigService;
import org.jetlinks.community.network.mqtt.client.MqttClient;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.core.message.DeviceMessage;
import org.jetlinks.core.message.codec.SimpleMqttMessage;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;
import static org.jetlinks.community.rule.engine.visual.VisualResourceProvider.allow;

/** Reuse the native network components. No new listening ports, no request headers in rule messages. */
@RequiredArgsConstructor
final class VisualNetworkResources implements VisualResourceProvider, VisualConnector {
    private final ObjectProvider<NetworkConfigService> configs;
    private final ObjectProvider<NetworkManager> networks;
    private final ObjectProvider<DeviceGatewayService> gateways;
    private final ObjectProvider<DeviceGatewayManager> gatewayManager;
    private final Set<String> routes = ConcurrentHashMap.newKeySet();
    private final Map<String, Pending> responses = new ConcurrentHashMap<>();
    private final Semaphore capacity = new Semaphore(256);

    private record Pending(HttpExchange exchange, Sinks.One<Void> done) {}

    public Set<String> kinds() {
        return Set.of("mqtt", "httpserver", "gateway", "tcpserver");
    }

    public Set<VisualNode> nodes() {
        return Set.of(HTTP_IN, HTTP_RESPONSE, MQTT_IN, MQTT_OUT, GATEWAY);
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        if ("gateway".equals(query.kind())) {
            allow(auth, "device-gateway", "query");
            allow(auth, "device-instance", "query");
            return query.fetch(gateways.getObject().createQuery().where(DeviceGatewayEntity::getState, DeviceGatewayState.enabled)
                .and().in(DeviceGatewayEntity::getProvider, List.of("mqtt-server-gateway", "mqtt-client-gateway",
                    "tcp-server-gateway", "http-server-gateway", "gb28181-2016", "onvif")))
                .map(row -> new Option(row.getId(), row.getName(), "@gateway:" + row.getId()));
        }
        allow(auth, "network-config", "query");
        allow(auth, "network-config", "save");
        var networkType = switch (query.kind()) {
            case "mqtt" -> DefaultNetworkType.MQTT_CLIENT;
            case "tcpserver" -> DefaultNetworkType.TCP_SERVER;
            default -> DefaultNetworkType.HTTP_SERVER;
        };
        return query.fetch(configs.getObject().createQuery()
            .where(NetworkConfigEntity::getState, NetworkConfigState.enabled)
            .and(NetworkConfigEntity::getType, networkType.getId()))
            .map(row -> new Option(row.getId(), row.getName(), "@" + query.kind() + ":" + row.getId()));
    }

    private static String resource(Map<String, Object> config) {
        return ((String) config.get("resource")).split(":")[1];
    }

    <T extends Network> Mono<T> network(DefaultNetworkType type, String id) {
        // Native clients are returned while Vert.x is still connecting after a cold start.
        return networks.getObject().<T>getNetwork(type, id)
            .flatMap(network -> Mono.defer(() -> Mono.just(network).filter(Network::isAlive))
                .repeatWhenEmpty(50, attempts -> attempts.delayElements(Duration.ofMillis(100))))
            .switchIfEmpty(Mono.error(() -> new IllegalStateException("网络组件未运行")));
    }

    private static Map<String, Object> message(String value) {
        if (value.length() > 4096) throw new IllegalArgumentException("消息过长");
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("timestamp", System.currentTimeMillis());
        data.put("value", VisualTransforms.literal(value));
        return data;
    }

    public Flux<Map<String, Object>> subscribe(VisualNode type, ScheduleJob job) {
        var config = job.getConfiguration();
        String target = resource(config);
        if (type == GATEWAY) {
            return Mono.defer(() -> gatewayManager.getObject().getGateway(target)).filter(gateway -> gateway.isStarted())
                .repeatWhenEmpty((int) Math.max(1, ((Number) config.getOrDefault("timeoutMs", 5000)).longValue() / 100),
                    attempts -> attempts.delayElements(Duration.ofMillis(100)))
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("网关未运行")))
                .flatMapMany(gateway -> gateway.onMessage().ofType(DeviceMessage.class))
                .switchIfEmpty(Flux.error(new IllegalStateException("该网关没有可用的设备消息流")))
                .filter(msg -> !config.containsKey("messageType") || msg.getMessageType().name().equals(config.get("messageType")))
                .map(msg -> {
                    var data = message(msg.getMessageType().name());
                    data.put("timestamp", msg.getTimestamp());
                    data.put("deviceId", msg.getDeviceId());
                    if (msg.getMessageId() != null) data.put("messageId", msg.getMessageId());
                    if (msg instanceof ReportPropertyMessage report && report.getProperties() != null) {
                        report.getProperties().entrySet().stream().limit(32)
                            .filter(entry -> entry.getKey().matches("[A-Za-z][A-Za-z0-9_]{0,31}"))
                            .filter(entry -> entry.getValue() instanceof Number || entry.getValue() instanceof Boolean)
                            .forEach(entry -> data.put("field_" + entry.getKey(), entry.getValue()));
                    }
                    return data;
                });
        }
        if (type == MQTT_IN) {
            String topic = (String) config.get("topic");
            return this.<MqttClient>network(DefaultNetworkType.MQTT_CLIENT, target)
                .flatMapMany(client -> client.subscribe(List.of(topic), Integer.parseInt(config.get("qos").toString())))
                .filter(msg -> VisualPayload.topicMatches(topic, msg.getTopic()) && msg.getPayload().readableBytes() <= 4096)
                .map(msg -> {
                    var data = VisualPayload.frame(config, io.netty.buffer.ByteBufUtil.getBytes(msg.getPayload()));
                    data.put("topic", msg.getTopic());
                    return data;
                });
        }
        String method = (String) config.get("method"), path = (String) config.get("path");
        String route = target + ":" + method + ":" + path;
        return this.<HttpServer>network(DefaultNetworkType.HTTP_SERVER, target).flatMapMany(server -> {
            if (!routes.add(route)) return Flux.error(new IllegalStateException("HTTP 路径已被占用"));
            return Flux.defer(() -> server.handleRequest(method, path))
                .flatMap(exchange -> request(job, exchange), 64)
                .doFinally(ignored -> routes.remove(route));
        });
    }

    private Flux<Map<String, Object>> request(ScheduleJob job, HttpExchange exchange) {
        if (!capacity.tryAcquire()) {
            return exchange.error(HttpStatus.SERVICE_UNAVAILABLE).thenMany(Flux.empty());
        }
        String nonce = UUID.randomUUID().toString();
        String key = VisualRunRegistry.channel(job) + ":" + nonce;
        var pending = new Pending(exchange, Sinks.one());
        responses.put(key, pending);
        return exchange.request().getBody().map(buffer -> {
            if (buffer.readableBytes() > 4096) throw new IllegalArgumentException();
            return io.netty.buffer.ByteBufUtil.getBytes(buffer);
        }).defaultIfEmpty(exchange.request().getQueryParameter((String) job.getConfiguration().getOrDefault("queryKey", "value"))
            .orElse("").getBytes(StandardCharsets.UTF_8))
            .map(body -> {
                var data = VisualPayload.receive(job.getConfiguration(), body);
                data.put("_httpRequest", nonce);
                return data;
            })
            .flux()
            .concatWith(pending.done.asMono().timeout(Duration.ofSeconds(15))
                .onErrorResume(error -> responses.remove(key, pending) && !exchange.isClosed()
                    ? exchange.error(HttpStatus.GATEWAY_TIMEOUT) : Mono.empty()).thenMany(Flux.empty()))
            .onErrorResume(error -> exchange.isClosed() ? Flux.empty()
                : exchange.error(HttpStatus.BAD_REQUEST).onErrorComplete().thenMany(Flux.empty()))
            .doFinally(signal -> {
                responses.remove(key, pending);
                capacity.release();
            });
    }

    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var config = job.getConfiguration();
        if (type == HTTP_RESPONSE) {
            var headers = VisualPayload.render(config, "headers", data);
            var contentType = MediaType.parseMediaType((String) config.getOrDefault("contentType", "text/plain"));
            byte[] value = MediaType.APPLICATION_JSON.equals(contentType) ? VisualPayload.jsonBody(config, data)
                : VisualPayload.encode(config, data);
            String key = VisualRunRegistry.channel(job) + ":" + data.get("_httpRequest");
            Pending request = responses.remove(key);
            if (request == null || request.exchange.isClosed()) {
                return Mono.error(new IllegalStateException("请求已关闭或不是当前流程的请求"));
            }
            return Mono.defer(() -> {
                var response = request.exchange.response().status(Integer.parseInt(config.get("statusCode").toString()))
                    .contentType(contentType);
                headers.forEach(response::header);
                return response.writeAndEnd(Unpooled.wrappedBuffer(value));
            })
                .doFinally(signal -> request.done.tryEmitEmpty()).thenReturn(data);
        }
        String topic = VisualTransforms.render((String) config.get("topic"), data);
        if (!topic.matches("[A-Za-z0-9_./-]{1,160}")) return Mono.error(new IllegalArgumentException("无效的发布主题"));
        byte[] bytes = VisualPayload.encode(config, data);
        return this.<MqttClient>network(DefaultNetworkType.MQTT_CLIENT, resource(config))
            .flatMap(client -> client.publish(SimpleMqttMessage.builder().topic(topic)
                .qosLevel(Integer.parseInt(config.get("qos").toString()))
                .retain(Boolean.TRUE.equals(config.get("retain"))).payload(Unpooled.wrappedBuffer(bytes)).build()))
            .thenReturn(data);
    }
}
