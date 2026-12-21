package org.jetlinks.community.standalone.visual;

import io.vertx.core.Vertx;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.jetlinks.community.network.DefaultNetworkType;
import org.jetlinks.community.network.mqtt.client.VertxMqttClient;
import org.jetlinks.community.rule.engine.visual.store.VisualConnection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;
import static org.jetlinks.community.standalone.visual.VisualTransportTest.job;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Opt in only with disposable loopback brokers. No workstation connection or platform credentials are used. */
@EnabledIfEnvironmentVariable(named = "JETLINKS_VISUAL_TEST_BROKERS", matches = "loopback")
@Timeout(40)
class VisualBrokerTest {
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final String HOST = "127.0.0.1";
    private final VisualConnections connections = mock(VisualConnections.class);
    private final String name = "visual_" + UUID.randomUUID().toString().replace("-", "");

    private VisualBrokerResources adapter(String kind, int port) {
        var row = new VisualConnection();
        row.setHost(HOST);
        row.setPort(port);
        row.setTls(false);
        when(connections.target(kind, "loop")).thenReturn(Mono.just(new VisualConnections.Target(row, "", "")));
        when(connections.removal("loop")).thenReturn(Mono.never());
        return new VisualBrokerResources(connections);
    }

    @Test
    void mqttRetainedPublicationReachesANewWildcardSubscription() throws Exception {
        var vertx = Vertx.vertx();
        var client = io.vertx.mqtt.MqttClient.create(vertx, new io.vertx.mqtt.MqttClientOptions().setClientId(name));
        var jetlinks = new VertxMqttClient(name);
        jetlinks.setClient(client);
        try {
            client.connect(21883, HOST).toCompletionStage().toCompletableFuture().get(8, TimeUnit.SECONDS);
            var networks = mock(VisualNetworkResources.class, CALLS_REAL_METHODS);
            doReturn(Mono.just(jetlinks)).when(networks).network(DefaultNetworkType.MQTT_CLIENT, "loop");
            var write = job("mqtt", Map.of("topic", name + "/{{deviceId}}", "retain", true, "qos", "1"));
            networks.apply(MQTT_OUT, write, Map.of("value", Map.of("temp", 19), "deviceId", "dev1")).block(WAIT);
            var read = job("mqtt", Map.of("topic", name + "/+", "qos", "1", "datatype", "json"));
            var result = networks.subscribe(MQTT_IN, read).next().block(WAIT);
            assertEquals(name + "/dev1", result.get("topic"));
            assertEquals(Map.of("temp", 19), result.get("value"));
            networks.apply(MQTT_OUT, write, Map.of("value", "", "deviceId", "dev1")).block(WAIT);
        } finally {
            jetlinks.shutdown();
            vertx.close().toCompletionStage().toCompletableFuture().get(8, TimeUnit.SECONDS);
        }
    }

    @Test
    void kafkaBinaryMessageAndPartitionMetadata() throws Exception {
        var broker = adapter("kafka", 29092);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", HOST + ":29092", "default.api.timeout.ms", 8000,
            "request.timeout.ms", 5000))) {
            admin.createTopics(List.of(new NewTopic(name, 1, (short) 1))).all().get(8, TimeUnit.SECONDS);
            try {
                var write = job("kafka", Map.of("topic", name, "key", "{{deviceId}}", "encoding", "hex"));
                var revoked = Sinks.<Void>one();
                when(connections.removal("loop")).thenReturn(revoked.asMono());
                var sent = Sinks.<Void>one();
                Flux<Void> work = Flux.range(0, 5).flatMap(index -> broker.apply(KAFKA_OUT, write,
                    Map.of("deviceId", "dev1", "value", "ff0009")), 2)
                    .then(Mono.fromRunnable(() -> sent.tryEmitEmpty())).thenMany(Flux.never());
                var job = broker.duringJob(KAFKA_OUT, write, work).then().toFuture();
                try {
                    sent.asMono().block(WAIT);
                    assertFalse(job.isDone());
                } finally {
                    revoked.tryEmitEmpty();
                    job.get(8, TimeUnit.SECONDS);
                }
                when(connections.removal("loop")).thenReturn(Mono.never());
                var read = job("kafka", Map.of("topic", name, "group", name, "datatype", "base64"));
                var messages = broker.subscribe(KAFKA_IN, read).take(5).collectList().block(WAIT);
                assertEquals(5, messages.size());
                var result = messages.get(0);
                assertEquals(4L, messages.get(4).get("field_offset"));
                assertEquals("/wAJ", result.get("value"));
                assertEquals("dev1", result.get("field_key"));
                assertEquals(0, result.get("field_partition"));
                assertEquals(0L, result.get("field_offset"));
            } finally {
                admin.deleteTopics(List.of(name)).all().get(8, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void rabbitExclusiveTopicQueueAndPersistentPublishing() throws Exception {
        var broker = adapter("rabbit", 25672);
        var read = job("rabbit", Map.of("exchange", "amq.topic", "routingKey", name + ".*", "datatype", "json"));
        var write = job("rabbit", Map.of("exchange", "amq.topic", "routingKey", name + ".dev1", "persistent", true));
        var receiving = broker.subscribe(RABBIT_IN, read).next().toFuture();
        try {
            for (int i = 0; i < 12 && !receiving.isDone(); i++) {
                Thread.sleep(150);
                broker.apply(RABBIT_OUT, write, Map.of("value", Map.of("temp", 23))).block(WAIT);
            }
            var result = receiving.get(5, TimeUnit.SECONDS);
            assertEquals(name + ".dev1", result.get("topic"));
            assertEquals(Map.of("temp", 23), result.get("payload"));
        } finally {
            receiving.cancel(true);
        }
    }
}
