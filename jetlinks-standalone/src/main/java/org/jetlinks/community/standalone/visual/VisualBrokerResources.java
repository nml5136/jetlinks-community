package org.jetlinks.community.standalone.visual;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;

/** Kafka's poll loop and AMQP client calls always run off Netty threads. No connection data in task configuration. */
@RequiredArgsConstructor
final class VisualBrokerResources implements VisualConnector {
    private final VisualConnections connections;

    public Set<VisualNode> nodes() {
        return Set.of(KAFKA_IN, KAFKA_OUT, RABBIT_IN, RABBIT_OUT);
    }

    private static String quoted(String text) {
        return "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static Properties kafka(VisualConnections.Target target) {
        Properties properties = new Properties();
        var row = target.row();
        properties.put("bootstrap.servers", row.getHost() + ":" + row.getPort());
        properties.put("request.timeout.ms", "5000");
        properties.put("security.protocol", row.getTls() ? "SSL" : "PLAINTEXT");
        if (!target.username().isEmpty()) {
            properties.put("security.protocol", row.getTls() ? "SASL_SSL" : "SASL_PLAINTEXT");
            properties.put("sasl.mechanism", "PLAIN");
            properties.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username="
                + quoted(target.username()) + " password=" + quoted(target.password()) + ";");
        }
        return properties;
    }

    private static Connection rabbit(VisualConnections.Target target) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(target.row().getHost());
        factory.setPort(target.row().getPort());
        factory.setConnectionTimeout(4000);
        factory.setHandshakeTimeout(4000);
        factory.setChannelRpcTimeout(5000);
        factory.setAutomaticRecoveryEnabled(false);
        if (target.row().getTls()) {
            factory.useSslProtocol(javax.net.ssl.SSLContext.getDefault());
            factory.enableHostnameVerification();
        }
        if (!target.username().isEmpty()) {
            factory.setUsername(target.username());
            factory.setPassword(target.password());
        }
        return factory.newConnection("jetlinks-visual");
    }

    private static Flux<Map<String, Object>> kafkaInput(VisualConnections.Target target, String topic, String group,
                                                        Map<String, Object> config) {
        return Flux.<Map<String, Object>>create(sink -> {
            var properties = kafka(target);
            properties.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 16);
            properties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 7000);
            var client = new KafkaConsumer<>(properties, new StringDeserializer(), new ByteArrayDeserializer());
            try {
                client.subscribe(List.of(topic));
                sink.onCancel(client::wakeup);
                while (!sink.isCancelled()) {
                    var batch = client.poll(Duration.ofMillis(500));
                    for (var record : batch) {
                        if (sink.isCancelled()) return;
                        if (record.value() == null) continue;
                        var message = VisualPayload.frame(config, record.value());
                        message.put("field_partition", record.partition());
                        message.put("field_offset", record.offset());
                        if (record.key() != null) message.put("field_key", record.key());
                        sink.next(message);
                    }
                    if (!batch.isEmpty() && !sink.isCancelled()) {
                        // Acknowledge receipt by this input, not delivery of arbitrary downstream actions.
                        client.commitSync(Duration.ofSeconds(5));
                    }
                }
            } catch (RuntimeException error) {
                if (!sink.isCancelled()) sink.error(error);
            } finally {
                // subscribeOn cancellation can interrupt poll. Kafka must leave its group on this same thread.
                boolean interrupted = Thread.interrupted();
                try {
                    client.close(Duration.ofSeconds(2));
                } finally {
                    if (interrupted) Thread.currentThread().interrupt();
                }
            }
        }, FluxSink.OverflowStrategy.ERROR).subscribeOn(Schedulers.boundedElastic());
    }

    private static Flux<Map<String, Object>> rabbitInput(VisualConnections.Target target, Map<String, Object> config) {
        return Flux.usingWhen(Mono.fromCallable(() -> rabbit(target)).subscribeOn(Schedulers.boundedElastic()),
            connection -> Flux.<Map<String, Object>>create(sink -> {
                try {
                    Channel channel = connection.createChannel();
                    String queue;
                    if (config.get("exchange") instanceof String exchange) {
                        channel.exchangeDeclarePassive(exchange);
                        queue = channel.queueDeclare("", false, true, true, null).getQueue();
                        channel.queueBind(queue, exchange, (String) config.get("routingKey"));
                    } else {
                        queue = (String) config.get("queue");
                        channel.queueDeclarePassive(queue);
                    }
                    channel.basicQos(16);
                    channel.addShutdownListener(error -> {
                        if (!sink.isCancelled()) sink.error(new IllegalStateException("队列连接已断开"));
                    });
                    channel.basicConsume(queue, false, (tag, delivery) -> {
                        if (sink.isCancelled()) return;
                        try {
                            var message = VisualPayload.frame(config, delivery.getBody());
                            message.put("topic", config.containsKey("exchange") ? delivery.getEnvelope().getRoutingKey() : queue);
                            sink.next(message);
                            if (!sink.isCancelled()) channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                        } catch (Exception error) {
                            sink.error(error);
                        }
                    }, tag -> sink.error(new IllegalStateException("队列订阅已取消")));
                } catch (Exception error) {
                    sink.error(error);
                }
            }, FluxSink.OverflowStrategy.ERROR),
            connection -> Mono.fromRunnable(() -> connection.abort(1500)).subscribeOn(Schedulers.boundedElastic()));
    }

    @Override
    public Flux<Map<String, Object>> subscribe(VisualNode type, ScheduleJob job) {
        var config = job.getConfiguration();
        String kind = type == KAFKA_IN ? "kafka" : "rabbit";
        String id = VisualRef.parts((String) config.get("resource"), kind, 2, job.getNodeId(), "resource")[1];
        return connections.target(kind, id).flatMapMany(target -> type == KAFKA_IN
            ? kafkaInput(target, (String) config.get("topic"), (String) config.get("group"), config)
            : rabbitInput(target, config)).takeUntilOther(connections.removal(id));
    }

    /** A producer is thread-safe. Its first send is still gated by the live resource/owner checks. */
    private static final class ProducerSession {
        private KafkaProducer<String, byte[]> client;
        private boolean closed;

        private synchronized KafkaProducer<String, byte[]> open(VisualConnections.Target target) {
            if (closed) throw new IllegalStateException("发送任务已结束");
            if (client == null) {
                var options = kafka(target);
                options.put("max.block.ms", 4000);
                options.put("delivery.timeout.ms", 6000);
                options.put("acks", "all");
                client = new KafkaProducer<>(options, new StringSerializer(), new ByteArraySerializer());
            }
            return client;
        }

        Mono<Void> send(VisualConnections.Target target, ProducerRecord<String, byte[]> record) {
            return Mono.<Void>create(sink -> open(target).send(record, (meta, error) -> {
                if (error == null) sink.success();
                else sink.error(error);
            })).subscribeOn(Schedulers.boundedElastic());
        }

        Mono<Void> close() {
            return Mono.<Void>fromRunnable(() -> {
                synchronized (this) {
                    closed = true;
                    if (client != null) client.close(Duration.ofSeconds(2));
                }
            }).subscribeOn(Schedulers.boundedElastic());
        }
    }

    @Override
    public Flux<Void> duringJob(VisualNode type, ScheduleJob job, Flux<Void> execution) {
        if (type != KAFKA_OUT) return execution;
        String id = VisualRef.parts((String) job.getConfiguration().get("resource"), "kafka", 2, job.getNodeId(), "resource")[1];
        return Flux.usingWhen(Mono.fromSupplier(ProducerSession::new),
            session -> execution.contextWrite(context -> context.put(ProducerSession.class, session))
                .takeUntilOther(connections.removal(id)), ProducerSession::close);
    }

    @Override
    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var config = job.getConfiguration();
        String kind = type == KAFKA_OUT ? "kafka" : "rabbit";
        String id = VisualRef.parts((String) config.get("resource"), kind, 2, job.getNodeId(), "resource")[1];
        byte[] value = VisualPayload.encode(config, data);
        if (type == KAFKA_OUT) {
            String key = VisualTransforms.render((String) config.getOrDefault("key", ""), data);
            var record = new ProducerRecord<>((String) config.get("topic"), key.isBlank() ? null : key, value);
            return connections.target(kind, id).flatMap(target -> Mono.deferContextual(context -> {
                ProducerSession session = context.getOrDefault(ProducerSession.class, null);
                if (session != null) return session.send(target, record);
                return Mono.usingWhen(Mono.fromSupplier(ProducerSession::new),
                    one -> one.send(target, record), ProducerSession::close);
            }).thenReturn(data));
        }
        return connections.target(kind, id).flatMap(target -> Mono.fromCallable(() -> {
            try (Connection connection = rabbit(target); Channel channel = connection.createChannel()) {
                String exchange = (String) config.getOrDefault("exchange", "");
                String queue = (String) config.getOrDefault("routingKey", config.get("queue"));
                if (exchange.isEmpty()) channel.queueDeclarePassive(queue);
                else channel.exchangeDeclarePassive(exchange);
                channel.confirmSelect();
                var properties = Boolean.TRUE.equals(config.get("persistent")) ?
                    com.rabbitmq.client.MessageProperties.PERSISTENT_TEXT_PLAIN : null;
                channel.basicPublish(exchange, queue, properties, value);
                channel.waitForConfirmsOrDie(4500);
            }
            return data;
        }).subscribeOn(Schedulers.boundedElastic()));
    }
}
