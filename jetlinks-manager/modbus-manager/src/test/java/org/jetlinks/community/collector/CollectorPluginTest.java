package org.jetlinks.community.collector;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.exception.NotFoundException;
import org.jetlinks.community.collector.device.CollectorDeviceAdapter;
import org.jetlinks.community.collector.spi.*;
import org.jetlinks.community.collector.spi.DriverDescriptor.Field;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

/** Example external driver: uses symbolic tags, no IP address, unit, registers or endian settings. */
class CollectorPluginTest {
    record Tag(String id, String name, String symbol, Integer interval, String unit, String propertyId)
        implements PointConfig {
        public Kind kind() {
            return Kind.TEXT;
        }
    }

    record Group(String id, String name, String deviceId, int interval, List<Tag> points) implements CollectorConfig {
    }

    record Channel(String id, String name, String source, int requestTimeout, boolean enabled, long version,
                   List<Group> collectors) implements ChannelConfig {
        public String provider() {
            return "TAGS";
        }

        public Channel withVersion(long revision) {
            return new Channel(id, name, source, requestTimeout, enabled, revision, collectors);
        }
    }

    static final class Tags implements CollectorProvider<Channel> {
        final AtomicInteger connections = new AtomicInteger();

        public DriverDescriptor descriptor() {
            return new DriverDescriptor("TAGS", "标签", List.of(Field.text("source", "数据源")),
                                        List.of(), List.of(Field.text("symbol", "标识")));
        }

        public Class<Channel> configType() {
            return Channel.class;
        }

        public void validate(Channel config) {
            if (config.source() == null || config.source().isBlank()) {
                throw new IllegalArgumentException("请指定数据源");
            }
        }

        public CollectorConnection open(Channel config) {
            connections.incrementAndGet();
            return new CollectorConnection() {
                public Flux<List<PointReading>> readBlocks(CollectorConfig group, List<? extends PointConfig> points) {
                    return Flux.defer(() -> Flux.just(points.stream().map(point -> new PointReading(
                        point.id(), null, ((Tag) point).symbol(), System.currentTimeMillis(), "GOOD", null)).toList()));
                }

                public void close() {
                    connections.decrementAndGet();
                }
            };
        }
    }

    private static final String API = "data-collect";
    private final ObjectMapper json = new ObjectMapper();

    private ObjectNode channel() {
        Tag tag = new Tag("a", "型号", "model", null, null, null);
        Group group = new Group("g", "设备组", null, 100, List.of(tag));
        return json.<ObjectNode>valueToTree(new Channel("c", "test", "demo", 2000, false, 0, List.of(group)))
                   .put("provider", "TAGS");
    }

    private AnnotationConfigApplicationContext context() {
        return new AnnotationConfigApplicationContext(ModbusChannelServiceTest.Database.class,
                                                       R2dbcSqlExecutorConfiguration.class, Tags.class);
    }

    @Test
    void differentDriversShareCrudPollingAndTrialsButLegacyApiIsScoped() {
        try (var context = context()) {
            var api = context.getBean(CollectorController.class);
            var driver = context.getBean(Tags.class);
            var devices = context.getBean(CollectorDeviceAdapter.class);
            when(devices.report(any(), any(), anyMap(), anyList())).thenAnswer(call -> Mono.just(call.getArgument(3)));
            assertEquals(List.of("MODBUS_TCP", "TAGS"), api.providers(API).map(DriverDescriptor::id).collectList().block());
            assertThrows(BusinessException.class, () -> api.create(API, Mono.just(channel().put("source", ""))).block());
            assertThrows(BusinessException.class, () -> api.create("modbus", Mono.just(channel())).block());
            var saved = api.create(API, Mono.just(channel())).block();
            assertEquals(0, driver.connections.get());
            assertEquals(saved, api.channels(API).single().block());
            assertEquals(0L, api.channels("modbus").count().block());
            assertThrows(NotFoundException.class, () -> api.delete("modbus", "c", saved.get("version").asLong()).block());
            assertThrows(NotFoundException.class, () -> api.read("modbus", "c", "g", Mono.just(List.of())).blockLast());
            var trial = api.read(API, "c", "g", Mono.just(List.of("a"))).single().block();
            assertEquals("model", trial.value());
            assertEquals(0, driver.connections.get());
            assertEquals(0L, api.diagnostics(API, "c").count().block());
            var running = api.update(API, "c", Mono.just(saved.put("enabled", true))).block();
            var sample = Flux.interval(Duration.ZERO, Duration.ofMillis(10))
                .concatMap(tick -> api.diagnostics(API, "c")).next().block(Duration.ofSeconds(3));
            assertEquals("model", sample.value());
            assertEquals(1, driver.connections.get());
            assertEquals(0L, api.diagnostics("modbus", "c").count().block());
            var other = json.<ObjectNode>valueToTree(ModbusChannelServiceTest.config("c", "temp"))
                            .put("version", running.get("version").asLong());
            assertThrows(BusinessException.class, () -> api.update("modbus", "c", Mono.just(other)).block());
            api.delete(API, "c", running.get("version").asLong()).block();
            assertEquals(0, driver.connections.get());
        }
    }

    @Test
    void oldDatabaseRowsCanBeUpdatedAndMissingDriversNeverFallBackToModbus() {
        try (var context = context()) {
            var api = context.getBean(CollectorController.class);
            var database = DatabaseClient.create(context.getBean(ConnectionFactory.class));
            ObjectNode old = json.valueToTree(ModbusChannelServiceTest.config("old", "temp").withVersion(7));
            var absent = channel().put("provider", "MISSING").put("version", 7);
            var running = channel().put("id", "running").put("enabled", true).put("version", 7);
            var devices = context.getBean(CollectorDeviceAdapter.class);
            when(devices.report(any(), any(), anyMap(), anyList())).thenAnswer(call -> Mono.just(call.getArgument(3)));
            for (var row : List.of(old, absent, running)) {
                database.sql("insert into modbus_channel (id,revision,configuration) values (:id,7,:config)")
                    .bind("id", row.get("id").asText()).bind("config", row.toString()).then().block();
            }
            context.getBean(CollectorChannelService.class).restore();
            assertEquals(3L, api.channels(API).count().block());
            var restored = Flux.interval(Duration.ZERO, Duration.ofMillis(10))
                .concatMap(tick -> api.diagnostics(API, "running")).next().block(Duration.ofSeconds(3));
            assertEquals("model", restored.value());
            assertEquals("MODBUS_TCP", api.channels(API).filter(c -> c.path("id").asText().equals("old"))
                .single().block().get("provider").asText());
            assertEquals(old.toString(), api.channels("modbus").single().block().toString());
            assertThrows(BusinessException.class, () -> api.create(API, Mono.just(old)).block());
            assertThrows(BusinessException.class, () -> api.read(API, "c", "g", Mono.just(List.of())).blockLast());
            var updated = api.update("modbus", "old", Mono.just(old)).block();
            assertFalse(updated.has("provider"));
            assertTrue(updated.get("version").asLong() > 7);
            api.delete(API, "c", 7).block();
        }
    }

    @Test
    void routesExposeDiscriminatedJsonAndLegacyShape() {
        try (var context = context()) {
            var client = WebTestClient.bindToController(context.getBean(CollectorController.class)).build();
            client.get().uri("/data-collect/providers").exchange().expectStatus().isOk()
                .expectBody().jsonPath("$[1].point[0].key").isEqualTo("symbol");
            client.post().uri("/data-collect/channels").bodyValue(channel().put("source", "tag".repeat(4000))).exchange().expectStatus().isOk()
                .expectBody().jsonPath("$.provider").isEqualTo("TAGS");
            client.get().uri("/data-collect/channels").exchange().expectStatus().isOk()
                .expectBody().jsonPath("$[0].source").isEqualTo("tag".repeat(4000));
            client.get().uri("/modbus/channels").exchange().expectStatus().isOk().expectBody().json("[]");
        }
    }

    @Test
    void rejectsFieldsThatWouldOverwriteCommonOrDriverConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new DriverDescriptor("TAGS", "标签",
            List.of(Field.text("provider", "数据源")), List.of(), List.of()));
        assertThrows(IllegalArgumentException.class, () -> new DriverDescriptor("TAGS", "标签",
            List.of(), List.of(), List.of(Field.text("key", "标签"), Field.text("key", "编码"))));
    }

    @Test
    void rejectsDuplicateRegistrations() {
        assertThrows(IllegalStateException.class, () -> new CollectorRegistry(json, List.of(new Tags(), new Tags())));
    }
}
