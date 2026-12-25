package org.jetlinks.community.collector;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.EasyormConfiguration;
import org.hswebframework.web.crud.configuration.EntityFactoryConfiguration;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.collector.device.CollectorDeviceAdapter;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusChannel;
import org.jetlinks.community.collector.modbus.ModbusCollector;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ModbusChannelServiceTest {

    @Configuration
    @EnableEasyormRepository("org.jetlinks.community.collector.entity")
    @Import({EntityFactoryConfiguration.class, EasyormConfiguration.class, CollectorChannelService.class,
             CollectorRegistry.class, CollectorController.class, CollectorRuntime.class, ObjectMapper.class})
    static class Database {

        @Bean
        ConnectionFactory connectionFactory() {
            return ConnectionFactories.get("r2dbc:h2:mem:///" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        }

        @Bean
        ReactiveTransactionManager transactionManager(ConnectionFactory factory) {
            return new R2dbcTransactionManager(factory);
        }

        @Bean
        TransactionalOperator transactions(ReactiveTransactionManager manager) {
            return TransactionalOperator.create(manager);
        }

        @Bean
        CollectorDeviceAdapter devices() {
            CollectorDeviceAdapter devices = mock(CollectorDeviceAdapter.class);
            when(devices.validate(any())).thenReturn(Mono.empty());
            return devices;
        }

        @Bean
        CollectorPresence presence() {
            return mock(CollectorPresence.class);
        }
    }

    static ModbusChannel config(String id, String property) {
        var point = new ModbusPoint("pt", "水温", "HoldingRegisters", 0, 1, "int16", "BIG", "BIG",
                                    false, null, new BigDecimal("0.1"), 1, null, null, "℃", property, null);
        var unit = new ModbusCollector("unit", "从站", 1, "meter", 0, List.of(point));
        return new ModbusChannel(id, "通道", "127.0.0.1", 502, 2000, 1, 500, false, 0, List.of(unit));
    }

    @Test
    void versionedReplacementRollsBackTheWholePointTableOnMappingConflict() {
        try (var context = new AnnotationConfigApplicationContext(Database.class, R2dbcSqlExecutorConfiguration.class)) {
            var service = context.getBean(CollectorChannelService.class);
            var api = context.getBean(CollectorController.class);
            var mapper = context.getBean(ObjectMapper.class);
            var a = service.save(null, config("a", "temperature")).block();
            var b = service.save(null, config("b", "water")).block();
            assertEquals(List.of(a, b), api.channels("modbus").map(node -> mapper.convertValue(node, ModbusChannel.class)).collectList().block());

            var collision = config("b", "temperature").withVersion(b.version());
            assertThrows(BusinessException.class, () -> service.save("b", collision).block());
            assertEquals(List.of(a, b), api.channels("modbus").map(node -> mapper.convertValue(node, ModbusChannel.class)).collectList().block());
            assertThrows(BusinessException.class, () -> service.save(null, config("c", "water")).block());
            api.delete("modbus", "a", a.version()).block();
            var updated = service.save("b", collision).block();
            assertTrue(updated.version() > b.version());
            assertEquals(409, assertThrows(BusinessException.class,
                () -> service.save("b", collision).block()).getStatus());
            assertThrows(BusinessException.class, () -> api.delete("modbus", "b", b.version()).block());
            assertEquals(updated, api.channels("modbus").map(node -> mapper.convertValue(node, ModbusChannel.class)).single().block());

            ObjectNode json = mapper.valueToTree(updated);
            ObjectNode point = (ObjectNode) json.at("/collectors/0/points/0");
            point.put("address", 1.5);
            assertEquals(400, assertThrows(BusinessException.class,
                () -> api.update("modbus", "b", Mono.just(json)).block()).getStatus());
            point.remove("address");
            assertThrows(BusinessException.class, () -> api.update("modbus", "b", Mono.just(json)).block());
            point.put("address", 0).put("accessMode", "write");
            assertThrows(BusinessException.class, () -> api.update("modbus", "b", Mono.just(json)).block());
            assertEquals(updated, api.channels("modbus").map(node -> mapper.convertValue(node, ModbusChannel.class)).single().block());
            api.delete("modbus", "b", updated.version()).block();
            assertEquals(0L, service.list().count().block());
        }
    }

    @Test
    void repeatedStationAndRepeatedPropertyAreRejectedBeforePersisting() {
        var config = config("a", "temperature");
        var unit = config.collectors().get(0);
        for (int unitId : List.of(1, 2)) {
            var other = new ModbusCollector("other", "从站", unitId, unit.deviceId(), 1000, unit.points());
            var bad = new ModbusChannel("a", "通道", "localhost", 502, 1200, 1, 0, true, 0, List.of(unit, other));
            assertEquals(400, assertThrows(BusinessException.class,
                () -> {
                    new CollectorRegistry(new ObjectMapper(), List.of()).validate(bad);
                    CollectorConfigurationValidator.validate(bad);
                }).getStatus());
        }
    }

    @Test
    void staleReadingsKeepLastGoodTimeAndRawBytesWithoutPresentingAValue() {
        var sample = new PointReading("temp", "00fd", new BigDecimal("25.3"), 1000, "GOOD", null);
        var good = CollectorDiagnostic.of("unit", sample, 1000L);
        assertEquals("25.3", good.asOf(6000, 5000).value());
        var stale = good.asOf(6001, 5000);
        assertEquals("STALE", stale.quality());
        assertNull(stale.value());
        assertEquals("00fd", stale.raw());
        assertEquals(1000L, stale.lastGoodTime());
    }
}
