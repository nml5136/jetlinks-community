package org.jetlinks.community.collector.device;

import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusChannel;
import org.jetlinks.community.collector.modbus.ModbusCollector;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.jetlinks.core.device.DeviceInfo;
import org.jetlinks.core.device.ProductInfo;
import org.jetlinks.core.message.Message;
import org.jetlinks.core.message.collector.CollectorData;
import org.jetlinks.core.message.collector.ReportCollectorDataMessage;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class ModbusDeviceAdapterTest {
    private final InMemoryDeviceRegistry registry = InMemoryDeviceRegistry.create();
    private final List<Message> messages = new ArrayList<>();
    private final CollectorDeviceAdapter adapter = new CollectorDeviceAdapter(registry, (device, message) -> {
        messages.add(message);
        return Mono.just(true);
    });

    @BeforeEach
    void registerDevice() {
        String metadata = """
            {"properties":[
              {"id":"voltage","name":"电压","valueType":{"type":"double","unit":"volt","max":100}},
              {"id":"count","name":"计数","valueType":{"type":"int"}},
              {"id":"running","name":"运行","valueType":{"type":"boolean"}}
            ]}
            """;
        StepVerifier.create(registry.register(ProductInfo.builder().id("meter").protocol("test").metadata(metadata).build())
                                    .then(registry.register(DeviceInfo.builder().id("device").productId("meter").build()))
                                    .then())
                    .verifyComplete();
    }

    @Test
    void validatesAgainstActivatedDeviceMetadata() {
        StepVerifier.create(adapter.properties("device").filter(p -> p.id().equals("voltage")))
                    .expectNext(new CollectorDeviceAdapter.Property("voltage", "电压", "V", "double"))
                    .verifyComplete();
        StepVerifier.create(adapter.validate(channel("device", point("p", "voltage", "V")))).verifyComplete();
        StepVerifier.create(adapter.validate(channel("device", point("p", "voltage", "mV"))))
                    .expectError(BusinessException.class).verify();
        StepVerifier.create(adapter.validate(channel("device", point("p", "running", null))))
                    .expectError(BusinessException.class).verify();
        StepVerifier.create(adapter.validate(channel("device", point("p", "missing", null))))
                    .expectError(BusinessException.class).verify();
        StepVerifier.create(adapter.validate(channel("inactive", point("p", null, null))))
                    .expectError(BusinessException.class).verify();
    }

    @Test
    void deliversAllSamplesButOnlyGoodMappedProperties() {
        ModbusChannel config = channel("device", voltage(), counter(), point("p3", null, null), coil());
        List<PointReading> readings = List.of(
            new PointReading("p1", "00fd", new BigDecimal("25.3"), 100, "GOOD", null),
            new PointReading("p2", null, null, 220, "TIMEOUT", "timeout"),
            new PointReading("p3", "0001", 1, 230, "GOOD", null),
            new PointReading("coil", "00", 0, 210, "GOOD", null));
        Mono<List<PointReading>> report = report(config, readings);
        assertTrue(messages.isEmpty());
        StepVerifier.create(report).expectNext(readings).verifyComplete();

        assertEquals(2, messages.size());
        ReportCollectorDataMessage samples = assertInstanceOf(ReportCollectorDataMessage.class, messages.get(0));
        assertEquals("device", samples.getDeviceId());
        assertEquals("/modbus/channel/unit", samples.getHeader(ReportCollectorDataMessage.ADDRESS).orElseThrow());
        assertEquals("MODBUS_TCP", samples.getHeader("provider").orElseThrow());
        assertEquals(config.collectors().get(0).unitId(), samples.getHeader("unitId").orElseThrow());
        assertEquals(230, samples.getTimestamp());
        assertEquals(4, samples.getData().size());
        CollectorData first = samples.getData().get(0);
        assertEquals("p1", first.getAddress());
        assertEquals(voltage().function(), ((Map<?, ?>) first.getValue()).get("function"));
        assertEquals(voltage().address(), ((Map<?, ?>) first.getValue()).get("address"));
        assertEquals(voltage().quantity(), ((Map<?, ?>) first.getValue()).get("quantity"));
        assertEquals("00fd", ((Map<?, ?>) first.getValue()).get("raw"));
        assertEquals(new BigDecimal("25.3"), ((Map<?, ?>) first.getValue()).get("value"));
        assertEquals("TIMEOUT", samples.getData().get(1).getState());
        assertNull(((Map<?, ?>) samples.getData().get(1).getValue()).get("value"));

        ReportPropertyMessage properties = assertInstanceOf(ReportPropertyMessage.class, messages.get(1));
        assertEquals("device", properties.getDeviceId());
        assertEquals(210, properties.getTimestamp());
        assertEquals(Map.of("voltage", 25.3d, "running", false), properties.getProperties());
        assertEquals(Map.of("voltage", 100L, "running", 210L), properties.getPropertySourceTimes());
        assertEquals(Map.of("voltage", "GOOD", "running", "GOOD"), properties.getPropertyStates());
        assertEquals(samples.getMessageId(), properties.getHeader("collectorMessageId").orElseThrow());
    }

    @Test
    void isolatesRejectedValuesAndMetadataChanges() {
        ModbusChannel config = channel("device", voltage(), counter(), point("p3", "removed", null), coil());
        List<PointReading> readings = List.of(
            new PointReading("p1", "03e9", new BigDecimal("100.1"), 100, "GOOD", null),
            new PointReading("p2", "ffffffff", 4294967295L, 101, "GOOD", null),
            new PointReading("p3", "0001", 1, 102, "GOOD", null),
            new PointReading("coil", "01", 1, 103, "GOOD", null));
        StepVerifier.create(report(config, readings))
                    .assertNext(results -> {
                        for (int i = 0; i < 3; i++) {
                            assertEquals("REPORT_ERROR", results.get(i).quality());
                            assertNull(results.get(i).value());
                            assertEquals(readings.get(i).raw(), results.get(i).raw());
                        }
                        assertEquals(readings.get(3), results.get(3));
                    }).verifyComplete();
        assertEquals(Map.of("running", true), ((ReportPropertyMessage) messages.get(1)).getProperties());
    }

    @Test
    void rejectsOutOfRangeDataBeforeDisplayRoundingAndPreservesUnroundedValues() {
        ModbusPoint point = new ModbusPoint("p", "电压", "HoldingRegisters", 0, 2, "int32",
                                            "BIG", "BIG", false, null, new BigDecimal("0.001"), null,
                                            null, null, "V", "voltage", null);
        ModbusChannel config = channel("device", point);
        PointReading invalid = new PointReading("p", "000186a1", new BigDecimal("100.001"), 100, "GOOD", null);
        PointReading valid = new PointReading("p", "0001869f", new BigDecimal("99.999"), 101, "GOOD", null);
        StepVerifier.create(report(config, List.of(invalid)))
                    .assertNext(list -> assertEquals("REPORT_ERROR", list.get(0).quality()))
                    .verifyComplete();
        assertEquals(1, messages.size());
        StepVerifier.create(report(config, List.of(valid)))
                    .expectNext(List.of(valid)).verifyComplete();
        assertEquals(Map.of("voltage", 99.999d), ((ReportPropertyMessage) messages.get(2)).getProperties());
    }

    @Test
    void skipsUnboundDevicesAndNeverPublishesAnEmptyPropertyReport() {
        ModbusPoint point = point("p", null, null);
        ModbusChannel unbound = channel(null, point);
        ModbusChannel bound = channel("device", point);
        List<PointReading> readings = List.of(new PointReading("p", null, null, 100, "TIMEOUT", "timeout"));
        StepVerifier.create(adapter.validate(unbound).then(report(unbound, readings)))
                    .expectNext(readings).verifyComplete();
        assertTrue(messages.isEmpty());
        StepVerifier.create(report(bound, readings))
                    .expectNext(readings).verifyComplete();
        assertEquals(1, messages.size());
        assertInstanceOf(ReportCollectorDataMessage.class, messages.get(0));
    }

    @Test
    void propagatesRejectionToPollingOwner() {
        ModbusChannel config = channel("device", point("p", "count", null));
        CollectorDeviceAdapter rejected = new CollectorDeviceAdapter(registry, (device, message) -> Mono.just(false));
        ModbusCollector collector = config.collectors().get(0);
        StepVerifier.create(rejected.report(config, collector, Map.of("p", collector.points().get(0)),
                                            List.of(new PointReading("p", "0001", 1, 100, "GOOD", null))))
                    .expectError(BusinessException.class).verify();
    }

    private Mono<List<PointReading>> report(ModbusChannel channel, List<PointReading> readings) {
        ModbusCollector collector = channel.collectors().get(0);
        Map<String, ModbusPoint> pointsById = collector.points().stream()
            .collect(Collectors.toUnmodifiableMap(ModbusPoint::id, Function.identity()));
        return adapter.report(channel, collector, pointsById, readings);
    }

    private static ModbusChannel channel(String device, ModbusPoint... points) {
        ModbusCollector unit = new ModbusCollector("unit", "设备", 1, device, 3000, List.of(points));
        return new ModbusChannel("channel", "通道", "localhost", 502, 2000, 1, 1000, true, 2, List.of(unit));
    }

    private static ModbusPoint voltage() {
        return new ModbusPoint("p1", "电压", "HoldingRegisters", 0, 1, "int16",
                               "BIG", "BIG", false, null, new BigDecimal("0.1"), 1,
                               null, null, "V", "voltage", null);
    }

    private static ModbusPoint counter() {
        return new ModbusPoint("p2", "计数", "HoldingRegisters", 1, 2, "int32",
                               "BIG", "BIG", true, null, BigDecimal.ONE, null,
                               null, null, null, "count", null);
    }

    private static ModbusPoint point(String id, String property, String unit) {
        return new ModbusPoint(id, id, "HoldingRegisters", 3, 1, "int16",
                               "BIG", "BIG", false, null, BigDecimal.ONE, null,
                               null, null, unit, property, null);
    }

    private static ModbusPoint coil() {
        return new ModbusPoint("coil", "状态", "Coils", 0, 1, "bits",
                               "BIG", "BIG", false, null, BigDecimal.ONE, null,
                               null, null, null, "running", null);
    }
}
