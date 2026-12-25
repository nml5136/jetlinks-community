package org.jetlinks.community.media.device;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.VideoBinding;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceInfo;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.core.device.DeviceStateInfo;
import org.jetlinks.core.device.ProductInfo;
import org.jetlinks.core.device.StandaloneDeviceMessageBroker;
import org.jetlinks.core.message.ChildDeviceMessage;
import org.jetlinks.core.message.DeviceMessage;
import org.jetlinks.core.message.Headers;
import org.jetlinks.core.message.Message;
import org.jetlinks.core.message.event.EventMessage;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.core.metadata.PropertyMetadata;
import org.jetlinks.core.metadata.types.ObjectType;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.jetlinks.supports.test.MockProtocolSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class VideoDeviceAdapterTest {
    private final StandaloneDeviceMessageBroker broker = new StandaloneDeviceMessageBroker();
    private final InMemoryDeviceRegistry registry = new InMemoryDeviceRegistry(new MockProtocolSupport(), broker);
    private final List<Message> messages = new ArrayList<>();
    private final VideoDeviceAdapter adapter = new VideoDeviceAdapter(registry, (device, message) -> {
        assertEquals(device.getDeviceId(), assertInstanceOf(DeviceMessage.class, message).getDeviceId());
        messages.add(message);
        return Mono.just(true);
    }, new ObjectMapper());
    private final VideoBinding cam3 = new VideoBinding("cam-03", "nvr-1", "03", "source-3", true, 1);
    private final VideoBinding cam4 = new VideoBinding("cam-04", "nvr-1", "04", "source-4", true, 2);
    private final VideoBinding ipc = new VideoBinding("ipc", null, null, "source-5", true, 3);

    @BeforeEach
    void register() {
        StepVerifier.create(product("camera", "device")
            .then(product("child", "childrenDevice"))
            .then(product("nvr", "gateway"))
            .then(device("ipc", "camera", null))
            .then(device("nvr-1", "nvr", null))
            .then(device("cam-03", "child", "nvr-1"))
            .then(device("cam-04", "child", "nvr-1"))
            .then()).verifyComplete();
    }

    private Mono<Void> product(String model, String type) {
        ProductInfo info = ProductInfo.builder().id(model).protocol("test")
                                      .metadata(adapter.template(model).toString()).build();
        return registry.register(info.addConfig(DeviceConfigKey.deviceType, type)).then();
    }

    private Mono<DeviceOperator> device(String id, String product, String parent) {
        DeviceInfo info = DeviceInfo.builder().id(id).productId(product).build();
        if (parent != null) {
            info.addConfig(DeviceConfigKey.parentGatewayId, parent);
        }
        return registry.register(info);
    }

    @Test
    void reportsEachChannelOnceThroughItsGatewayAndRecoversOnlyThatCamera() {
        Mono<Void> report = adapter.report(cam3, "lost", "videoLost", 100)
            .then(adapter.report(cam4, "lost", "videoLost", 100))
            .then(adapter.report(cam3, "healthy", "videoRestored", 200));
        assertTrue(messages.isEmpty());
        StepVerifier.create(report).verifyComplete();
        assertEquals(6, messages.size());
        assertEquals(6, messages.stream().map(Message::getMessageId).distinct().count());
        for (int i = 0; i < messages.size(); i++) {
            VideoBinding selected = i == 2 || i == 3 ? cam4 : cam3;
            ChildDeviceMessage envelope = assertInstanceOf(ChildDeviceMessage.class, messages.get(i));
            assertEquals("nvr-1", envelope.getDeviceId());
            assertEquals(selected.deviceId(), envelope.getChildDeviceId());
            DeviceMessage inner = assertInstanceOf(DeviceMessage.class, envelope.getChildDeviceMessage());
            assertEquals(selected.deviceId(), inner.getDeviceId());
            assertEquals(i < 4 ? 100L : 200L, inner.getTimestamp());
            assertEquals(inner.getTimestamp(), envelope.getTimestamp());
            assertTrue(inner.getHeaderOrDefault(Headers.ignoreSession));
            assertTrue(envelope.getHeaderOrDefault(Headers.ignoreSession));
            assertEquals(selected.channelId(), inner.getHeader("channelId").orElseThrow());
            assertEquals(selected.version(), inner.getHeader("bindingVersion").orElseThrow());
            if (i % 2 == 0) {
                ReportPropertyMessage property = assertInstanceOf(ReportPropertyMessage.class, inner);
                assertEquals(Map.of("streamState", i < 4 ? "lost" : "healthy"), property.getProperties());
            } else {
                EventMessage event = assertInstanceOf(EventMessage.class, inner);
                assertEquals(i < 4 ? "videoLost" : "videoRestored", event.getEvent());
                assertEquals(messages.get(i - 1).getMessageId(), event.getHeader("sourceMessageId").orElseThrow());
                assertPayload(selected, event);
            }
        }
        StepVerifier.create(registry.getDevice("cam-03").flatMap(DeviceOperator::getState))
                    .expectNext(DeviceState.unknown).verifyComplete();
    }

    private void assertPayload(VideoBinding binding, EventMessage event) {
        Map<?, ?> fields = assertInstanceOf(Map.class, event.getData());
        assertEquals(binding.sourceId(), fields.get("source"));
        assertEquals(binding.channelId(), fields.get("channelId"));
        assertEquals(event.getTimestamp(), fields.get("occurredAt"));
        assertFalse(fields.get("reason").toString().isBlank());
        StepVerifier.create(registry.getDevice(binding.deviceId()).flatMap(DeviceOperator::getMetadata))
            .assertNext(metadata -> {
                var model = assertInstanceOf(ObjectType.class, metadata.getEventOrNull(event.getEvent()).getType());
                assertEquals(fields.keySet(), model.getProperties().stream()
                                                  .map(PropertyMetadata::getId).collect(Collectors.toSet()));
                assertTrue(model.validate(fields).isSuccess());
                assertTrue(metadata.getFunctions().isEmpty());
            }).verifyComplete();
    }

    @Test
    void directCameraHasNoWrapperAndNoLossEventOnIdleOrUnknown() {
        StepVerifier.create(adapter.report(ipc, "unknown", null, 1)
            .then(adapter.report(ipc, "idle", null, 2))
            .then(adapter.report(ipc, "lost", "videoLost", 3))).verifyComplete();
        assertEquals(4, messages.size());
        var unknown = assertInstanceOf(ReportPropertyMessage.class, messages.get(0));
        assertEquals("UNKNOWN", unknown.getPropertyStates().get("streamState"));
        assertInstanceOf(ReportPropertyMessage.class, messages.get(1));
        assertInstanceOf(ReportPropertyMessage.class, messages.get(2));
        var event = assertInstanceOf(EventMessage.class, messages.get(3));
        assertEquals(ipc.deviceId(), event.getDeviceId());
        assertPayload(ipc, event);
        assertThrows(BusinessException.class, () -> adapter.template("../camera"));
        StepVerifier.create(registry.getDevice("nvr-1").flatMap(DeviceOperator::getMetadata))
            .assertNext(model -> {
                assertNotNull(model.getPropertyOrNull("channelCount"));
                assertTrue(model.getFunctions().isEmpty());
            }).verifyComplete();
    }

    @Test
    void rejectsInactiveDevicesIncorrectProductsAndReparentingBeforePublication() {
        StepVerifier.create(adapter.validate(cam3)).verifyComplete();
        StepVerifier.create(adapter.validate(new VideoBinding("cam-03", null, null, "source-3", true, 1)))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(device("wrong-type", "camera", "nvr-1")
            .then(adapter.validate(new VideoBinding("wrong-type", "nvr-1", "03", "source", true, 1))))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(registry.getDevice("cam-03")
            .flatMap(device -> device.setConfig(DeviceConfigKey.parentGatewayId, "ipc"))
            .then(adapter.report(cam3, "lost", "videoLost", 1))).expectError(BusinessException.class).verify();
        StepVerifier.create(adapter.validate(new VideoBinding("cam-03", "ipc", "03", "source", true, 1)))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(registry.unregisterDevice("nvr-1").then(adapter.validate(cam4)))
            .expectError(BusinessException.class).verify();
        StepVerifier.create(registry.unregisterDevice("ipc").then(adapter.validate(ipc)))
            .expectError(BusinessException.class).verify();
        assertTrue(messages.isEmpty());
    }

    @Test
    void parentReachabilityUsesActualDeviceStatusAndTreatsFailuresAsUnknown() {
        StepVerifier.create(adapter.isParentOnline(ipc)).expectNext(true).verifyComplete();
        StepVerifier.create(adapter.isParentOnline(cam3)).expectNext(false).verifyComplete();
        broker.handleGetDeviceState("local", ids -> Flux.from(ids).map(id -> new DeviceStateInfo(id, DeviceState.online)));
        StepVerifier.create(adapter.isParentOnline(cam3)).expectNext(true).verifyComplete();
        broker.handleGetDeviceState("local", ids -> Flux.from(ids).map(id -> new DeviceStateInfo(id, DeviceState.offline)));
        StepVerifier.create(adapter.isParentOnline(cam3)).expectNext(false).verifyComplete();
        broker.handleGetDeviceState("local", ids -> Flux.never());
        StepVerifier.withVirtualTime(() -> adapter.isParentOnline(cam3))
            .thenAwait(Duration.ofSeconds(5)).expectNext(false).verifyComplete();
        assertTrue(messages.isEmpty());
    }

    @Test
    void rejectsIncompleteEventModelsBeforeSendingAnything() {
        var broken = adapter.template("camera");
        ((ArrayNode) broken.get("events")).remove(1);
        ProductInfo product = ProductInfo.builder().id("incomplete").protocol("test")
                                         .metadata(broken.toString()).build();
        VideoBinding binding = new VideoBinding("invalid", null, null, "source-6", true, 1);
        StepVerifier.create(registry.register(product.addConfig(DeviceConfigKey.deviceType, "device")).then(device("invalid", "incomplete", null))
            .then(adapter.report(binding, "lost", "videoLost", 1)))
            .expectError(BusinessException.class).verify();
        assertEquals(2, adapter.template("camera").get("events").size());
        assertTrue(messages.isEmpty());
    }

    @Test
    void refusesContradictoryEventsAndStopsIfThePlatformRejectsTheProperty() {
        StepVerifier.create(adapter.report(cam3, "idle", "videoLost", 100))
            .expectError(BusinessException.class).verify();
        var rejected = new VideoDeviceAdapter(registry, (device, message) -> {
            messages.add(message);
            return Mono.just(false);
        }, new ObjectMapper());
        StepVerifier.create(rejected.report(cam3, "lost", "videoLost", 100))
            .expectError(BusinessException.class).verify();
        assertEquals(1, messages.size());
        assertInstanceOf(ReportPropertyMessage.class, ((ChildDeviceMessage) messages.get(0)).getChildDeviceMessage());
    }

    @Test
    void analyticsUsesNativeChildMessagesAndDoesNotReplaceLastGoodValueOnFailure() {
        StepVerifier.create(adapter.validateAnalysis(cam3, true)).expectError(BusinessException.class).verify();
        var metadata = adapter.template("child");
        var extension = adapter.template("analytics");
        for (String key : List.of("events", "properties")) {
            ((ArrayNode) metadata.get(key)).addAll((ArrayNode) extension.get(key));
        }
        var product = ProductInfo.builder().id("ai").protocol("test").metadata(metadata.toString()).build();
        var binding = new VideoBinding("cam-ai", "nvr-1", "06", "source-6", true, 7);
        StepVerifier.create(registry.register(product.addConfig(DeviceConfigKey.deviceType, "childrenDevice"))
            .then(device("cam-ai", "ai", "nvr-1")).then(adapter.validateAnalysis(binding, true))).verifyComplete();

        Map<String, Object> data = new java.util.HashMap<>(Map.of("eventId", "evt-1", "deviceId", "cam-ai",
            "test", false, "viewVersion", 7, "phase", "reading", "occurredAt", 100L, "value", 0.0,
            "pointId", "P01", "quality", "GOOD"));
        StepVerifier.create(adapter.reportAnalysis(binding, data)).verifyComplete();
        data.put("quality", "INVALID");
        data.put("eventId", "evt-2");
        StepVerifier.create(adapter.reportAnalysis(binding, data)).verifyComplete();
        assertEquals(4, messages.size());
        var props = assertInstanceOf(ReportPropertyMessage.class,
            assertInstanceOf(ChildDeviceMessage.class, messages.get(0)).getChildDeviceMessage());
        assertEquals(Map.of("aiMeterValue", 0.0, "aiMeterQuality", "GOOD"), props.getProperties());
        var invalid = (ReportPropertyMessage) ((ChildDeviceMessage) messages.get(2)).getChildDeviceMessage();
        assertEquals(Map.of("aiMeterQuality", "INVALID"), invalid.getProperties());
        var event = (EventMessage) ((ChildDeviceMessage) messages.get(3)).getChildDeviceMessage();
        assertEquals("aiVideoEvent", event.getEvent());
        assertEquals("cam-ai", event.getDeviceId());
        assertTrue(event.getHeaderOrDefault(Headers.ignoreSession));
        assertFalse(((Map<?, ?>) event.getData()).containsKey("value"));
        data.put("test", true);
        StepVerifier.create(adapter.reportAnalysis(binding, data)).expectError(BusinessException.class).verify();
        data.put("test", false);
        data.put("viewVersion", 6);
        StepVerifier.create(adapter.reportAnalysis(binding, data)).expectError(BusinessException.class).verify();
        assertEquals(4, messages.size());
    }
}
