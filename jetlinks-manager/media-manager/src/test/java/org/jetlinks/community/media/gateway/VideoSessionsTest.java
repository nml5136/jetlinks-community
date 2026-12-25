package org.jetlinks.community.media.gateway;

import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.onvif.OnvifClient;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceInfo;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.core.device.ProductInfo;
import org.jetlinks.core.message.ChildDeviceMessage;
import org.jetlinks.core.message.DeviceOnlineMessage;
import org.jetlinks.core.message.Message;
import org.jetlinks.core.message.codec.Transport;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.core.server.session.ChildrenDeviceSession;
import org.jetlinks.core.server.session.DeviceSession;
import org.jetlinks.supports.device.session.LocalDeviceSessionManager;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/** 验证真实设备会话、父子依赖及按网关实例清理，仅隔离网关网络连接。 */
class VideoSessionsTest {
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final String NVR = "NVR-01";
    private static final String CAMERA = "CAM-03";

    private final LocalDeviceSessionManager manager = LocalDeviceSessionManager.create();
    private final InMemoryDeviceRegistry registry = InMemoryDeviceRegistry.create();
    private final List<Message> messages = new ArrayList<>();
    private final List<String> events = new ArrayList<>();
    private final VideoSessions sessions = new VideoSessions(registry, manager, (operator, message) -> {
        messages.add(message);
        return Mono.just(true);
    });
    private final List<VideoGateway> instances = new ArrayList<>();
    private VideoGateway gateway;

    private VideoGateway instance() {
        var owner = new VideoGateways(mock(VideoDirectory.class), mock(OnvifClient.class),
                                      mock(VideoGatewayProfiles.class));
        var profile = new VideoGatewaySettings.Profile();
        profile.setProvider(VideoGatewaySettings.ONVIF);
        // 设备由测试按顺序上线。空目录允许使用真实网关生命周期而不连接外部设备。
        var instance = new VideoGateway(owner, "gateway-onvif", profile, Transport.of("ONVIF"));
        instance.startup().block(WAIT);
        instances.add(instance);
        return instance;
    }

    @BeforeEach
    void start() {
        gateway = instance();
        manager.init();
        manager.listenEvent(event -> {
            events.add(event.getType() + "/" + event.getSession().getDeviceId());
            return Mono.empty();
        });
        registry.register(new ProductInfo("nvr", "test", "{}").addConfig(DeviceConfigKey.deviceType, "gateway"))
            .then(registry.register(new ProductInfo("child", "test", "{}")
                .addConfig(DeviceConfigKey.deviceType, "childrenDevice")))
            .then(registry.register(DeviceInfo.builder().id(NVR).productId("nvr").build()))
            .then(registry.register(DeviceInfo.builder().id(CAMERA).productId("child").build()
                .addConfig(DeviceConfigKey.parentGatewayId, NVR)))
            .block(WAIT);
    }

    @AfterEach
    void stop() {
        instances.forEach(instance -> instance.shutdown().block(WAIT));
        manager.shutdown();
    }

    @Test
    void emitsChildAndCountsWithoutDuplicatingOnlineEvents() {
        sessions.online(gateway, NVR)
            .then(sessions.online(gateway, NVR))
            .then(sessions.child(gateway, NVR, CAMERA, true))
            .then(sessions.count(gateway, NVR, 2, 1))
            .then(sessions.count(gateway, NVR, 2, null))
            .block(WAIT);

        var parent = session(NVR);
        var child = assertInstanceOf(ChildrenDeviceSession.class, session(CAMERA));
        assertSame(parent, child.getParent());
        assertSame(gateway.transport, child.getTransport());
        assertState(NVR, DeviceState.online);
        assertState(CAMERA, DeviceState.online);
        assertEquals(List.of("register/" + NVR, "register/" + CAMERA), events);
        assertEquals(3, messages.size());
        var envelope = assertInstanceOf(ChildDeviceMessage.class, messages.get(0));
        assertEquals(NVR, envelope.getDeviceId());
        assertEquals(CAMERA, assertInstanceOf(DeviceOnlineMessage.class, envelope.getChildDeviceMessage()).getDeviceId());
        var counts = assertInstanceOf(ReportPropertyMessage.class, messages.get(1));
        assertEquals(NVR, counts.getDeviceId());
        assertEquals(Map.of("channelCount", 2, "onlineChannelCount", 1), counts.getProperties());
        assertEquals(Map.of("channelCount", 2),
                     assertInstanceOf(ReportPropertyMessage.class, messages.get(2)).getProperties());

        sessions.child(gateway, NVR, CAMERA, false).block(WAIT);
        assertNull(session(CAMERA));
        assertState(CAMERA, DeviceState.offline);
        assertSame(parent, session(NVR));
        assertState(NVR, DeviceState.online);
    }

    @Test
    void disconnectIsDeferredAndClosingParentAlsoClosesChildren() {
        sessions.online(gateway, NVR).then(sessions.child(gateway, NVR, CAMERA, true)).block(WAIT);
        // 原生 remove(id, predicate) 在调用时执行删除，业务层必须延迟到订阅时调用。
        Mono<Void> disconnect = sessions.offline(gateway, NVR);
        assertNotNull(session(NVR));
        assertNotNull(session(CAMERA));
        disconnect.block(WAIT);
        assertNull(session(NVR));
        assertNull(session(CAMERA));
        assertState(NVR, DeviceState.offline);
        assertState(CAMERA, DeviceState.offline);
        assertEquals(List.of("register/" + NVR, "register/" + CAMERA,
                             "unregister/" + NVR, "unregister/" + CAMERA), events);
    }

    @Test
    void lateDisconnectFromAReplacedGatewayCannotRemoveNewSessionsWithSameId() {
        var replacement = instance();
        sessions.online(gateway, NVR)
            .then(sessions.child(gateway, NVR, CAMERA, true))
            .then(sessions.offline(gateway, NVR))
            .then(sessions.online(replacement, NVR))
            .then(sessions.child(replacement, NVR, CAMERA, true))
            .block(WAIT);
        var parent = session(NVR);
        var child = assertInstanceOf(ChildrenDeviceSession.class, session(CAMERA));
        assertSame(parent, child.getParent());
        sessions.offline(gateway, CAMERA).then(sessions.offline(gateway, NVR)).block(WAIT);
        assertSame(parent, session(NVR));
        assertSame(child, session(CAMERA));
        assertState(NVR, DeviceState.online);
        assertState(CAMERA, DeviceState.online);
        reject(sessions.online(gateway, NVR));
        assertSame(parent, session(NVR));
        sessions.offline(replacement, CAMERA).then(sessions.offline(replacement, NVR)).block(WAIT);
        assertNull(session(NVR));
        assertNull(session(CAMERA));
    }

    @Test
    void inactiveDeviceDoesNotAcquireSession() {
        reject(sessions.online(gateway, "missing"));
        assertNull(session("missing"));
        assertTrue(events.isEmpty());
    }

    private DeviceSession session(String id) {
        return manager.getSession(id, false).block(WAIT);
    }

    private void assertState(String id, byte state) {
        assertEquals(state, registry.getDevice(id).flatMap(DeviceOperator::getState).block(WAIT));
    }

    private static void reject(Mono<Void> operation) {
        StepVerifier.create(operation)
            .expectErrorSatisfies(error -> assertEquals(409, assertInstanceOf(BusinessException.class, error).getStatus()))
            .verify(WAIT);
    }
}
