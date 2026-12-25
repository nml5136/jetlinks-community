package org.jetlinks.community.standalone.media.provision;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.jetlinks.community.gateway.DeviceGatewayManager;
import org.jetlinks.community.gateway.GatewayConfiguration;
import org.jetlinks.community.gateway.supports.DeviceGatewayProperties;
import org.jetlinks.community.gateway.supports.DeviceGatewayPropertiesManager;
import org.jetlinks.community.media.VideoBinding;
import org.jetlinks.community.media.VideoBindingService;
import org.jetlinks.community.media.VideoMonitor;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.gateway.*;
import org.jetlinks.community.media.onvif.OnvifClient;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.jetlinks.core.device.session.DeviceSessionManager;
import org.jetlinks.core.server.session.ChildrenDeviceSession;
import org.jetlinks.supports.device.session.LocalDeviceSessionManager;
import org.jetlinks.supports.server.DecodedClientMessageHandler;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.web.api.crud.entity.TransactionManagers;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.EasyormConfiguration;
import org.hswebframework.web.crud.configuration.EntityFactoryConfiguration;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.device.entity.DeviceInstanceEntity;
import org.jetlinks.community.device.entity.DeviceProductEntity;
import org.jetlinks.community.device.enums.DeviceState;
import org.jetlinks.community.device.enums.DeviceType;
import org.jetlinks.community.device.events.DeviceDeployedEvent;
import org.jetlinks.community.device.service.DefaultDeviceConfigMetadataManager;
import org.jetlinks.community.device.service.DeviceEntityEventHandler;
import org.jetlinks.community.device.service.LocalDeviceInstanceService;
import org.jetlinks.community.device.service.LocalDeviceProductService;
import org.jetlinks.community.media.provision.VideoProvisioner;
import org.jetlinks.community.relation.service.RelationService;
import org.jetlinks.community.things.ThingsDataRepository;
import org.jetlinks.community.timeseries.TimeSeriesManager;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.StandaloneDeviceMessageBroker;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.jetlinks.supports.test.MockProtocolSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.event.EventListener;
import org.springframework.core.io.ClassPathResource;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 使用 Community 设备服务、实体事件、R2DBC 事务、H2 和原生内存注册中心。
 * 协议测试实现只记录绑定回调并模拟拒绝，不依赖外部设备、时序库或资产关系库。
 */
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(30)
class VideoProvisionIntegrationTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private AnnotationConfigApplicationContext context;
    private LocalDeviceInstanceService devices;
    private LocalDeviceProductService products;
    private InMemoryDeviceRegistry registry;
    private VideoProvisioner provisioner;
    private TestProtocol protocol;

    @TestConfiguration(proxyBeanMethods = false)
    @EnableTransactionManagement(proxyTargetClass = true)
    @EnableEasyormRepository({"org.jetlinks.community.device.entity", "org.jetlinks.community.relation.entity",
                              "org.jetlinks.community.media.entity"})
    @Import({EntityFactoryConfiguration.class, EasyormConfiguration.class, RelationService.class,
             DefaultDeviceConfigMetadataManager.class, LocalDeviceInstanceService.class,
             LocalDeviceProductService.class, DeviceEntityEventHandler.class, NativeVideoProvisioner.class})
    static class Station {
        @Bean
        ConnectionFactory connectionFactory() {
            return ConnectionFactories.get("r2dbc:h2:mem:///" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        }

        @Bean(TransactionManagers.reactiveTransactionManager)
        ReactiveTransactionManager transactionManager(ConnectionFactory factory) {
            return new R2dbcTransactionManager(factory);
        }

        @Bean
        TransactionalOperator transactions(ReactiveTransactionManager manager) {
            return TransactionalOperator.create(manager);
        }

        @Bean
        TestProtocol protocol() {
            return new TestProtocol();
        }

        @Bean
        InMemoryDeviceRegistry registry(TestProtocol protocol) {
            return new InMemoryDeviceRegistry(protocol, new StandaloneDeviceMessageBroker());
        }

        @Bean
        TimeSeriesManager timeSeries() {
            return mock(TimeSeriesManager.class);
        }

        @Bean
        ThingsDataRepository things() {
            return mock(ThingsDataRepository.class);
        }
    }

    static class TestProtocol extends MockProtocolSupport {
        private final List<String> bindings = new CopyOnWriteArrayList<>();

        @EventListener
        public void failActivation(DeviceDeployedEvent event) {
            if (event.getDevices().stream().anyMatch(device -> "deploy-failed".equals(device.getId()))) {
                event.async(Mono.error(new IllegalStateException("activation failed")));
            }
        }

        @Override
        public Mono<Void> onChildBind(DeviceOperator gateway, Flux<DeviceOperator> children) {
            return children.single().flatMap(child -> {
                if (child.getDeviceId().startsWith("reject-")) {
                    return Mono.error(new IllegalStateException("protocol rejected binding"));
                }
                bindings.add(gateway.getDeviceId() + "/" + child.getDeviceId());
                return Mono.empty();
            });
        }
    }

    @BeforeAll
    void initialize() throws IOException {
        context = new AnnotationConfigApplicationContext(Station.class, R2dbcSqlExecutorConfiguration.class);
        devices = context.getBean(LocalDeviceInstanceService.class);
        products = context.getBean(LocalDeviceProductService.class);
        registry = context.getBean(InMemoryDeviceRegistry.class);
        provisioner = context.getBean(VideoProvisioner.class);
        protocol = context.getBean(TestProtocol.class);
        product("recorder", DeviceType.gateway, "onvif", true);
        product("direct", DeviceType.device, "onvif", true);
        product("child", DeviceType.childrenDevice, "child-device", true);
        product("different", DeviceType.childrenDevice, "child-device", true);
        product("draft", DeviceType.childrenDevice, "child-device", false);
        product("wrong-provider", DeviceType.childrenDevice, "onvif", true);
        product("no-video-model", DeviceType.childrenDevice, "child-device", true);
        device("NVR-01", "recorder", true);
        device("NVR-02", "recorder", true);
        device("IPC-01", "direct", true);
    }

    @AfterAll
    void close() {
        if (context != null) {
            context.close();
        }
    }

    @Test
    void stationSyncCreatesDeviceBindingAndRealChildSessionFromOneCatalog(
        @org.junit.jupiter.api.io.TempDir java.nio.file.Path temp) {
        var sessions = LocalDeviceSessionManager.create();
        sessions.init();
        var saved = new DeviceGatewayProperties();
        saved.setId("gw-onvif");
        saved.setProvider("onvif");
        var properties = mock(DeviceGatewayPropertiesManager.class);
        when(properties.getProperties(saved.getId())).thenReturn(Mono.just(saved));
        var onvif = mock(OnvifClient.class);
        when(onvif.catalog("http://127.0.0.1/device", null, null)).thenReturn(
            Mono.just(List.of(new OnvifClient.Channel("source01", "东门", "rtsp://127.0.0.1/live1"),
                              new OnvifClient.Channel("source02", "西门", "rtsp://127.0.0.1/live2")))
                .publishOn(Schedulers.boundedElastic()));
        device("existing-camera", "child", true);
        try (var station = new AnnotationConfigApplicationContext()) {
            station.setParent(context);
            station.registerBean(DeviceGatewayPropertiesManager.class, () -> properties);
            var store = mock(VideoGatewayStore.class);
            when(store.find(saved.getId())).thenReturn(Mono.empty());
            when(store.insert(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> {
                VideoGatewayStore.Row row = call.getArgument(0);
                saved.setConfiguration(Map.of(VideoGatewayStore.KEY, row.sealed()));
                when(store.list()).thenReturn(Flux.just(row));
                return Mono.empty();
            });
            station.registerBean(VideoProfileCipher.class, () -> new VideoProfileCipher(temp.resolve("key")));
            station.registerBean(VideoGatewayStore.class, () -> store);
            station.registerBean(OnvifClient.class, () -> onvif);
            station.registerBean(DeviceSessionManager.class, () -> sessions);
            station.registerBean(DecodedClientMessageHandler.class, () -> (operator, message) -> Mono.just(true));
            station.registerBean(ObjectMapper.class, () -> new ObjectMapper());
            station.registerBean(VideoMonitor.class, () -> new VideoMonitor(station.getBean(VideoDeviceAdapter.class),
                station.getBean(ZlmClient.class), null, false, Duration.ofSeconds(5), 2));
            station.register(GatewayConfiguration.class, VideoGatewayConfiguration.class, VideoGateways.class,
                             VideoGatewayController.class, VideoGatewayProfiles.class, VideoDirectory.class, VideoSessions.class,
                             VideoDeviceAdapter.class, VideoBindingService.class, ZlmClient.class);
            station.refresh();
            var recorder = new VideoGatewaySettings.Endpoint();
            recorder.setDeviceId("NVR-01");
            recorder.setEndpoint("http://127.0.0.1/device");
            recorder.setChildProductId("child");
            recorder.setChildren(Map.of("source02", "existing-camera"));
            var profile = new VideoGatewaySettings.Profile();
            profile.setProvider("onvif");
            profile.setDevices(List.of(recorder));
            profile.setId(saved.getId());
            profile.setName("北区视频");
            station.getBean(VideoGatewayController.class).create(Mono.just(profile)).block(WAIT);

            var manager = station.getBean(DeviceGatewayManager.class);
            var controller = station.getBean(VideoGatewayController.class);
            var bindings = station.getBean(VideoBindingService.class);
            manager.start(saved.getId()).block(WAIT);
            var snapshot = Flux.interval(Duration.ofMillis(50))
                .concatMap(i -> controller.list()).map(view -> view.devices().get(0))
                .filter(device -> device.updatedAt() > 0).next().block(WAIT);
            assertEquals("已同步", snapshot.status());
            assertEquals(2, snapshot.channels().size());
            assertEquals("已绑定", snapshot.channels().get(0).status());
            var initial = bindings.children("NVR-01").collectMap(VideoBinding::channelId).block(WAIT);
            assertEquals(2, initial.size());
            assertEquals("existing-camera", initial.get("source02").deviceId());
            var autoId = initial.get("source01").deviceId();
            assertParent(autoId, "NVR-01");
            assertParent("existing-camera", "NVR-01");
            assertEquals("东门", devices.findById(autoId).block(WAIT).getName());
            assertEquals(Map.of(autoId, "东门", "existing-camera", "已有设备"),
                provisioner.deviceNames(List.of(autoId, "existing-camera", "missing")).block(WAIT));
            assertEquals(Map.of(), provisioner.deviceNames(List.of()).block(WAIT));
            var child = assertInstanceOf(ChildrenDeviceSession.class, sessions.getSession(autoId).block(WAIT));
            assertEquals("NVR-01", child.getParent().getDeviceId());
            controller.sync(saved.getId()).block(WAIT);
            assertEquals(initial, bindings.children("NVR-01").collectMap(VideoBinding::channelId).block(WAIT));
            manager.shutdown(saved.getId()).block(WAIT);
            assertNull(sessions.getSession(autoId).block(WAIT));
            assertParent(autoId, "NVR-01");
            assertEquals(2L, bindings.children("NVR-01").count().block(WAIT));
        } finally {
            sessions.shutdown();
        }
    }

    @Test
    void verifiesPublishedProductsAndExactAccessGateway() {
        provisioner.verifyDevice("gw-onvif", "NVR-01", true).block(WAIT);
        provisioner.verifyDevice("gw-onvif", "IPC-01", false).block(WAIT);
        provisioner.verifyChildProduct("child").block(WAIT);
        reject(provisioner.verifyDevice("gw-other", "NVR-01", true));
        reject(provisioner.verifyDevice("gw-onvif", "IPC-01", true));
        reject(provisioner.verifyDevice("gw-onvif", "NVR-01", false));
        reject(provisioner.verifyChildProduct("draft"));
        reject(provisioner.verifyChildProduct("wrong-provider"));
        reject(provisioner.verifyChildProduct("direct"));
    }

    @Test
    void repeatedDiscoveryCreatesAndActivatesOnceWithoutRenaming() {
        // r2dbc-h2 的 ClobCodec 在绑定设备配置时同步读取 CLOB，测试使用可阻塞线程并发发起请求。
        Flux.range(0, 8).flatMap(i -> provisioner.ensureChild("NVR-01", "child", "CAM-03", "通道三")
                                                 .subscribeOn(Schedulers.boundedElastic()))
            .then().block(WAIT);
        provisioner.ensureChild("NVR-01", "child", "CAM-03", "目录改名").block(WAIT);
        var row = devices.findById("CAM-03").block(WAIT);
        assertEquals("通道三", row.getName());
        assertEquals("child", row.getProductId());
        assertEquals("owner", row.getCreatorId());
        assertEquals(DeviceType.childrenDevice, row.getDeviceType());
        assertEquals(DeviceState.offline, row.getState());
        assertNotNull(row.getRegistryTime());
        assertParent("CAM-03", "NVR-01");
        assertEquals(1, protocol.bindings.stream().filter("NVR-01/CAM-03"::equals).count());
    }

    @Test
    void bindsExistingDevicePreservesDataAndRefusesOtherParentsOrProducts() {
        device("CAM-04", "child", true);
        var activation = devices.findById("CAM-04").block(WAIT).getRegistryTime();
        provisioner.ensureChild("NVR-01", "child", "CAM-04", "目录名称").block(WAIT);
        reject(provisioner.ensureChild("NVR-02", "child", "CAM-04", "目录名称"));
        reject(provisioner.ensureChild("NVR-01", "different", "CAM-04", "目录名称"));
        assertParent("CAM-04", "NVR-01");
        var row = devices.findById("CAM-04").block(WAIT);
        assertEquals("已有设备", row.getName());
        assertEquals(Map.of("custom", "preserve"), row.getConfiguration());
        assertEquals(activation, row.getRegistryTime());
        assertEquals(1, protocol.bindings.stream().filter("NVR-01/CAM-04"::equals).count());
    }

    @Test
    void bindingOnlyModeNeverCreatesMissingOrDeletedDevices() {
        reject(provisioner.ensureChild("NVR-01", "child", "absent", "不存在", false));
        assertNull(devices.findById("absent").block(WAIT));
        device("bind-only", "child", true);
        provisioner.ensureChild("NVR-01", "child", "bind-only", "原有", false).block(WAIT);
        assertParent("bind-only", "NVR-01");
    }

    @Test
    void rejectsDisabledAndIncompatibleDevicesWithoutSideEffects() {
        device("CAM-off", "child", false);
        device("NVR-off", "recorder", false);
        reject(provisioner.ensureChild("NVR-01", "child", "CAM-off", "禁用"));
        reject(provisioner.ensureChild("NVR-01", "child", "IPC-01", "直连"));
        reject(provisioner.ensureChild("IPC-01", "child", "not-created", "直连"));
        reject(provisioner.ensureChild("NVR-off", "child", "not-created", "禁用"));
        reject(provisioner.ensureChild("NVR-01", "draft", "not-created", "未发布"));
        assertNull(devices.findById("not-created").block(WAIT));
        assertEquals(DeviceState.notActive, devices.findById("CAM-off").block(WAIT).getState());
        assertNull(registry.getDevice("CAM-off").block(WAIT));
        assertParent("IPC-01", null);
    }

    @Test
    void protocolRejectionRollsBackBothNewAndExistingBindings() {
        device("reject-existing", "child", true);
        failBinding("reject-new");
        assertNull(devices.findById("reject-new").block(WAIT));
        assertNull(registry.getDevice("reject-new").block(WAIT));
        failBinding("reject-existing");
        assertParent("reject-existing", null);
    }

    @Test
    void incompatibleModelAndActivationFailureNeverLeaveOrphans() {
        StepVerifier.create(provisioner.ensureChild("NVR-01", "no-video-model", "no-model", "缺少物模型"))
            .expectErrorSatisfies(error -> assertEquals(400, assertInstanceOf(BusinessException.class, error).getStatus()))
            .verify(WAIT);
        assertNull(devices.findById("no-model").block(WAIT));
        failBinding("deploy-failed");
        assertNull(devices.findById("deploy-failed").block(WAIT));
        assertNull(registry.getDevice("deploy-failed").block(WAIT));
    }

    @Test
    void competingRecordersCannotTakeOverAnExistingDevice() {
        device("racing", "child", true);
        var winner = Flux.just("NVR-01", "NVR-02")
            .flatMap(parent -> provisioner.ensureChild(parent, "child", "racing", "并发")
                .subscribeOn(Schedulers.boundedElastic())
                .thenReturn(parent)
                .onErrorResume(BusinessException.class, error -> {
                    assertEquals(409, error.getStatus());
                    return Mono.empty();
                }))
            .single().block(WAIT);
        assertParent("racing", winner);
        assertEquals(1, protocol.bindings.stream().filter(item -> item.endsWith("/racing")).count());
    }

    @Test
    void refusesUnconfirmedRegistryOwnership() {
        device("inconsistent", "child", true);
        var operator = registry.getDevice("inconsistent").block(WAIT);
        operator.setConfig(DeviceConfigKey.parentGatewayId, "NVR-02").block(WAIT);
        reject(provisioner.ensureChild("NVR-01", "child", "inconsistent", "不一致"));
        assertNull(devices.findById("inconsistent").block(WAIT).getParentId());
        assertEquals("NVR-02", operator.getSelfConfig(DeviceConfigKey.parentGatewayId).block(WAIT));
    }

    private void failBinding(String id) {
        StepVerifier.create(provisioner.ensureChild("NVR-01", "child", id, "拒绝绑定"))
            .expectErrorSatisfies(error -> assertEquals(500, assertInstanceOf(BusinessException.class, error).getStatus()))
            .verify(WAIT);
    }

    private void assertParent(String id, String parentId) {
        assertEquals(parentId, devices.findById(id).block(WAIT).getParentId());
        var operator = registry.getDevice(id).block(WAIT);
        assertNotNull(operator);
        assertEquals(parentId, operator.getSelfConfig(DeviceConfigKey.parentGatewayId).block(WAIT));
    }

    private void reject(Mono<Void> operation) {
        StepVerifier.create(operation)
            .expectErrorSatisfies(error -> assertEquals(409, assertInstanceOf(BusinessException.class, error).getStatus()))
            .verify(WAIT);
    }

    private void product(String id, DeviceType type, String provider, boolean publish) throws IOException {
        var product = new DeviceProductEntity();
        product.setId(id);
        product.setName(id);
        product.setCreatorId("owner");
        product.setMessageProtocol("test");
        product.setTransportProtocol("Gateway");
        product.setMetadata(type == DeviceType.childrenDevice && !"no-video-model".equals(id)
            ? new ClassPathResource("media-models/child.json").getContentAsString(StandardCharsets.UTF_8) : "{}");
        product.setDeviceType(type);
        product.setAccessProvider(provider);
        product.setAccessId("gw-" + provider);
        products.insert(product).block(WAIT);
        if (publish) {
            assertEquals(1, products.deploy(id).block(WAIT));
        }
    }

    private void device(String id, String productId, boolean activate) {
        var product = products.findById(productId).block(WAIT);
        var device = new DeviceInstanceEntity();
        device.setId(id);
        device.setName("已有设备");
        device.setProductName(product.getName());
        device.setProductId(productId);
        device.setDeviceType(product.getDeviceType());
        device.setState(DeviceState.notActive);
        device.setConfiguration(Map.of("custom", "preserve"));
        devices.insert(device).block(WAIT);
        if (activate) {
            assertTrue(devices.deploy(id).block(WAIT).isSuccess());
        }
    }
}
