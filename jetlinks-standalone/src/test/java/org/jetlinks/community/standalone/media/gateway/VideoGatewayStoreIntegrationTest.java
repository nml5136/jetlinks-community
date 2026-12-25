package org.jetlinks.community.standalone.media.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.web.api.crud.entity.TransactionManagers;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.EasyormConfiguration;
import org.hswebframework.web.crud.configuration.EntityFactoryConfiguration;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.crud.service.GenericReactiveCrudService;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.device.entity.DeviceProductEntity;
import org.jetlinks.community.device.service.ProductReferenceDeviceGatewayProvider;
import org.jetlinks.community.gateway.supports.DefaultDeviceGatewayManager;
import org.jetlinks.community.gateway.supports.DeviceGatewayProvider;
import org.jetlinks.community.media.gateway.VideoDirectory;
import org.jetlinks.community.media.gateway.VideoGatewayConfiguration;
import org.jetlinks.community.media.gateway.VideoGatewayController;
import org.jetlinks.community.media.gateway.VideoGatewayProfiles;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Endpoint;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Profile;
import org.jetlinks.community.media.gateway.VideoGatewayStore;
import org.jetlinks.community.media.gateway.VideoGatewayStore.Row;
import org.jetlinks.community.media.gateway.VideoGateways;
import org.jetlinks.community.media.gateway.VideoProfileCipher;
import org.jetlinks.community.media.onvif.OnvifClient;
import org.jetlinks.community.network.manager.entity.DeviceGatewayEntity;
import org.jetlinks.community.network.manager.enums.DeviceGatewayState;
import org.jetlinks.community.network.manager.service.DeviceGatewayConfigService;
import org.jetlinks.community.network.manager.service.DeviceGatewayEventHandler;
import org.jetlinks.community.network.manager.service.DeviceGatewayService;
import org.jetlinks.community.network.manager.web.DeviceGatewayController;
import org.jetlinks.community.reference.DataReferencedException;
import org.jetlinks.community.reference.DefaultDataReferenceManager;
import org.jetlinks.supports.device.session.LocalDeviceSessionManager;
import org.jetlinks.supports.test.MockProtocolSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.jetlinks.community.media.gateway.VideoGatewaySettings.GB;
import static org.jetlinks.community.media.gateway.VideoGatewaySettings.ONVIF;
import static org.jetlinks.community.media.gateway.VideoGatewayStore.KEY;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** 真实视频提供商、原生网关服务、实体事件和产品引用校验。隔离外部设备目录与 ONVIF 网络请求。 */
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(30)
class VideoGatewayStoreIntegrationTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private AnnotationConfigApplicationContext context;
    private DeviceGatewayService gateways;
    private VideoGatewayStore store;
    private Products products;
    private DefaultDeviceGatewayManager manager;
    private VideoGatewayController controller;
    private VideoProfileCipher cipher;
    private final ObjectMapper json = new ObjectMapper();

    @TestConfiguration(proxyBeanMethods = false)
    @EnableTransactionManagement(proxyTargetClass = true)
    @EnableEasyormRepository({"org.jetlinks.community.network.manager.entity", "org.jetlinks.community.device.entity"})
    @Import({EntityFactoryConfiguration.class, EasyormConfiguration.class, DeviceGatewayConfigService.class,
             DeviceGatewayService.class, DeviceGatewayEventHandler.class, ProductReferenceDeviceGatewayProvider.class,
             NativeVideoGatewayStore.class, Products.class, VideoGatewayConfiguration.class,
             VideoGatewayProfiles.class, VideoGatewayController.class, VideoGateways.class})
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
        DefaultDataReferenceManager references(ProductReferenceDeviceGatewayProvider products) {
            var references = new DefaultDataReferenceManager();
            references.addStrategy(products);
            return references;
        }

        @Bean
        DefaultDeviceGatewayManager manager(DeviceGatewayConfigService config,
                                            List<VideoGatewayConfiguration.Provider> providers) {
            var manager = new DefaultDeviceGatewayManager(config) {
                @Override
                public DeviceGatewayProvider getProviderNow(String provider) {
                    // 使用当前测试上下文的提供商，不写平台全局注册表。
                    return getProvider(provider).orElseThrow();
                }
            };
            providers.forEach(manager::addGatewayProvider);
            return manager;
        }
    }

    static class Products extends GenericReactiveCrudService<DeviceProductEntity, String> {}

    @BeforeAll
    void initialize(@TempDir Path directory) {
        context = new AnnotationConfigApplicationContext();
        cipher = new VideoProfileCipher(directory.resolve("gateway.key"));
        context.registerBean(VideoProfileCipher.class, () -> cipher);
        context.registerBean(VideoDirectory.class, () -> mock(VideoDirectory.class, call ->
            call.getMethod().getReturnType() == Mono.class ? Mono.empty() : RETURNS_DEFAULTS.answer(call)));
        context.registerBean(OnvifClient.class, () -> {
            var client = mock(OnvifClient.class);
            when(client.catalog(anyString(), anyString(), anyString())).thenReturn(Mono.just(List.of()));
            return client;
        });
        context.register(Station.class, R2dbcSqlExecutorConfiguration.class);
        context.refresh();
        gateways = context.getBean(DeviceGatewayService.class);
        products = context.getBean(Products.class);
        store = context.getBean(VideoGatewayStore.class);
        manager = context.getBean(DefaultDeviceGatewayManager.class);
        controller = context.getBean(VideoGatewayController.class);
    }

    @AfterAll
    void close() {
        if (context != null) {
            context.close();
        }
    }

    @Test
    void nativeRecordsContainOnlyTheSealedProfileAndStartDisabled(@TempDir Path directory) {
        Path key = directory.resolve("gateway.key");
        byte[] plaintext = "{\"devices\":[{\"password\":\"test-password\"}]}".getBytes(StandardCharsets.UTF_8);
        String sealed = new VideoProfileCipher(key).seal("store-gb", GB, plaintext).block(WAIT);
        var row = new Row("store-gb", "国标接入", GB, "站点一", sealed, true);
        store.insert(row).block(WAIT);
        var entity = gateways.findById(row.id()).block(WAIT);
        assertEquals(DeviceGatewayState.disabled, entity.getState());
        assertEquals(GB, entity.getChannel());
        assertEquals(GB, entity.getProtocol());
        assertEquals("SIP", entity.getTransport());
        assertEquals(row.id(), entity.getChannelId());
        assertEquals(Map.of(KEY, row.sealed()), entity.getConfiguration());
        assertFalse(entity.getConfiguration().toString().contains("test-password"));
        String stored = store.find(row.id()).block(WAIT).sealed();
        assertArrayEquals(plaintext, new VideoProfileCipher(key).open(row.id(), row.provider(), stored).block(WAIT));
        assertEquals(new Row(row.id(), row.name(), GB, row.description(), row.sealed(), false),
                     store.find(row.id()).block(WAIT));
        assertFalse(row.toString().contains(row.sealed()));
        reject(store.update(new Row(row.id(), "错类型", ONVIF, null, "changed", false)));
        assertEquals(GB, store.find(row.id()).block(WAIT).provider());
        store.delete(row.id()).block(WAIT);
        assertNull(gateways.findById(row.id()).block(WAIT));
    }

    @Test
    void preservesEnabledStateAndValidatesNewConfigurationWithoutPrematureReload() {
        var id = "store-onvif";
        String first = seal(id, "一号");
        String second = seal(id, "二号");
        store.insert(new Row(id, "一号", ONVIF, "旧说明", first, false)).block(WAIT);
        gateways.updateState(id, DeviceGatewayState.enabled).block(WAIT);
        reject(store.update(new Row(id, "错误密文", ONVIF, null, "invalid", false)));
        assertEquals(first, store.find(id).block(WAIT).sealed());
        store.update(new Row(id, "二号", ONVIF, null, second, false)).block(WAIT);
        assertEquals(new Row(id, "二号", ONVIF, null, second, true), store.find(id).block(WAIT));
        assertFalse(view(id).running());
        reject(store.delete(id));

        // 常规修改应触发原生重载，防止因缺失实体事件而误判视频更新抑制成功。
        gateways.createUpdate().set(DeviceGatewayEntity::getName, "原生修改")
                .where(DeviceGatewayEntity::getId, id).execute().block(WAIT);
        assertTrue(view(id).running());
        manager.shutdown(id).block(WAIT);
        gateways.updateState(id, DeviceGatewayState.paused).block(WAIT);
        reject(store.delete(id));
        assertEquals(DeviceGatewayState.paused, gateways.findById(id).block(WAIT).getState());
    }

    @Test
    void editorCreatesStartsReloadsAndDeletesWithoutYaml() throws Exception {
        String id = "page-onvif";
        Profile profile = json.readValue("""
            {"id":"page-onvif","provider":"onvif","name":"一期网关","devices":[],
             "zlm":{"baseUrl":"http://127.0.0.1:18080","app":"video","secret":"test-zlm-secret"}}
            """, Profile.class);
        JsonNode created = controller.create(Mono.just(profile)).block(WAIT);
        assertTrue(created.path("zlm").path("secretSet").asBoolean());
        assertFalse(created.path("zlm").has("secret"));
        var row = store.find(id).block(WAIT);
        assertFalse(row.enabled());
        assertEquals(Map.of(KEY, row.sealed()), gateways.findById(id).block(WAIT).getConfiguration());
        assertFalse(row.sealed().contains("test-zlm-secret"));
        assertFalse(view(id).running());
        assertTrue(view(id).devices().isEmpty());

        var nativeApi = new DeviceGatewayController(gateways, manager, LocalDeviceSessionManager.create(),
                                                    new MockProtocolSupport());
        nativeApi.startup(id).block(WAIT);
        var first = manager.getGateway(id).block(WAIT);
        assertTrue(first.isStarted());
        assertTrue(view(id).running());
        assertTrue(view(id).devices().isEmpty());

        Profile edit = json.treeToValue(controller.config(id).block(WAIT), Profile.class);
        edit.setName("二期网关");
        edit.setDevices(List.of(json.readValue("""
            {"deviceId":"CAM-03","endpoint":"http://127.0.0.1:18081/onvif/device_service",
             "username":"operator","password":"test-camera-password"}
            """, Endpoint.class)));
        JsonNode updated = controller.update(id, Mono.just(edit)).block(WAIT);
        assertFalse(first.isStarted());
        var replacement = manager.getGateway(id).block(WAIT);
        assertNotSame(first, replacement);
        assertTrue(replacement.isStarted());
        assertTrue(view(id).running());
        assertEquals("CAM-03", view(id).devices().get(0).deviceId());
        assertNotEquals(created.path("version"), updated.path("version"));
        JsonNode config = controller.config(id).block(WAIT);
        assertEquals(updated, config);
        assertTrue(config.at("/devices/0/passwordSet").asBoolean());
        assertFalse(config.at("/devices/0").has("password"));
        assertFalse(config.path("zlm").has("secret"));
        assertFalse(config.toString().contains("test-camera-password"));
        assertFalse(config.toString().contains("test-zlm-secret"));
        reject(controller.update(id, Mono.just(json.treeToValue(created, Profile.class))).then());

        // 用编辑页投影再次保存，未回显的密码、媒体密钥仍能被运行时使用。
        Profile renamed = json.treeToValue(config, Profile.class);
        renamed.setName("三期网关");
        controller.update(id, Mono.just(renamed)).block(WAIT);
        String persisted = store.find(id).block(WAIT).sealed();
        assertNotEquals(row.sealed(), persisted);
        assertEquals(Map.of(KEY, persisted), gateways.findById(id).block(WAIT).getConfiguration());
        JsonNode opened = json.readTree(cipher.open(id, ONVIF, persisted).block(WAIT));
        assertEquals("test-camera-password", opened.at("/devices/0/password").asText());
        assertEquals("test-zlm-secret", opened.at("/zlm/secret").asText());
        reject(controller.delete(id));
        nativeApi.shutdown(id).block(WAIT);
        assertFalse(view(id).running());
        controller.delete(id).block(WAIT);
        assertNull(gateways.findById(id).block(WAIT));
        assertFalse(controller.list().any(item -> id.equals(item.id())).block(WAIT));
    }

    @Test
    void failedSipRebindRestoresSavedProfileAndOriginalListener() throws Exception {
        String id = "page-gb";
        var nativeApi = new DeviceGatewayController(gateways, manager, LocalDeviceSessionManager.create(),
                                                    new MockProtocolSupport());
        try (var occupied = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            int port;
            try (var reservation = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
                port = reservation.getLocalPort();
                Profile profile = json.readValue("""
                    {"id":"page-gb","provider":"gb28181-2016","name":"国标一号","bindIp":"127.0.0.1",
                     "advertisedIp":"127.0.0.1","mediaIp":"127.0.0.1","domain":"3402000000",
                     "platformId":"34020000002000000001","devices":[]}
                    """, Profile.class);
                profile.setPort(port);
                controller.create(Mono.just(profile)).block(WAIT);
            }
            nativeApi.startup(id).block(WAIT);
            try {
                var before = manager.getGateway(id).block(WAIT);
                var saved = store.find(id).block(WAIT);
                var original = controller.config(id).block(WAIT);
                assertTrue(before.isStarted());
                assertTrue(saved.enabled());
                assertSipListener(port);

                Profile edit = json.treeToValue(original, Profile.class);
                edit.setPort(occupied.getLocalPort());
                edit.setName("端口冲突");
                reject(controller.update(id, Mono.just(edit)).then());

                assertFalse(before.isStarted());
                assertEquals(saved, store.find(id).block(WAIT));
                assertEquals(original, controller.config(id).block(WAIT));
                assertTrue(view(id).running());
                assertTrue(manager.getGateway(id).block(WAIT).isStarted());
                assertSipListener(port);
            } finally {
                nativeApi.shutdown(id).block(WAIT);
            }
            controller.delete(id).block(WAIT);
            try (var released = new DatagramSocket(new InetSocketAddress("127.0.0.1", port))) {
                assertEquals(port, released.getLocalPort());
            }
        }
    }

    /** 空设备目录中的探测用户应收到 SIP 403，确认原端口确实有应答。 */
    private static void assertSipListener(int port) throws Exception {
        try (var client = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            client.connect(new InetSocketAddress("127.0.0.1", port));
            client.setSoTimeout(3000);
            byte[] request = ("OPTIONS sip:34020000002000000001@3402000000 SIP/2.0\r\n"
                + "Via: SIP/2.0/UDP 127.0.0.1:" + client.getLocalPort() + ";rport;branch=z9hG4bKprobe\r\n"
                + "From: <sip:34020000001320000001@3402000000>;tag=probe\r\n"
                + "To: <sip:34020000002000000001@3402000000>\r\nCall-ID: listener-test\r\n"
                + "CSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
            client.send(new DatagramPacket(request, request.length));
            var response = new DatagramPacket(new byte[2048], 2048);
            client.receive(response);
            String reply = new String(response.getData(), 0, response.getLength(), StandardCharsets.US_ASCII);
            assertTrue(reply.startsWith("SIP/2.0 403 "));
            assertTrue(reply.contains("Call-ID: listener-test"));
        }
    }

    @Test
    void productReferencePreventsDeletionAndSurvivesConfigurationChanges() {
        String id = "store-referenced";
        store.insert(new Row(id, "已引用", GB, null, "sealed-1", false)).block(WAIT);
        var product = new DeviceProductEntity();
        product.setId("video-product");
        product.setName("录像机");
        product.setAccessId(id);
        product.setAccessProvider(GB);
        products.insert(product).block(WAIT);
        store.update(new Row(id, "新名称", GB, null, "sealed-2", true)).block(WAIT);
        assertEquals(id, products.findById(product.getId()).block(WAIT).getAccessId());
        StepVerifier.create(store.delete(id)).expectError(DataReferencedException.class).verify(WAIT);
        assertEquals("sealed-2", store.find(id).block(WAIT).sealed());
        assertEquals(id, products.findById(product.getId()).block(WAIT).getAccessId());
    }

    @Test
    void lookupDetectsForeignGatewayAndListAndWritesStayScopedToVideo() {
        var other = new DeviceGatewayEntity();
        other.setId("store-network");
        other.setName("内网");
        other.setProvider("tcp-server");
        other.setChannel("network");
        other.setTransport("TCP");
        other.setProtocol("tcp");
        other.setState(DeviceGatewayState.disabled);
        other.setConfiguration(Map.of("network", "network-1"));
        gateways.insert(other).block(WAIT);
        String id = other.getId();
        assertEquals(new Row(id, "内网", "tcp-server", null, null, false), store.find(id).block(WAIT));
        var video = new Row(id, "视频网关", GB, null, "sealed-1", false);
        reject(store.insert(video));
        reject(store.update(video));
        reject(store.delete(id));
        store.insert(new Row("list-gb", "国标", GB, null, "sealed-2", false)).block(WAIT);
        store.insert(new Row("list-onvif", "摄像头", ONVIF, null, "sealed-3", false)).block(WAIT);
        var ids = store.list().map(Row::id).collectList().block(WAIT);
        assertTrue(ids.containsAll(List.of("list-gb", "list-onvif")));
        assertFalse(ids.contains(id));
        assertEquals(other.getConfiguration(), gateways.findById(id).block(WAIT).getConfiguration());
    }

    private String seal(String id, String name) {
        String data = "{\"id\":\"" + id + "\",\"provider\":\"onvif\",\"name\":\"" + name + "\"}";
        return cipher.seal(id, ONVIF, data.getBytes(StandardCharsets.UTF_8)).block(WAIT);
    }

    private VideoGateways.View view(String id) {
        return controller.list().filter(row -> id.equals(row.id())).single().block(WAIT);
    }

    private static void reject(Mono<Void> operation) {
        StepVerifier.create(operation)
            .expectErrorSatisfies(error -> assertEquals(409, assertInstanceOf(BusinessException.class, error).getStatus()))
            .verify(WAIT);
    }
}
