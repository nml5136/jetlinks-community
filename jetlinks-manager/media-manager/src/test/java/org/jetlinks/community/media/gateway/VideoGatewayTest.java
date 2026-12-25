package org.jetlinks.community.media.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.gateway.DeviceGatewayManager;
import org.jetlinks.community.gateway.GatewayConfiguration;
import org.jetlinks.community.gateway.GatewayState;
import org.jetlinks.community.gateway.supports.DeviceGatewayProperties;
import org.jetlinks.community.gateway.supports.DeviceGatewayPropertiesManager;
import org.jetlinks.community.media.*;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.gb.GbSipServer;
import org.jetlinks.community.media.onvif.OnvifClient;
import org.jetlinks.community.media.provision.VideoProvisioner;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.jetlinks.community.media.zlm.ZlmProperties;
import org.jetlinks.core.ProtocolSupport;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.DatagramSocket;
import java.net.InetAddress;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Native provider registration, lifecycle, encrypted page settings and H2 binding reconciliation. */
@Timeout(20)
class VideoGatewayTest {
    private final DeviceGatewayPropertiesManager properties = mock(DeviceGatewayPropertiesManager.class);
    private final OnvifClient onvif = mock(OnvifClient.class);
    private final VideoSessions sessions = mock(VideoSessions.class);
    private final VideoProvisioner platform = mock(VideoProvisioner.class);
    private final VideoGatewaySettings.Profile profile = new VideoGatewaySettings.Profile();
    private final VideoGatewaySettings.Endpoint nvr = new VideoGatewaySettings.Endpoint();
    private final DeviceGatewayProperties saved = new DeviceGatewayProperties();
    private final AtomicReference<List<OnvifClient.Channel>> channels = new AtomicReference<>();
    private final ZlmClient media = new ZlmClient(new ZlmProperties());
    private AnnotationConfigApplicationContext context;
    private VideoGateways gateways;
    private VideoBindingService bindings;
    private DeviceGatewayManager manager;

    @BeforeEach
    void setup(@org.junit.jupiter.api.io.TempDir java.nio.file.Path temp) {
        context = new AnnotationConfigApplicationContext();
        context.registerBean(DeviceGatewayPropertiesManager.class, () -> properties);
        context.registerBean(VideoDirectory.class, () -> new VideoDirectory(platform,
            context.getBean(VideoBindingService.class), sessions, media));
        context.registerBean(OnvifClient.class, () -> onvif);
        var store = mock(VideoGatewayStore.class);
        when(store.find(anyString())).thenReturn(Mono.empty());
        when(store.insert(any())).thenAnswer(call -> {
            VideoGatewayStore.Row row = call.getArgument(0);
            saved.setConfiguration(Map.of(VideoGatewayStore.KEY, row.sealed()));
            when(store.list()).thenReturn(Flux.just(row));
            return Mono.empty();
        });
        context.registerBean(VideoProfileCipher.class, () -> new VideoProfileCipher(temp.resolve("key")));
        context.registerBean(VideoGatewayStore.class, () -> store);
        context.register(VideoGateways.class, VideoGatewayProfiles.class);
        context.register(VideoBindingServiceTest.Database.class, R2dbcSqlExecutorConfiguration.class,
                         VideoGatewayConfiguration.class, GatewayConfiguration.class);
        context.refresh();
        manager = context.getBean(DeviceGatewayManager.class);
        bindings = context.getBean(VideoBindingService.class);
        when(context.getBean(VideoDeviceAdapter.class).validate(any())).thenReturn(Mono.empty());
        when(context.getBean(VideoDeviceAdapter.class).report(any(), anyString(), any(), anyLong())).thenReturn(Mono.empty());
        when(context.getBean(ZlmClient.class).sources()).thenReturn(Set.of("hand"));
        when(context.getBean(ZlmClient.class).stop(anyString())).thenReturn(Mono.empty());
        when(platform.verifyDevice(anyString(), anyString(), anyBoolean())).thenReturn(Mono.empty());
        when(platform.verifyChildProduct(anyString())).thenReturn(Mono.empty());
        when(platform.ensureChild(anyString(), anyString(), anyString(), anyString(), anyBoolean())).thenReturn(Mono.empty());
        when(sessions.online(any(), anyString())).thenReturn(Mono.empty());
        when(sessions.offline(any(), anyString())).thenReturn(Mono.empty());
        when(sessions.child(any(), anyString(), anyString(), anyBoolean())).thenReturn(Mono.empty());
        when(sessions.count(any(), anyString(), anyInt(), any())).thenReturn(Mono.empty());
        when(onvif.catalog(any(), any(), any())).thenReturn(Mono.fromSupplier(channels::get));
        nvr.setDeviceId("nvr01");
        nvr.setChildProductId("cameras");
        nvr.setUsername("admin");
        nvr.setPassword("fixture-password");
        nvr.setEndpoint("http://127.0.0.1/device");
        profile.setDevices(List.of(nvr));
        profile.setProvider("onvif");
        profile.setRefreshSeconds(600);
        saved.setId("site");
        saved.setProvider("onvif");
        when(properties.getProperties("site")).thenReturn(Mono.just(saved));
        profile.setId("site");
        profile.setName("测试网关");
        gateways = context.getBean(VideoGateways.class);
    }

    @AfterEach
    void close() {
        if (manager != null) {
            manager.shutdown("site").block();
        }
        context.close();
    }

    private OnvifClient.Channel channel(String id) {
        return new OnvifClient.Channel(id, "入口 " + id, "rtsp://admin:fixture-password@127.0.0.1/" + id);
    }

    private VideoBindingView binding(String channel) {
        return bindings.list().filter(row -> Objects.equals(row.channelId(), channel)).single().block();
    }

    private void configure() {
        if (saved.getConfiguration().isEmpty()) {
            context.getBean(VideoGatewayProfiles.class).create(profile).block();
        }
    }

    private VideoGateway start() {
        configure();
        manager.start("site").block();
        return (VideoGateway) manager.getGateway("site").block();
    }

    private void awaitSync() {
        Flux.interval(Duration.ofMillis(20)).filter(t -> "已同步".equals(
            gateways.running.get("site").devices().get(0).status())).next().block(Duration.ofSeconds(5));
    }

    @Test
    void automaticAndConcurrentSyncResumeWithoutReplacingManualDisabledOrMissingDevices() throws Exception {
        assertInstanceOf(ProtocolSupport.class, manager.getProvider("onvif").orElseThrow());
        assertEquals("ONVIF", manager.getProvider("onvif").orElseThrow().getTransport().getId());
        nvr.setChildren(Map.of("02", "existing"));
        bindings.save(null, new VideoBinding("manual", "nvr01", "03", "hand", true, 0)).block();
        channels.set(List.of(channel("01:A"), channel("02"), channel("03")));
        VideoGateway gateway = start();
        awaitSync();
        String json = new ObjectMapper().writeValueAsString(gateways.list().single().block());
        assertFalse(json.contains("fixture-password") || json.contains("127.0.0.1"));
        var initial = binding("01:A");
        assertEquals(PullMode.onDemand, initial.pullMode());
        bindings.setPullMode(initial.deviceId(), initial.version(), PullMode.continuous).block();
        assertTrue(initial.deviceId().startsWith("cam-"));
        assertTrue(media.managed(initial.sourceId()));
        assertEquals("existing", binding("02").deviceId());
        assertEquals("hand", binding("03").sourceId());
        verify(platform).ensureChild("nvr01", "cameras", "existing", "入口 02", true);
        Flux.range(0, 4).flatMap(i -> gateways.sync("site")).then().block();
        assertEquals(initial.version(), binding("01:A").version());
        assertEquals(PullMode.continuous, binding("01:A").pullMode());
        assertEquals(3L, bindings.list().count().block());
        var off = bindings.save(initial.deviceId(), new VideoBinding(initial.deviceId(), "nvr01", "01:A",
            initial.sourceId(), false, initial.version())).block();
        channels.set(List.of(channel("02")));
        gateways.sync("site").block();
        verify(sessions).offline(gateway, initial.deviceId());
        assertFalse(media.managed(initial.sourceId()));
        assertEquals(off.version(), binding("01:A").version());
        assertThrows(BusinessException.class, () -> bindings.save(null,
            new VideoBinding("steal", null, null, initial.sourceId(), true, 0)).block());
        gateway.pause().block();
        assertEquals(GatewayState.paused, gateway.getState());
        assertThrows(BusinessException.class, () -> gateways.sync("site").block());
        channels.set(List.of(channel("01:A")));
        start();
        awaitSync();
        assertFalse(binding("01:A").enabled());
        assertEquals(PullMode.continuous, binding("01:A").pullMode());
        manager.reload("site").block();
        assertFalse(gateway.isAlive());
        awaitSync();
        assertEquals(off.version(), binding("01:A").version());
    }

    @Test
    void preflightsCollisionsAndIsolatesIndividualChannelFailures() {
        nvr.setAutoCreate(false);
        nvr.setChildren(Map.of("01", "taken", "02", "bad", "04", "ok"));
        bindings.save(null, new VideoBinding("taken", "other", "01", "hand", true, 0)).block();
        when(platform.ensureChild(anyString(), anyString(), eq("bad"), anyString(), eq(false)))
            .thenReturn(Mono.error(new BusinessException("子设备已绑定其他网关", 409)));
        channels.set(List.of(channel("01"), channel("02"), channel("03"), channel("04")));
        VideoGateway gateway = start();
        awaitSync();
        var results = gateway.devices().get(0).channels();
        verify(platform, never()).ensureChild(anyString(), anyString(), eq("taken"), anyString(), anyBoolean());
        assertEquals("other", binding("01").parentId());
        assertTrue(results.get(1).status().contains("其他网关"));
        assertNull(results.get(2).deviceId());
        assertEquals("ok", binding("04").deviceId());
        assertEquals(2L, bindings.list().count().block());
    }

    @Test
    void unavailableOnvifInputsDoNotCreateEmptySlotsOrStopOtherChannels() {
        channels.set(List.of(new OnvifClient.Channel("empty", "空槽位", null), channel("good")));
        var gateway = start();
        awaitSync();
        assertEquals(2, gateway.devices().get(0).channels().size());
        assertNull(gateway.devices().get(0).channels().get(0).deviceId());
        assertTrue(media.managed(binding("good").sourceId()));
        assertEquals(1L, bindings.list().count().block());
    }

    @Test
    void directCameraAndDisabledGatewayDoNotCreateChildren() {
        nvr.setChildProductId(null);
        channels.set(List.of(channel("src")));
        var provider = manager.getProvider("onvif").orElseThrow();
        var unknown = new DeviceGatewayProperties();
        unknown.setId("another");
        assertThrows(BusinessException.class, () -> provider.createDeviceGateway(unknown).block());
        assertThrows(BusinessException.class, () -> gateways.discover("unknown").block());
        configure();
        provider.createDeviceGateway(saved).block();
        verifyNoInteractions(onvif);
        start();
        awaitSync();
        assertEquals("nvr01", binding(null).deviceId());
        assertNull(binding(null).parentId());
        verify(platform, never()).ensureChild(any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void authenticatedCatalogUsesGbChannelIdentityAndOfflineNeverDeletesBindings() throws Exception {
        try (var port = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            profile.setPort(port.getLocalPort());
        }
        String external = "34020000001110000001";
        nvr.setExternalId(external);
        profile.setProvider("gb28181-2016");
        profile.setPlatformId("34020000002000000001");
        profile.setDomain("3402000000");
        profile.setBindIp("127.0.0.1");
        profile.setAdvertisedIp("127.0.0.1");
        profile.setMediaIp("127.0.0.1");
        saved.setProvider(profile.getProvider());
        VideoGateway gateway = start();
        String code = "34020000001320000001";
        var items = List.of(new GbSipServer.Item(code, "停车场", true),
                            new GbSipServer.Item("34020000001320000002", "未使用", false),
                            new GbSipServer.Item("34020000001340000001", "报警输入", true),
                            new GbSipServer.Item("34020000001370000001", "语音输出", true));
        gateway.catalog(external, items).block();
        assertEquals(0L, bindings.list().count().block());
        gateway.online(external).then(gateway.catalog(external, items)).block();
        var bound = binding(code);
        verify(sessions).count(gateway, "nvr01", 2, 1);
        assertTrue(media.managed(bound.sourceId()));
        assertEquals(1L, bindings.list().count().block());
        gateway.catalog(external, List.of(new GbSipServer.Item(code, "停车场", false))).block();
        verify(sessions).child(gateway, "nvr01", bound.deviceId(), false);
        assertFalse(media.managed(bound.sourceId()));
        gateway.catalog(external, items).block();
        assertTrue(media.managed(bound.sourceId()));
        gateway.offline(external).block();
        assertFalse(media.managed(bound.sourceId()));
        assertEquals(bound.version(), binding(code).version());
        gateway.online(external).then(gateway.catalog(external, items)).block();
        assertEquals(bound.version(), binding(code).version());
    }
}
