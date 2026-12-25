package org.jetlinks.community.media.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.gateway.DeviceGatewayManager;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Profile;
import org.jetlinks.community.media.gateway.VideoGatewayStore.Row;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;

import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VideoGatewaySettingsTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String FORM = """
        {"id":"north","name":"北区","provider":"onvif","bindIp":"192.0.2.10",
         "zlm":{"baseUrl":"https://192.0.2.11:9443","app":"north","secret":"zlm-test-secret"},
         "devices":[{"deviceId":"recorder","endpoint":"https://192.0.2.12/onvif/device_service",
           "childProductId":"camera-child","username":"user","password":"ipc-test-password",
           "children":{"VideoSource_1":"CAM-01"}}]}
        """;
    private final DeviceGatewayManager manager = mock(DeviceGatewayManager.class);
    private final VideoGatewayStore store = mock(VideoGatewayStore.class);
    private final AtomicReference<Row> row = new AtomicReference<>();
    private VideoGatewayProfiles profiles;
    private VideoGatewayController controller;

    @BeforeEach
    void setup(@TempDir Path temp) {
        profiles = new VideoGatewayProfiles(store, new VideoProfileCipher(temp.resolve("key")), manager);
        controller = new VideoGatewayController(mock(VideoGateways.class), profiles);
        when(store.find("north")).thenReturn(Mono.defer(() -> Mono.justOrEmpty(row.get())));
        when(store.insert(any())).thenAnswer(call -> Mono.fromRunnable(() -> row.set(call.getArgument(0))));
        when(store.update(any())).thenAnswer(call -> Mono.fromRunnable(() -> row.set(call.getArgument(0))));
        when(manager.shutdown("north")).thenReturn(Mono.empty());
        when(manager.reload("north")).thenReturn(Mono.empty());
    }

    private JsonNode save() throws Exception {
        return controller.create(Mono.just(JSON.readValue(FORM, Profile.class))).block();
    }

    private Profile form() throws Exception {
        return JSON.treeToValue(controller.config("north").block(), Profile.class);
    }

    @Test
    void editingWithoutSecretsKeepsCredentialsAndChecksVersion() throws Exception {
        JsonNode response = save();
        assertEquals(response, controller.config("north").block());
        assertTrue(response.at("/devices/0/passwordSet").asBoolean());
        assertTrue(response.at("/zlm/secretSet").asBoolean());
        assertTrue(response.at("/devices/0/password").isMissingNode());
        assertTrue(response.at("/zlm/secret").isMissingNode());
        assertFalse(row.get().sealed().contains("ipc-test-password"));
        assertFalse(row.get().sealed().contains("zlm-test-secret"));
        Profile edit = form();
        Profile stale = form();
        edit.setName("北区入口");
        var result = controller.update("north", Mono.just(edit)).block();
        assertNotEquals(response.get("version"), result.get("version"));
        assertEquals("北区入口", result.path("name").textValue());
        var loaded = profiles.read("north").block();
        assertEquals("ipc-test-password", loaded.getDevices().get(0).getPassword());
        assertEquals("zlm-test-secret", loaded.getZlm().getSecret());
        assertEquals("CAM-01", loaded.getDevices().get(0).getChildren().get("VideoSource_1"));
        assertEquals(409, assertThrows(BusinessException.class,
            () -> controller.update("north", Mono.just(stale)).block()).getStatus());
        verify(manager).shutdown("north");
    }

    @Test
    void doesNotForwardStoredSecretsToNewDeviceOrServer() throws Exception {
        save();
        Row old = row.get();
        var redirected = form();
        redirected.getDevices().get(0).setEndpoint("http://192.0.2.13/device");
        assertThrows(BusinessException.class, () -> profiles.update("north", redirected).block());
        var server = form();
        server.getZlm().setBaseUrl("https://192.0.2.100");
        assertThrows(BusinessException.class, () -> profiles.update("north", server).block());
        server.getZlm().setSecret("replacement");
        assertThrows(BusinessException.class, () -> profiles.update("north", server).block());
        assertEquals(old, row.get());
        redirected.getDevices().get(0).setClearPassword(true);
        assertFalse(profiles.update("north", redirected).block().at("/devices/0/passwordSet").asBoolean());
        assertNull(profiles.read("north").block().getDevices().get(0).getPassword());
    }

    @Test
    void failedReloadRestoresThePreviousEncryptedConfiguration() throws Exception {
        save();
        var current = row.get();
        Row active = new Row("north", current.name(), "onvif", null, current.sealed(), true);
        row.set(active);
        var edit = form();
        edit.setRefreshSeconds(45);
        when(manager.reload("north")).thenReturn(Mono.error(new IllegalStateException("bind")), Mono.empty());
        assertThrows(BusinessException.class, () -> profiles.update("north", edit).block());
        assertEquals(active, row.get());
        verify(manager, times(2)).reload("north");
    }

    @Test
    void supportsEmptyNewGatewayAndConfiguringExistingNativeGateway() throws Exception {
        Row existing = new Row("north", "既有网关", "onvif", null, null, false);
        row.set(existing);
        var profile = form();
        assertTrue(profile.getDevices().isEmpty());
        assertThrows(BusinessException.class, () -> profiles.create(profile).block());
        var result = profiles.update("north", profile).block();
        assertNotNull(row.get().sealed());
        assertTrue(result.get("devices").isEmpty());
        var edited = form();
        edited.setProvider("gb28181-2016");
        assertThrows(BusinessException.class, () -> profiles.update("north", edited).block());
    }

    @Test
    void validatesAddressesSipParametersAndMappingConflictsBeforeWriting() throws Exception {
        for (String endpoint : new String[]{"rtsp://192.0.2.12", "http://user:password@192.0.2.12",
                                            "http://192.0.2.12/token?secret=abc", "file:///test"}) {
            var invalid = JSON.readValue(FORM, Profile.class);
            invalid.getDevices().get(0).setEndpoint(endpoint);
            assertThrows(BusinessException.class, () -> profiles.create(invalid).block());
        }
        var duplicate = JSON.readValue(FORM, Profile.class);
        duplicate.getDevices().get(0).setChildren(java.util.Map.of("a", "cam", "b", "cam"));
        assertThrows(BusinessException.class, () -> profiles.create(duplicate).block());
        var gb = JSON.readValue("""
            {"id":"north","name":"北区","provider":"gb28181-2016","domain":"3402000000",
             "platformId":"34020000002000000001","port":5060,"advertisedPort":65060,
             "bindIp":"0.0.0.0","advertisedIp":"192.0.2.30","mediaIp":"192.0.2.31",
             "devices":[{"deviceId":"nvr","externalId":"34020000001110000001","password":"test-only"}]}
            """, Profile.class);
        gb.setPort(0);
        assertThrows(BusinessException.class, () -> profiles.create(gb).block());
        verify(store, never()).insert(any());
        gb.setPort(5060);
        assertEquals(65060, profiles.create(gb).block().path("advertisedPort").asInt());
        assertEquals("34020000001110000001", form().getDevices().get(0).getExternalId());
    }
}
