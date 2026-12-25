package org.jetlinks.community.media;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.ReactiveAuthenticationManager;
import org.hswebframework.web.authorization.token.UserToken;
import org.hswebframework.web.authorization.token.UserTokenManager;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.provision.VideoProvisioner;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VideoControllerTest {
    private final VideoMonitor monitor = mock(VideoMonitor.class);
    private final VideoBindingService bindings = mock(VideoBindingService.class);
    private final VideoProvisioner platform = mock(VideoProvisioner.class);
    private final UserTokenManager tokens = mock(UserTokenManager.class);
    private final ReactiveAuthenticationManager auth = mock(ReactiveAuthenticationManager.class);
    private final ObjectMapper mapper = new ObjectMapper();
    private final VideoController api = new VideoController(bindings, monitor, mock(ZlmClient.class),
        mock(VideoDeviceAdapter.class), tokens, auth, mapper, new PreviewTranscoder("ffmpeg", 1), platform);

    @Test
    void listLooksUpBoundNamesInOneBatchWithoutDroppingMissingDevicesOrChangingProbeState() {
        var child = VideoBindingView.of(new VideoBinding("cam-1", "nvr", "01", "east", true, 2), "healthy", null, 42);
        var direct = VideoBindingView.of(new VideoBinding("cam-2", null, null, "west", false, 3), "idle", null, 0);
        when(bindings.list()).thenReturn(Flux.just(child, direct));
        when(platform.deviceNames(List.of("cam-1", "cam-2"))).thenReturn(Mono.just(Map.of("cam-1", "东门")));
        WebTestClient.bindToController(api).build().get().uri("/media/bindings").exchange().expectStatus().isOk()
            .expectBody().jsonPath("$[0].deviceName").isEqualTo("东门")
            .jsonPath("$[0].deviceId").isEqualTo("cam-1")
            .jsonPath("$[0].checkedAt").isEqualTo(42)
            .jsonPath("$[1].deviceId").isEqualTo("cam-2")
            .jsonPath("$[1].deviceName").doesNotExist();
        verify(platform).deviceNames(List.of("cam-1", "cam-2"));
        verifyNoMoreInteractions(platform);
    }

    @Test
    void rejectsArbitraryEndpointsAndCoercionBeforeWriting() {
        var input = mapper.createObjectNode().put("deviceId", "cam").put("enabled", true)
            .put("sourceId", "camera").put("version", 0).put("url", "rtsp://unexpected");
        StepVerifier.create(api.create(Mono.just(input))).expectError(BusinessException.class).verify();
        input.remove("url");
        input.put("channelId", 1);
        StepVerifier.create(api.create(Mono.just(input))).expectError(BusinessException.class).verify();
        input.remove("channelId");
        input.put("version", 1.5);
        StepVerifier.create(api.create(Mono.just(input))).expectError(BusinessException.class).verify();
        verifyNoInteractions(bindings);
    }

    @Test
    void modeIsConfigurableAtCreationAndSeparatelyFromTheBinding() {
        var client = WebTestClient.bindToController(api).build();
        var binding = new VideoBinding("cam", null, null, "north", true, 0);
        var row = VideoBindingView.of(binding, "idle", null, 0);
        when(bindings.save(null, binding, PullMode.onDemand)).thenReturn(Mono.just(row.withPolicy(PullMode.onDemand, false)));
        client.post().uri("/media/bindings").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("deviceId", "cam", "sourceId", "north", "enabled", true, "version", 0, "pullMode", "onDemand"))
            .exchange().expectStatus().isOk().expectBody().jsonPath("$.pullMode").isEqualTo("onDemand");
        when(bindings.setPullMode("cam", 7, PullMode.continuous)).thenReturn(Mono.just(row.withPolicy(PullMode.continuous, true)));
        client.put().uri("/media/bindings/cam/pull-mode?version=7&mode=continuous")
            .exchange().expectStatus().isOk().expectBody().jsonPath("$.keepAlive").isEqualTo(true);
        assertThrows(BusinessException.class, () -> api.setPullMode("cam", 7, "arbitrary"));
        verify(bindings).save(null, binding, PullMode.onDemand);
        verify(bindings).setPullMode("cam", 7, PullMode.continuous);
        verifyNoMoreInteractions(bindings);
    }

    @Test
    void unwrappedMediaEndpointsReturnBytesAndDisableCaching() {
        var client = WebTestClient.bindToController(api).build();
        byte[] jpg = {(byte) 255, (byte) 216, 1, (byte) 255, (byte) 217};
        when(monitor.snapshot("cam")).thenReturn(Mono.just(jpg));
        when(monitor.thumbnail("cam")).thenReturn(Mono.just(jpg));
        client.get().uri("/media/bindings/cam/snapshot.jpg?existingOnly=true").exchange().expectStatus().isOk();
        verify(monitor).thumbnail("cam");
        verify(monitor, never()).snapshot(anyString());
        client.get().uri("/media/bindings/cam/snapshot.jpg").exchange().expectStatus().isOk()
            .expectHeader().contentType(MediaType.IMAGE_JPEG).expectHeader().valueEquals("Cache-Control", "no-store")
            .expectBody().consumeWith(body -> assertArrayEquals(jpg, body.getResponseBody()));

        var factory = DefaultDataBufferFactory.sharedInstance;
        when(monitor.live("cam")).thenReturn(Flux.just(factory.wrap(new byte[]{0, 1}), factory.wrap(new byte[]{2, 3})));
        client.get().uri("/media/bindings/cam/live.mp4").header("X-Access-Token", "session")
            .exchange().expectStatus().isOk().expectHeader().contentType("video/mp4")
            .expectHeader().valueEquals("Cache-Control", "no-store")
            .expectBody().consumeWith(body -> assertArrayEquals(new byte[]{0, 1, 2, 3}, body.getResponseBody()));
    }

    @Test
    void revocationAndLogoutTerminateAnOpenReaderEvenWithoutAnotherPlayerAction() {
        var session = mock(UserToken.class);
        var viewer = mock(Authentication.class);
        when(tokens.getByToken("session")).thenReturn(Mono.just(session));
        when(session.getUserId()).thenReturn("viewer");
        when(session.isNormal()).thenReturn(true);
        when(auth.getByUserId("viewer")).thenReturn(Mono.just(viewer));
        when(viewer.hasPermission("video-binding", "play")).thenReturn(true, false);
        StepVerifier.withVirtualTime(() -> Flux.never().takeUntilOther(api.revoked("session")))
            .expectSubscription().expectNoEvent(Duration.ofSeconds(19))
            .thenAwait(Duration.ofSeconds(1)).verifyComplete();
        when(tokens.getByToken("session")).thenReturn(Mono.empty());
        StepVerifier.withVirtualTime(() -> api.revoked("session"))
            .thenAwait(Duration.ofSeconds(10)).expectNext(false).verifyComplete();
    }
}
