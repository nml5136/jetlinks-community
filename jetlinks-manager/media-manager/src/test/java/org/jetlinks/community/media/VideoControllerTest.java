package org.jetlinks.community.media;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.ReactiveAuthenticationManager;
import org.hswebframework.web.authorization.token.UserToken;
import org.hswebframework.web.authorization.token.UserTokenManager;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VideoControllerTest {
    private final VideoMonitor monitor = mock(VideoMonitor.class);
    private final VideoBindingService bindings = mock(VideoBindingService.class);
    private final UserTokenManager tokens = mock(UserTokenManager.class);
    private final ReactiveAuthenticationManager auth = mock(ReactiveAuthenticationManager.class);
    private final ObjectMapper mapper = new ObjectMapper();
    private final VideoController api = new VideoController(bindings, monitor, mock(ZlmClient.class),
        mock(VideoDeviceAdapter.class), tokens, auth, mapper);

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
    void unwrappedMediaEndpointsReturnBytesAndDisableCaching() {
        var client = WebTestClient.bindToController(api).build();
        byte[] jpg = {(byte) 255, (byte) 216, 1, (byte) 255, (byte) 217};
        when(monitor.snapshot("cam")).thenReturn(Mono.just(jpg));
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
