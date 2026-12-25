package org.jetlinks.community.media.gateway;

import org.jetlinks.community.security.ProfileCipher;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.nio.file.Path;

@Component
public final class VideoProfileCipher {
    private final ProfileCipher cipher;

    public VideoProfileCipher() {
        this(Path.of(System.getenv().getOrDefault("JETLINKS_MEDIA_KEY_FILE", "./data/media/gateway.key")));
    }

    public VideoProfileCipher(Path file) {
        cipher = new ProfileCipher(file);
    }

    public Mono<String> seal(String gatewayId, String provider, byte[] plaintext) {
        return cipher.seal(gatewayId, provider, plaintext);
    }

    public Mono<byte[]> open(String gatewayId, String provider, String sealed) {
        return cipher.open(gatewayId, provider, sealed);
    }
}
