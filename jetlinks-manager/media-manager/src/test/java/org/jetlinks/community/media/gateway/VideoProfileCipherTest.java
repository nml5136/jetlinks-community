package org.jetlinks.community.media.gateway;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class VideoProfileCipherTest {
    private static final String ID = "gateway-01";
    private static final String PROVIDER = "onvif";
    private static final byte[] PROFILE = "测试口令-test-secret".getBytes(StandardCharsets.UTF_8);

    @TempDir
    Path directory;

    private Path file() {
        return directory.resolve("media/gateway.key");
    }

    @Test
    void lazyCreationUsesPrivatePermissionsAndSurvivesRestartWithReadOnlyKey() throws IOException {
        var cipher = new VideoProfileCipher(file());
        Mono<String> seal = cipher.seal(ID, PROVIDER, PROFILE);
        assertFalse(Files.exists(file().getParent()));
        String first = seal.doOnNext(value -> assertFalse(Schedulers.isInNonBlockingThread()))
                           .subscribeOn(Schedulers.parallel()).block();
        assertTrue(first.startsWith("v1."));
        assertFalse(first.contains("test-secret"));
        assertNotEquals(first, seal.block());
        assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(file())));
        assertEquals("rwx------", PosixFilePermissions.toString(Files.getPosixFilePermissions(file().getParent())));
        byte[] saved = Files.readAllBytes(file());
        Files.setPosixFilePermissions(file(), PosixFilePermissions.fromString("r--------"));
        var restarted = new VideoProfileCipher(file());
        assertArrayEquals(PROFILE, restarted.open(ID, PROVIDER, first).block());
        String second = restarted.seal(ID, PROVIDER, PROFILE).block();
        assertArrayEquals(PROFILE, cipher.open(ID, PROVIDER, second).block());
        assertArrayEquals(saved, Files.readAllBytes(file()));
    }

    @Test
    void concurrentInitializersPublishOneCompleteKeyAcrossInstances() throws IOException {
        List<String> envelopes = Flux.range(0, 32)
            .flatMap(i -> new VideoProfileCipher(file()).seal(ID, PROVIDER, PROFILE), 16)
            .collectList().block();
        assertEquals(32, new HashSet<>(envelopes).size());
        var restarted = new VideoProfileCipher(file());
        for (String sealed : envelopes) {
            assertArrayEquals(PROFILE, restarted.open(ID, PROVIDER, sealed).block());
        }
        try (var files = Files.list(file().getParent())) {
            assertEquals(List.of(file()), files.toList());
        }
    }

    @Test
    void rejectsTamperingAndAmbiguousGatewayProviderPairs() {
        var cipher = new VideoProfileCipher(file());
        String sealed = cipher.seal(ID, PROVIDER, PROFILE).block();
        rejected(cipher.open("other", PROVIDER, sealed));
        rejected(cipher.open(ID, "gb28181-2016", sealed));
        rejected(cipher.open(ID + "on", "vif", sealed));
        rejected(cipher.open(ID, PROVIDER, sealed.replaceFirst("v1", "v2")));
        rejected(cipher.open(ID, PROVIDER, sealed.substring(0, 20)
            + (sealed.charAt(20) == 'A' ? 'B' : 'A') + sealed.substring(21)));
        rejected(cipher.open(ID, PROVIDER, "v1.test-secret!"));
        rejected(cipher.open(ID, PROVIDER, "v1.AA"));
        assertArrayEquals(PROFILE, cipher.open(ID, PROVIDER, sealed).block());
    }

    @Test
    void neverRecreatesMissingKeysWhileReadingOrOverwritesCorruption() throws IOException {
        var cipher = new VideoProfileCipher(file());
        String sealed = cipher.seal(ID, PROVIDER, PROFILE).block();
        byte[] original = Files.readAllBytes(file());
        Files.delete(file());
        var withoutMount = new VideoProfileCipher(file());
        rejected(withoutMount.open(ID, PROVIDER, sealed));
        rejected(withoutMount.seal(ID, PROVIDER, PROFILE));
        rejected(cipher.seal(ID, PROVIDER, PROFILE));
        assertFalse(Files.exists(file()));
        byte[] altered = original.clone();
        altered[0] ^= 1;
        for (byte[] broken : List.of(altered, new byte[0])) {
            Files.write(file(), broken);
            Files.setPosixFilePermissions(file(), PosixFilePermissions.fromString("rw-------"));
            var restarted = new VideoProfileCipher(file());
            rejected(restarted.open(ID, PROVIDER, sealed));
            rejected(restarted.seal(ID, PROVIDER, PROFILE));
            assertArrayEquals(broken, Files.readAllBytes(file()));
        }
        Files.write(file(), original);
        assertArrayEquals(PROFILE, cipher.open(ID, PROVIDER, sealed).block());
        assertArrayEquals(PROFILE, withoutMount.open(ID, PROVIDER, sealed).block());
    }

    @Test
    void refusesPublicFilesSymbolicLinksAndKeySwaps() throws IOException {
        var cipher = new VideoProfileCipher(file());
        String sealed = cipher.seal(ID, PROVIDER, PROFILE).block();
        Files.setPosixFilePermissions(file(), PosixFilePermissions.fromString("rw-r-----"));
        rejected(cipher.open(ID, PROVIDER, sealed));
        Files.setPosixFilePermissions(file(), PosixFilePermissions.fromString("rw-------"));
        Path link = directory.resolve("alternate.key");
        Files.createSymbolicLink(link, file());
        rejected(new VideoProfileCipher(link).open(ID, PROVIDER, sealed));
        Files.delete(file());
        var replacement = new VideoProfileCipher(file());
        replacement.seal(ID, PROVIDER, PROFILE).block();
        rejected(replacement.open(ID, PROVIDER, sealed));
        rejected(cipher.seal(ID, PROVIDER, PROFILE));
    }

    private void rejected(Mono<?> operation) {
        IllegalStateException failure = assertThrows(IllegalStateException.class, operation::block);
        assertNull(failure.getCause());
        assertFalse(failure.getMessage().contains("test-secret"));
        assertFalse(failure.getMessage().contains(file().toString()));
    }
}
