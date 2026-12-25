package org.jetlinks.community.media;

import org.hswebframework.web.exception.BusinessException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class PreviewTranscoderTest {
    private static Flux<DataBuffer> stream() {
        return Flux.concat(Flux.just(DefaultDataBufferFactory.sharedInstance.wrap(new byte[]{1})), Flux.never());
    }

    @Test
    void noProcessForNativeDeniedOrInvalidRequests() {
        var transcoder = new PreviewTranscoder("not-installed-test-ffmpeg", 1);
        var source = stream();
        assertSame(source, transcoder.preview(source, null));
        StepVerifier.create(transcoder.preview(source, "-i http://example.org"))
            .expectError(BusinessException.class).verify();
        var denied = new BusinessException("无权访问", 403);
        StepVerifier.create(transcoder.preview(Flux.error(denied), "h264"))
            .expectErrorMatches(e -> e == denied).verify();
        StepVerifier.create(transcoder.preview(Flux.empty(), "audio")).verifyComplete();
        for (String mode : new String[]{"audio", "h264"}) {
            StepVerifier.create(transcoder.preview(stream(), mode))
                .expectErrorMatches(e -> e instanceof BusinessException && e.getMessage().contains("FFmpeg"))
                .verify(Duration.ofSeconds(5));
        }
    }

    @Test
    @EnabledOnOs({OS.LINUX, OS.MAC})
    void cancellationClosesBothDirectionsAndReapsTheProcess(@TempDir Path temp) throws Exception {
        var executable = temp.resolve("preview");
        // A controllable pipe reader reports its PID, then blocks on stdin until the viewer closes.
        Files.writeString(executable, "#!/bin/sh\nprintf '%s' \"$$\"\nexec cat >/dev/null\n");
        Files.setPosixFilePermissions(executable, PosixFilePermissions.fromString("rwx------"));
        var transcoder = new PreviewTranscoder(executable.toString(), 1);
        var process = new AtomicReference<ProcessHandle>();
        var cancelled = new AtomicBoolean();
        StepVerifier.create(transcoder.preview(stream().doOnCancel(() -> cancelled.set(true)), "audio"))
            .assertNext(buffer -> {
                long pid = Long.parseLong(buffer.toString(StandardCharsets.UTF_8));
                process.set(ProcessHandle.of(pid).orElseThrow());
                assertTrue(process.get().isAlive());
            })
            .then(() -> StepVerifier.create(transcoder.preview(stream(), "h264"))
                .expectErrorMatches(e -> e instanceof BusinessException && e.getMessage().contains("并发"))
                .verify(Duration.ofSeconds(3)))
            .thenCancel()
            .verify(Duration.ofSeconds(6));
        process.get().onExit().get(5, TimeUnit.SECONDS);
        assertFalse(process.get().isAlive());
        assertTrue(cancelled.get());
    }
}
