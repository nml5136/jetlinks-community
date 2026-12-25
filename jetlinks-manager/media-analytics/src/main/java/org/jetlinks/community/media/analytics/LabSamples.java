package org.jetlinks.community.media.analytics;

import lombok.RequiredArgsConstructor;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import static org.jetlinks.community.media.analytics.AnalyticsAccess.invalid;
import static org.jetlinks.community.media.analytics.AnalyticsProperties.Sample;
import static org.jetlinks.community.media.analytics.AnalyticsProperties.Space;
import static org.jetlinks.community.media.analytics.AnalyticsProperties.has;

/** Optional laboratory ingest. Only normalized local H.264 samples enter the test registry. */
@Service
@RequiredArgsConstructor
final class LabSamples {
    private static final long LIMIT = 100L * 1024 * 1024;
    private static final Pattern REF = Pattern.compile("sample-[a-f0-9]{32}");
    private final Semaphore slots = new Semaphore(2);
    private final AnalyticsProperties properties;

    static boolean enabled(Space space) {
        return has(space.getSampleDirectory()) && has(space.getSourcesDirectory());
    }

    static Mono<Void> authorize(Space space, String ref) {
        if (!enabled(space) || !REF.matcher(ref).matches()) return AnalyticsSources.missing();
        return Mono.fromCallable(() -> media(space, ref)).subscribeOn(Schedulers.boundedElastic())
            .filter(file -> Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS))
            .switchIfEmpty(Mono.error(new BusinessException("样本已不可用", 409)))
            .flatMap(file -> AnalyticsSources.write(space.getSourcesDirectory(), ref, file.toUri().toASCIIString(), true));
    }

    private static Path media(Space space, String ref) throws java.io.IOException {
        return Path.of(space.getSampleDirectory()).toRealPath().resolve(ref + ".mp4");
    }

    /** A browser can open only normalized laboratory clips. Never dereference a V4 URI or caller path. */
    Mono<Void> stream(String ref, ServerHttpResponse out) {
        var space = properties.space("test");
        if (!properties.configured("test") || !enabled(space) || !REF.matcher(ref).matches()) {
            return AnalyticsSources.missing();
        }
        return Mono.fromCallable(() -> {
            var path = media(space, ref);
            if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > LIMIT * 2 + 1024 * 1024) {
                throw new BusinessException("样本已不可用", 404);
            }
            return path;
        }).subscribeOn(Schedulers.boundedElastic()).flatMap(path -> {
            var headers = out.getHeaders();
            headers.setContentType(MediaType.valueOf("video/mp4"));
            headers.setCacheControl(CacheControl.noStore());
            headers.set("X-Content-Type-Options", "nosniff");
            return out.writeWith(DataBufferUtils.read(path, out.bufferFactory(), 64 * 1024,
                    java.nio.file.StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release));
        }).onErrorMap(e -> !(e instanceof BusinessException), e -> new BusinessException("样本读取失败", 503));
    }

    Mono<List<Sample>> list() {
        var space = properties.space("test");
        if (!properties.configured("test")) return Mono.error(invalid("未配置测试空间"));
        return Mono.fromCallable(() -> {
            List<Sample> items = new ArrayList<>(space.getSamples());
            if (enabled(space)) {
                try (var stream = Files.list(Path.of(space.getSampleDirectory()))) {
                    stream.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
                        .filter(p -> p.getFileName().toString().matches("sample-[a-f0-9]{32}\\.mp4"))
                        .sorted(Comparator.comparingLong((Path p) -> p.toFile().lastModified()).reversed())
                        .limit(250).forEach(p -> {
                            String ref = p.getFileName().toString().replace(".mp4", "");
                            items.add(new Sample(ref, "样本 " + ref.substring(7, 15)));
                        });
                }
            }
            return items;
        }).subscribeOn(Schedulers.boundedElastic())
            .onErrorMap(e -> new BusinessException("无法读取测试样本目录", 503));
    }

    Mono<Sample> upload(FilePart file) {
        var space = properties.space("test");
        if (!enabled(space)) return Mono.error(invalid("本站未启用样本导入"));
        if (!file.filename().matches("(?i).+\\.(mp4|mov|png|jpg|jpeg)")) {
            return Mono.error(invalid("请选择 MP4、MOV、PNG 或 JPEG 文件"));
        }
        return Mono.defer(() -> {
            if (!slots.tryAcquire()) return Mono.error(new BusinessException("样本转换繁忙，请稍后重试", 429));
            String ref = "sample-" + UUID.randomUUID().toString().replace("-", "");
            return Mono.usingWhen(
                Mono.fromCallable(() -> temporary(space)).subscribeOn(Schedulers.boundedElastic()),
                input -> copy(file, input)
                    .then(Mono.fromCallable(() -> normalize(space, input, ref)).subscribeOn(Schedulers.boundedElastic()))
                    .flatMap(output -> AnalyticsSources.write(space.getSourcesDirectory(), ref, output.toUri().toASCIIString(), true)
                        .thenReturn(new Sample(ref, "样本 " + ref.substring(7, 15)))
                        .onErrorResume(e -> Mono.fromCallable(() -> Files.deleteIfExists(output))
                            .subscribeOn(Schedulers.boundedElastic()).then(Mono.error(e)))),
                input -> Mono.fromCallable(() -> Files.deleteIfExists(input)).subscribeOn(Schedulers.boundedElastic()))
                .onErrorMap(e -> !(e instanceof BusinessException), e -> new BusinessException("无法转换样本，请检查媒体和 FFmpeg", 422))
                .doFinally(signal -> slots.release());
        });
    }

    private static Mono<Void> copy(FilePart file, Path input) {
        AtomicLong total = new AtomicLong();
        Flux<DataBuffer> bytes = file.content().handle((buffer, sink) -> {
            if (total.addAndGet(buffer.readableByteCount()) > LIMIT) {
                DataBufferUtils.release(buffer);
                sink.error(invalid("样本不能超过 100 MB"));
            } else {
                sink.next(buffer);
            }
        });
        return DataBufferUtils.write(bytes, input);
    }

    private static Path temporary(Space space) throws java.io.IOException {
        return Files.createTempFile(Path.of(space.getSampleDirectory()), ".jl-", ".tmp",
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    }

    private static Path normalize(Space space, Path input, String ref) throws Exception {
        byte[] prefix;
        try (var stream = Files.newInputStream(input)) {
            prefix = stream.readNBytes(12);
        }
        if (prefix.length < 12) throw invalid("样本为空或文件不完整");
        String format;
        if ((prefix[0] & 255) == 255 && (prefix[1] & 255) == 216) format = "jpeg_pipe";
        else if ((prefix[0] & 255) == 137 && prefix[1] == 'P' && prefix[2] == 'N' && prefix[3] == 'G') format = "png_pipe";
        else if (prefix[4] == 'f' && prefix[5] == 't' && prefix[6] == 'y' && prefix[7] == 'p') format = "mov";
        else throw invalid("无法识别样本格式");
        var dest = media(space, ref);
        var staging = temporary(space);
        try {
            var args = new ArrayList<>(List.of("ffmpeg", "-nostdin", "-loglevel", "error", "-y",
                "-protocol_whitelist", "file", "-threads", "2", "-f", format, "-i", input.toString(),
                "-map", "0:v:0", "-an", "-sn", "-dn", "-vf",
                "setpts=PTS-STARTPTS,scale=w='min(1920,iw)':h='min(1080,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2" +
                ("mov".equals(format) ? "" : ",tpad=stop_mode=clone:stop_duration=2"),
                "-c:v", "libx264", "-threads", "2", "-pix_fmt", "yuv420p", "-preset", "veryfast",
                // Disable reordering. A decoder offset from B-frames would shift PTS-based annotations.
                "-bf", "0", "-g", "30", "-crf", "16", "-movflags", "+faststart",
                "-t", "300", "-fs", String.valueOf(2 * LIMIT), "-f", "mp4", staging.toString()));
            var process = new ProcessBuilder(args).redirectError(ProcessBuilder.Redirect.DISCARD)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            try {
                if (!process.waitFor(90, TimeUnit.SECONDS) || process.exitValue() != 0 || Files.size(staging) < 512) {
                    throw invalid("样本无有效画面或解码超时");
                }
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
            Files.createLink(dest, staging);
            return dest;
        } finally {
            Files.deleteIfExists(staging);
        }
    }
}
