package org.jetlinks.community.media;

import org.hswebframework.web.exception.BusinessException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;

/** One bounded FFmpeg process per incompatible viewer. The upstream is the authorised live reader. */
@Component
public final class PreviewTranscoder {
    private final String binary;
    private final Semaphore slots;

    public PreviewTranscoder(@Value("${media.preview.ffmpeg:ffmpeg}") String binary,
                             @Value("${media.preview.max-processes:4}") int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("预览转码并发数必须大于零");
        }
        this.binary = binary;
        this.slots = new Semaphore(limit);
    }

    Flux<DataBuffer> preview(Flux<DataBuffer> source, String mode) {
        if (mode == null || mode.isEmpty()) {
            return source;
        }
        if (!"audio".equals(mode) && !"h264".equals(mode)) {
            return Flux.error(new BusinessException("未知预览转码方式", 400));
        }
        // Resolve device access and wait for actual data before allocating a process.
        return source.switchOnFirst((first, input) -> {
            if (!first.hasValue()) {
                return input;
            }
            return Flux.using(() -> start(mode),
                              process -> convert(input, process),
                              process -> process.toHandle().destroyForcibly())
                .subscribeOn(Schedulers.boundedElastic());
        }).doOnDiscard(DataBuffer.class, DataBufferUtils::release);
    }

    private Process start(String mode) {
        if (!slots.tryAcquire()) {
            throw new BusinessException("预览转码已达并发上限，请关闭其他预览后重试", 429);
        }
        try {
            Process process = new ProcessBuilder(command(mode))
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
            process.onExit().thenRun(slots::release);
            return process;
        } catch (IOException | RuntimeException error) {
            slots.release();
            throw new BusinessException("无法启动预览转码，请检查站端 FFmpeg", 503);
        }
    }

    private List<String> command(String mode) {
        // Input is a pipe, never a caller-provided URL. Do not expose source credentials to FFmpeg.
        var args = new ArrayList<>(List.of(binary, "-nostdin", "-hide_banner", "-loglevel", "error",
            "-protocol_whitelist", "pipe", "-threads", "2", "-filter_threads", "1",
            "-analyzeduration", "1000000", "-probesize", "1048576", "-f", "mov", "-i", "pipe:0",
            "-map", "0:v:0", "-map", "0:a:0?", "-map_metadata", "-1"));
        if ("audio".equals(mode)) {
            args.addAll(List.of("-c:v", "copy"));
        } else {
            args.addAll(List.of("-c:v", "libx264", "-threads", "2", "-preset", "ultrafast",
                "-tune", "zerolatency", "-pix_fmt", "yuv420p", "-crf", "24", "-g", "30",
                "-vf", "scale=w='min(1280,iw)':h=-2"));
        }
        args.addAll(List.of("-c:a", "aac", "-profile:a", "aac_low", "-ar", "48000", "-b:a", "64k",
            "-movflags", "+empty_moov+frag_keyframe+default_base_moof", "-frag_duration", "250000",
            "-flush_packets", "1", "-f", "mp4", "pipe:1"));
        return args;
    }

    private Flux<DataBuffer> convert(Flux<DataBuffer> input, Process process) {
        // Drain both pipes concurrently. One buffered input chunk bounds read-ahead on a slow viewer.
        Mono<Void> feed = DataBufferUtils.write(input.publishOn(Schedulers.boundedElastic(), 1),
                                                 process.getOutputStream())
            .map(DataBufferUtils::release)
            .then();
        return Flux.<DataBuffer>generate(sink -> {
            try {
                byte[] bytes = new byte[16384];
                int count = process.getInputStream().read(bytes);
                if (count < 0) {
                    sink.error(new BusinessException("预览转码已中断，请检查视频编码和 FFmpeg", 502));
                } else {
                    sink.next(DefaultDataBufferFactory.sharedInstance.wrap(bytes).writePosition(count));
                }
            } catch (IOException error) {
                sink.error(new BusinessException("无法读取转码视频", 502));
            }
        }).subscribeOn(Schedulers.boundedElastic())
          .takeUntilOther(feed)
          .timeout(Duration.ofSeconds(15), Flux.error(new BusinessException("预览转码超时", 504)));
    }
}
