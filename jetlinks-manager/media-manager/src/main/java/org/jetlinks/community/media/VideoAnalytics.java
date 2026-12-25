package org.jetlinks.community.media;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/** Only the station may resolve a source. Never accept a stream address or event from browser clients. */
@Component
@Slf4j
public class VideoAnalytics implements SmartLifecycle {
    private final VideoMonitor monitor;
    private final VideoDeviceAdapter devices;
    private final ZlmClient media;
    private final ObjectMapper mapper;
    private final WebClient worker;
    private volatile Disposable subscription;

    @Autowired
    public VideoAnalytics(VideoMonitor monitor, VideoDeviceAdapter devices, ZlmClient media, ObjectMapper mapper,
                          @Value("${AIS_JETLINKS_TOKEN:}") String token,
                          @Value("${AIS_JETLINKS_PORT:18182}") int port,
                          @Value("${AIS_JETLINKS_TOKEN_FILE:${user.home}/.local/share/jetlinks-analytics/station.token}") String file) {
        this(monitor, devices, media, mapper, token.isEmpty() ? localToken(Path.of(file)) : token, port);
    }

    // Keep an explicit environment credential authoritative. A missing local file is valid on non-AI stations.
    static String localToken(Path path) {
        path = path.toAbsolutePath();
        if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) {
            return "";
        }
        try {
            var directory = Files.readAttributes(path.getParent(), PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            var file = Files.readAttributes(path, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!directory.isDirectory() || !file.isRegularFile() || !directory.owner().equals(file.owner())
                || !file.owner().getName().equals(System.getProperty("user.name"))
                || directory.permissions().contains(PosixFilePermission.GROUP_WRITE)
                || directory.permissions().contains(PosixFilePermission.OTHERS_WRITE)
                || file.permissions().stream().anyMatch(p -> !p.name().startsWith("OWNER_"))
                || file.size() > 258) {
                throw new IOException("Unsafe station credential file");
            }
            try (var in = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
                String token = new String(in.readNBytes(259), StandardCharsets.US_ASCII).strip();
                if (token.matches("[!-~]{32,256}")) {
                    return token;
                }
            }
        } catch (IOException | UnsupportedOperationException | SecurityException e) {
            log.warn("无法读取本站分析共享令牌，请检查文件归属和权限（应为 0600）");
            return "";
        }
        log.warn("本站分析共享令牌格式无效");
        return "";
    }

    VideoAnalytics(VideoMonitor monitor, VideoDeviceAdapter devices, ZlmClient media, ObjectMapper mapper,
                   String token, int port) {
        this.monitor = monitor;
        this.devices = devices;
        this.media = media;
        this.mapper = mapper;
        this.worker = token.length() < 32 ? null : WebClient.builder()
            .baseUrl("http://127.0.0.1:" + port)
            .defaultHeader("X-Station-Token", token)
            .build();
    }

    private Mono<JsonNode> invoke(String op, Map<String, Object> body) {
        if (worker == null) {
            return Mono.error(new BusinessException("未加载分析服务共享令牌，请先启动推理服务再重启 JetLinks，或配置 AIS_JETLINKS_TOKEN", 503));
        }
        return worker.post().uri("/" + op).bodyValue(body)
            .exchangeToMono(response -> {
                if (response.statusCode().is2xxSuccessful()) {
                    return response.bodyToMono(JsonNode.class);
                }
                if (response.statusCode().is4xxClientError()) {
                    return response.bodyToMono(JsonNode.class).flatMap(error ->
                        Mono.error(new BusinessException(error.path("detail").asText("请检查分析参数"), 400)));
                }
                return Mono.error(new IllegalStateException());
            })
            .timeout(Duration.ofSeconds(12))
            .onErrorMap(e -> !(e instanceof BusinessException),
                e -> new BusinessException("分析服务暂不可用，请检查本站 AIStation 进程", 503));
    }

    private Map<String, Object> request(String deviceId, long version) {
        Map<String, Object> body = new HashMap<>();
        body.put("deviceId", deviceId);
        body.put("version", version);
        return body;
    }

    private Mono<JsonNode> stream(String action, VideoBinding binding, Map<String, Object> body) {
        return monitor.analysisStream(binding, () -> media.analysisStream(binding.sourceId()).flatMap(url -> {
            body.put("uri", url);
            if (binding.channelId() != null) {
                body.put("channelId", binding.channelId());
            }
            return invoke(action, body).doOnNext(reply -> {
                String task = "tick".equals(action) ? (String) body.get("id") : reply.path("id").asText();
                monitor.analysisHeartbeat(binding.deviceId(), binding.version(), task);
            });
        }));
    }

    Mono<JsonNode> launch(String deviceId, long version, JsonNode config, boolean publish) {
        if (!config.isObject() || config.toString().length() > 8192) {
            return Mono.error(new BusinessException("请检查分析参数", 400));
        }
        Map<String, Object> body = request(deviceId, version);
        body.put("config", config);
        boolean meter = config.path("algorithm").asText().startsWith("read-");
        return monitor.analysisBinding(deviceId, version).flatMap(binding ->
            publish ? devices.validateAnalysis(binding, meter).then(stream("publish", binding, body))
                    : stream("trial", binding, body));
    }

    Mono<JsonNode> session(String op, String deviceId, long version, String id) {
        Map<String, Object> body = request(deviceId, version);
        body.put("id", id);
        if ("poll".equals(op)) {
            return monitor.analysisBinding(deviceId, version).then(invoke(op, body))
                .doOnNext(reply -> monitor.analysisHeartbeat(deviceId, version, id));
        }
        if ("disable".equals(op)) {
            return VideoMonitor.cameraLock(deviceId).lock(invoke(op, body))
                .doOnNext(reply -> monitor.analysisStopped(deviceId, version, id));
        }
        if ("stop".equals(op)) return invoke(op, body).doOnNext(reply -> monitor.analysisStopped(deviceId, version, id));
        return invoke(op, body);
    }

    // Deliver committed facts in order. Retry unacknowledged facts with the same native message ID.
    private Mono<Void> deliver(VideoBinding binding, String id, JsonNode event) {
        if (!id.equals(event.path("taskId").asText()) || !event.path("test").isBoolean()
            || event.path("test").asBoolean(true)) {
            return Mono.error(new IllegalStateException("分析结果来源不符"));
        }
        String device = binding.deviceId();
        long version = binding.version();
        Map<String, Object> ack = request(device, version);
        ack.put("id", id);
        ack.put("eventId", event.path("eventId").asText());
        Map<String, Object> data = mapper.convertValue(event, new TypeReference<>() {});
        return monitor.analysisBinding(device, version)
            .filter(binding::equals)
            .switchIfEmpty(Mono.error(new IllegalStateException("摄像头已变更")))
            .flatMap(current -> devices.reportAnalysis(current, data))
            .then(invoke("ack", ack)).then();
    }

    private Mono<Void> refresh(JsonNode plan) {
        String device = plan.path("deviceId").asText();
        long version = plan.path("version").asLong();
        String id = plan.path("id").asText();
        Map<String, Object> body = request(device, version);
        body.put("id", id);
        return monitor.analysisBinding(device, version)
            .flatMap(binding -> VideoMonitor.cameraLock(device).lock(
                stream("tick", binding, body)
                    .flatMapMany(reply -> Flux.fromIterable(reply.path("events")))
                    .concatMap(event -> deliver(binding, id, event))
                    .then().timeout(Duration.ofSeconds(10))))
            .onErrorResume(error -> {
                log.debug("摄像机 {} 分析联动暂停 ({})", device, error.getClass().getSimpleName());
                return Mono.empty();
            });
    }

    Mono<Void> scan() {
        return invoke("plans", Map.of())
            .doOnNext(reply -> {
                Map<String, Long> active = new HashMap<>();
                for (JsonNode plan : reply.path("plans")) {
                    active.put(plan.path("deviceId").asText(), plan.path("version").asLong());
                }
                monitor.updatePlans(active);
            })
            .flatMapMany(reply -> Flux.fromIterable(reply.path("plans")))
            .flatMap(this::refresh, 4).then();
    }

    @Override
    public synchronized void start() {
        if (worker == null || isRunning()) {
            return;
        }
        subscription = Mono.defer(this::scan)
            .onErrorResume(e -> {
                log.debug("等待本站 AIStation 服务就绪");
                return Mono.empty();
            })
            .then(Mono.delay(Duration.ofSeconds(1)))
            .repeat().subscribe();
    }

    @Override
    public synchronized void stop() {
        if (subscription != null) {
            subscription.dispose();
            subscription = null;
        }
    }

    @Override
    public boolean isRunning() {
        return subscription != null && !subscription.isDisposed();
    }
}
