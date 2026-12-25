package org.jetlinks.community.media;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.hswebframework.web.authorization.ReactiveAuthenticationManager;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.DeleteAction;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.ResourceAction;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.hswebframework.web.authorization.token.UserTokenManager;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.provision.VideoProvisioner;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.time.Duration;

/** Same-origin station API. No camera URL, ZLM API secret or arbitrary proxy target crosses this boundary. */
@RestController
@RequestMapping("/media")
@Authorize
@Resource(id = "video-binding", name = "视频接入")
@Tag(name = "视频接入")
public class VideoController {
    private final VideoBindingService bindings;
    private final VideoMonitor monitor;
    private final ZlmClient media;
    private final VideoDeviceAdapter devices;
    private final VideoProvisioner platform;
    private final UserTokenManager tokens;
    private final ReactiveAuthenticationManager authorizations;
    private final PreviewTranscoder preview;
    private final ObjectReader reader;

    public VideoController(VideoBindingService bindings, VideoMonitor monitor, ZlmClient media,
                           VideoDeviceAdapter devices, UserTokenManager tokens,
                           ReactiveAuthenticationManager authorizations, ObjectMapper mapper,
                           PreviewTranscoder preview, VideoProvisioner platform) {
        this.bindings = bindings;
        this.monitor = monitor;
        this.media = media;
        this.devices = devices;
        this.platform = platform;
        this.tokens = tokens;
        this.authorizations = authorizations;
        this.preview = preview;
        this.reader = mapper.readerFor(VideoBinding.class)
            .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .with(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    @GetMapping("/bindings")
    @QueryAction
    public Flux<VideoBindingView> list() {
        return bindings.list().buffer(200).concatMap(rows -> platform
            .deviceNames(rows.stream().map(VideoBindingView::deviceId).toList())
            .flatMapMany(names -> Flux.fromIterable(rows)
                .map(row -> row.withDeviceName(names.get(row.deviceId())))));
    }

    @GetMapping("/bindings/{deviceId}/at")
    @QueryAction
    public Mono<VideoBinding> at(@PathVariable String deviceId, @RequestParam long timestamp) {
        return bindings.at(deviceId, timestamp)
            .switchIfEmpty(Mono.error(() -> new BusinessException("该时刻没有视频绑定", 404)));
    }

    @GetMapping("/sources")
    @SaveAction
    public Flux<String> sources() {
        return Flux.fromIterable(media.sources()).sort();
    }

    @GetMapping("/models/{type}")
    @QueryAction
    public Mono<JsonNode> template(@PathVariable String type) {
        return Mono.fromSupplier(() -> devices.template(type));
    }

    @PostMapping("/bindings")
    @SaveAction
    public Mono<VideoBindingView> create(@RequestBody Mono<JsonNode> body) {
        return body.flatMap(input -> {
            if (!input.has("pullMode")) return bindings.save(null, parse(input));
            ObjectNode fields = input.deepCopy();
            String mode = fields.remove("pullMode").asText();
            return bindings.save(null, parse(fields), parseMode(mode));
        });
    }

    @PutMapping("/bindings/{deviceId}/pull-mode")
    @SaveAction
    public Mono<VideoBindingView> setPullMode(@PathVariable String deviceId, @RequestParam long version,
                                               @RequestParam String mode) {
        return bindings.setPullMode(deviceId, version, parseMode(mode));
    }

    private static PullMode parseMode(String mode) {
        try {
            return PullMode.valueOf(mode);
        } catch (IllegalArgumentException e) {
            throw new BusinessException("请选择有效的拉流策略", 400);
        }
    }

    @PutMapping("/bindings/{deviceId}")
    @SaveAction
    public Mono<VideoBindingView> update(@PathVariable String deviceId, @RequestBody Mono<JsonNode> body) {
        return body.map(this::parse).flatMap(input -> bindings.save(deviceId, input));
    }

    private VideoBinding parse(JsonNode body) {
        if (!body.path("enabled").isBoolean() || !body.path("version").isIntegralNumber()
            || !body.path("deviceId").isTextual() || !body.path("sourceId").isTextual()
            || body.hasNonNull("parentId") && !body.get("parentId").isTextual()
            || body.hasNonNull("channelId") && !body.get("channelId").isTextual()) {
            throw new BusinessException("请检查视频绑定字段及类型", 400);
        }
        try {
            return reader.readValue(body);
        } catch (IOException error) {
            throw new BusinessException("视频绑定格式不正确", 400);
        }
    }

    @DeleteMapping("/bindings/{deviceId}")
    @DeleteAction
    public Mono<Void> delete(@PathVariable String deviceId, @RequestParam long version) {
        return bindings.delete(deviceId, version);
    }

    @GetMapping("/bindings/{deviceId}/live.mp4")
    @ResourceAction(id = "play", name = "视频预览")
    public Mono<Void> live(@PathVariable String deviceId, ServerHttpRequest request, ServerHttpResponse response) {
        // The browser uses fetch with the station token header. Do not pass it to ZLM or embed it in a URL.
        String token = request.getHeaders().getFirst("X-Access-Token");
        if (token == null || token.isBlank()) {
            return Mono.error(new BusinessException("请使用站端登录凭据播放", 401));
        }
        response.getHeaders().setCacheControl(CacheControl.noStore());
        response.getHeaders().setContentType(MediaType.valueOf("video/mp4"));
        String mode = request.getQueryParams().getFirst("transcode");
        return response.writeAndFlushWith(preview.preview(monitor.live(deviceId), mode)
            .takeUntilOther(revoked(token))
            .map(Mono::just));
    }

    // Recheck the long-lived response, including token revocation. A failed check closes just this viewer.
    Mono<Boolean> revoked(String token) {
        return Flux.interval(Duration.ofSeconds(10))
            .concatMap(tick -> tokens.getByToken(token)
                .filter(user -> user.isNormal() && !user.checkExpired())
                .flatMap(user -> authorizations.getByUserId(user.getUserId()))
                .map(auth -> auth.hasPermission("video-binding", "play"))
                .timeout(Duration.ofSeconds(5))
                .defaultIfEmpty(false)
                .onErrorReturn(false))
            .filter(allowed -> !allowed)
            .next();
    }

    @GetMapping("/bindings/{deviceId}/snapshot.jpg")
    @ResourceAction(id = "snapshot", name = "视频截图")
    public Mono<Void> snapshot(@PathVariable String deviceId, @RequestParam(defaultValue = "false") boolean existingOnly,
                               ServerHttpResponse response) {
        return (existingOnly ? monitor.thumbnail(deviceId) : monitor.snapshot(deviceId))
            .onErrorMap(IllegalStateException.class, error -> new BusinessException("截图失败，请检查媒体服务和 FFmpeg", 502))
            .flatMap(bytes -> {
                response.getHeaders().setContentType(MediaType.IMAGE_JPEG);
                response.getHeaders().setCacheControl(CacheControl.noStore());
                return response.writeWith(Mono.just(response.bufferFactory().wrap(bytes)));
            });
    }
}
