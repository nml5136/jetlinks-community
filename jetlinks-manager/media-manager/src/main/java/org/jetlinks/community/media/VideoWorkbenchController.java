package org.jetlinks.community.media;

import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.ResourceAction;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.regex.Pattern;

/** Same-origin browser endpoints for workbench operations, separate from the private task protocol. */
@RestController
@Authorize
@Resource(id = "video-binding", name = "视频接入")
public class VideoWorkbenchController {
    private static final Pattern PATH = Pattern.compile(
        "^/video-ai/(catalog|verify|tasks|events|health|inputs|presets)(/[\\p{L}\\p{N}_.-]+)*$");
    private final WebClient worker = WebClient.create();
    private final String base;

    public VideoWorkbenchController(@Value("${AIS_JETLINKS_PORT:18182}") int port) {
        base = "http://127.0.0.1:" + port;
    }

    @RequestMapping("/video-ai/**")
    @ResourceAction(id = "play", name = "视频预览")
    public Mono<Void> workbench(ServerHttpRequest request, ServerHttpResponse response) {
        String token = request.getHeaders().getFirst("X-Access-Token");
        if (token == null || token.isBlank()) {
            return Mono.error(new BusinessException("请先登录 JetLinks", 401));
        }
        URI uri = request.getURI();
        if (!PATH.matcher(uri.getPath()).matches() || uri.getPath().contains("/..") || uri.getPath().contains("/./")) {
            return Mono.error(new BusinessException("无效的分析路径", 400));
        }
        String suffix = uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
        return DataBufferUtils.join(request.getBody(), 16384).map(buffer -> {
            try {
                byte[] bytes = new byte[buffer.readableByteCount()];
                buffer.read(bytes);
                return bytes;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }).defaultIfEmpty(new byte[0]).flatMap(bytes -> worker.method(request.getMethod())
            .uri(URI.create(base + suffix))
            .contentType(MediaType.APPLICATION_JSON)
            .header("X-Access-Token", token)
            .bodyValue(bytes)
            .exchangeToMono(reply -> {
                response.setStatusCode(reply.statusCode());
                response.getHeaders().setCacheControl(CacheControl.noStore());
                response.getHeaders().setContentType(reply.headers().contentType().orElse(MediaType.APPLICATION_JSON));
                return response.writeAndFlushWith(reply.bodyToFlux(DataBuffer.class)
                    .timeout(Duration.ofSeconds(20))
                    .map(Mono::just));
            }))
            .onErrorMap(error -> !response.isCommitted() && !(error instanceof BusinessException),
                error -> new BusinessException("无法连接本站视频分析服务", 503));
    }
}
