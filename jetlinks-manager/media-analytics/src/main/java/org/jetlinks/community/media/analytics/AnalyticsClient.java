package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/**
 * Adapter for approved AIStation V4 origins. Browser session headers, redirect targets
 * and response cookies never pass through.
 */
@Component
final class AnalyticsClient {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_JSON = 16 * 1024 * 1024;
    private final WebClient client = WebClient.builder()
        .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(MAX_JSON)).build();
    private final AnalyticsProperties properties;

    AnalyticsClient(AnalyticsProperties properties) {
        this.properties = properties;
    }

    private static URI destination(String endpoint, String path) {
        try {
            URI uri = URI.create(endpoint.replaceFirst("/+$", ""));
            if (uri.getHost() != null && uri.getRawUserInfo() == null && uri.getRawQuery() == null
                && uri.getRawFragment() == null && (uri.getPort() == -1 || uri.getPort() > 0 && uri.getPort() <= 65535)
                && Set.of("http","https").contains(uri.getScheme())
                && (path.startsWith("/v4/") || path.equals("/healthz")) && !path.contains("/../") && !path.contains("/./")) {
                return URI.create(uri + path);
            }
        } catch (IllegalArgumentException ignored) {
            // URI exceptions can contain credentials from an invalid operator configuration.
        }
        throw new BusinessException("视频分析服务地址配置无效", 503);
    }

    static String readSecret(Path file) throws IOException {
        if (Files.isRegularFile(file) && Files.size(file) <= 256) {
            String value = Files.readString(file).strip();
            if (value.matches("[A-Za-z0-9_-]{24,200}")) return value;
        }
        throw new IOException("invalid credential");
    }

    // AIStation issues a <name>.json identity next to <name>.token. A remote
    // station can mount just the secret, but a mounted identity must match it.
    private void verifyIdentity(String space, Path file, String secret) throws IOException {
        String other = "test".equals(space) ? "live" : "test";
        if (properties.configured(other)) {
            var otherSpace = properties.space(other);
            var second = otherSpace.getTokenFile() == null ? null : Path.of(otherSpace.getTokenFile());
            if (secret.equals(otherSpace.key) || second != null && Files.isRegularFile(second)
                && Files.size(second) <= 256 && secret.equals(Files.readString(second).strip())) {
                throw new BusinessException("测试空间和生产空间必须使用不同的分析服务凭据", 503);
            }
        }
        var name = file.getFileName().toString();
        if (!name.endsWith(".token")) return;
        var index = file.resolveSibling(name.substring(0, name.length() - 6) + ".json");
        if (Files.notExists(index, java.nio.file.LinkOption.NOFOLLOW_LINKS)) return;
        if (!Files.isRegularFile(index) || Files.size(index) > 4096) throw new IOException("invalid identity");
        var identity = JSON.readTree(Files.readAllBytes(index));
        var test = identity.at("/principal/test");
        if (!test.isBoolean() || test.booleanValue() != "test".equals(space)
            || !AnalyticsSources.sha(secret).equals(identity.path("sha256").textValue())) {
            throw new BusinessException("分析服务凭据与所选空间或授权文件不匹配", 503);
        }
    }

    Mono<Void> checkCredential(String space) {
        return token(space).then();
    }

    Mono<String> token(String space) {
        return Mono.fromCallable(() -> {
            if (!properties.configured(space)) throw new BusinessException("未接入该空间的视频分析服务", 503);
            try {
                var current = properties.space(space);
                if (current.key != null) {
                    var other = properties.space("test".equals(space) ? "live" : "test");
                    if (current.key.equals(other.key) || other.getTokenFile() != null
                        && Files.isRegularFile(Path.of(other.getTokenFile()))
                        && current.key.equals(readSecret(Path.of(other.getTokenFile())))) {
                        throw new BusinessException("测试空间和生产空间必须使用不同的分析服务凭据", 503);
                    }
                    return current.key;
                }
                Path file = Path.of(current.getTokenFile());
                String value = readSecret(file);
                verifyIdentity(space, file, value);
                return value;
            } catch (BusinessException error) {
                throw error;
            } catch (Exception ignored) {
                // Do not disclose the path, or prevent JetLinks from starting without V4.
                throw new BusinessException("请检查分析服务访问凭据", 503);
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    Mono<JsonNode> get(String scope, String path) {
        return request(scope, path, null, Duration.ofSeconds(12));
    }

    Mono<JsonNode> post(String scope, String path, JsonNode body) {
        return request(scope, path, body, Duration.ofSeconds(105));
    }

    private Mono<JsonNode> request(String scope, String path, JsonNode body, Duration timeout) {
        return token(scope).flatMap(key -> exchange(properties.address(), key, path, body, timeout));
    }

    /** Only the registration service may request a probe against an already allow-listed address. */
    Mono<JsonNode> verify(String endpoint, String key, String path) {
        return exchange(endpoint, key, path, null, Duration.ofSeconds(key == null ? 2 : 5));
    }

    private Mono<JsonNode> exchange(String endpoint, String key, String path, JsonNode body, Duration timeout) {
        return Mono.defer(() -> {
            var req = client.method(body == null ? HttpMethod.GET : HttpMethod.POST)
                .uri(destination(endpoint, path));
            if (key != null) req.headers(headers -> headers.setBearerAuth(key));
            WebClient.RequestHeadersSpec<?> call = body == null ? req : req.contentType(MediaType.APPLICATION_JSON).bodyValue(body);
            return call.exchangeToMono(response -> response.statusCode().is2xxSuccessful()
                ? response.bodyToMono(JsonNode.class)
                    .switchIfEmpty(Mono.error(new BusinessException("服务返回空结果", 502)))
                : failure(response));
        }).timeout(timeout).onErrorMap(AnalyticsClient::translate);
    }

    Mono<JsonNode> probe(String scope) {
        return request(scope, "/v4/capabilities", null, Duration.ofSeconds(4));
    }

    /** Stream directly with backpressure. Only media from a validated event route is accepted. */
    Mono<Void> evidence(String scope, String path, boolean video, ServerHttpResponse out) {
        var type = video ? MediaType.valueOf("video/mp4") : MediaType.IMAGE_JPEG;
        return token(scope).flatMap(key -> client.get()
            .uri(destination(properties.address(), path)).headers(h -> h.setBearerAuth(key))
            .exchangeToMono(response -> {
                if (!response.statusCode().is2xxSuccessful()) return failure(response);
                if (!response.headers().contentType().filter(type::equalsTypeAndSubtype).isPresent()) {
                    return Mono.error(new BusinessException("分析证据类型不符", 502));
                }
                out.getHeaders().setContentType(type);
                out.getHeaders().setCacheControl(CacheControl.noStore());
                out.getHeaders().set("X-Content-Type-Options", "nosniff");
                return out.writeWith(response.bodyToFlux(DataBuffer.class)
                    .timeout(Duration.ofSeconds(20)).doOnDiscard(DataBuffer.class, DataBufferUtils::release));
            })).timeout(Duration.ofMinutes(3)).onErrorMap(AnalyticsClient::translate);
    }

    private static <T> Mono<T> failure(ClientResponse response) {
        int status = response.statusCode().value();
        if (status == 401 || status == 403) {
            return Mono.error(new BusinessException("分析服务凭据、角色或空间不匹配", 502));
        }
        if (!Set.of(400, 404, 409, 422, 429).contains(status)) {
            return Mono.error(new BusinessException("分析服务未就绪或暂时不可用", 503));
        }
        return response.bodyToMono(byte[].class).defaultIfEmpty(new byte[0])
            .flatMap(bytes -> Mono.error(new BusinessException(safeReason(bytes), status)));
    }

    private static String safeReason(byte[] bytes) {
        try {
            JsonNode error = JSON.readTree(bytes).path("detail");
            String reason = error.isArray() && !error.isEmpty()
                ? error.get(0).path("path").asText() + " · " + error.get(0).path("message").asText()
                : error.asText();
            if (!reason.isBlank() && reason.length() <= 320 && !reason.matches("(?is).*(://|[/\\\\]|token|bearer|secret|password|[\\r\\n]).*")) {
                return "分析服务 · " + reason;
            }
        } catch (Exception ignored) {
            // Never relay arbitrary HTML, stack traces or transport errors.
        }
        return "分析请求被拒绝，请核对参数、资产状态和版本";
    }

    private static Throwable translate(Throwable error) {
        if (error instanceof BusinessException) return error;
        if (error instanceof TimeoutException) {
            return new BusinessException("分析服务响应超时，请刷新核对执行结果后再操作", 504);
        }
        return new BusinessException("无法连接视频分析服务，请检查接入配置和节点状态", 503);
    }
}
