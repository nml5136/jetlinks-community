package org.jetlinks.community.media.zlm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * Manages station-owned RTSP proxies and GB28181 RTP receivers on one ZLMediaKit server. Callers coordinate
 * the lifetime of shared previews, recordings and inference consumers.
 */
@Component
@EnableConfigurationProperties(ZlmProperties.class)
public class ZlmClient {

    private static final String VHOST = "__defaultVhost__";
    private static final MediaType FMP4 = MediaType.valueOf("video/mp4");
    private static final Duration TIMEOUT = Duration.ofSeconds(12);
    private static final int MAX_SNAPSHOT_BYTES = 8 * 1024 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper();

    private final WebClient client;
    private final String baseUrl;
    private final String secret;
    private final String app;
    private final Map<String, String> sources;

    public interface RtpSession {
        Mono<Void> invite(int port, String ssrc);
        Mono<Void> bye();
    }

    // Never serialize a route. An ONVIF URI may contain a password.
    private static final class Route {
        final ZlmClient server;
        final String location;
        final RtpSession sip;
        boolean invited;
        long started;

        Route(ZlmClient server, String location, RtpSession sip) {
            this.server = server;
            this.location = location;
            this.sip = sip;
        }
    }

    private final Map<String, Route> routes = new ConcurrentHashMap<>();

    public static boolean isGatewayAlias(String id) {
        return id != null && id.matches("gw-[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}");
    }

    public boolean managed(String id) {
        return routes.containsKey(id);
    }

    public Mono<Void> attach(String id, String location, RtpSession sip) {
        return attach(id, location, sip, null);
    }

    /** The route owns its service selection for the full lifetime of the receiver and its readers. */
    public Mono<Void> attach(String id, String location, RtpSession sip, ZlmClient override) {
        ZlmClient server = override == null ? this : override;
        if (!isGatewayAlias(id) || (location == null) == (sip == null)
            || location != null && !isEndpoint(location, true)) {
            return Mono.error(new IllegalArgumentException("网关媒体源无效"));
        }
        return serialized(id, () -> {
            Route old = routes.get(id);
            if (old != null && old.server == server && Objects.equals(location, old.location)) {
                return Mono.empty();
            }
            Mono<Void> release = old == null ? Mono.empty() : old.server.release(id, old);
            return release.then(Mono.fromRunnable(() -> routes.put(id, new Route(server, location, sip))));
        });
    }

    public Mono<Void> detach(String id) {
        return serialized(id, () -> {
            Route old = routes.remove(id);
            return old == null ? Mono.empty() : old.server.release(id, old);
        });
    }

    private <T> Mono<T> serialized(String id, Supplier<Mono<T>> operation) {
        return ReactiveLockHolder.getLock("media:route:" + id).lock(Mono.defer(operation));
    }

    private Mono<Boolean> ensureRtp(String stream, Route route) {
        if (route.invited) {
            return online(stream, null).flatMap(ready -> {
                if (ready || System.nanoTime() - route.started < Duration.ofSeconds(15).toNanos()) {
                    return Mono.just(ready);
                }
                return closeRtp(stream, route).thenReturn(false);
            });
        }
        String ssrc = "0" + ThreadLocalRandom.current().nextInt(100000000, 1000000000);
        MultiValueMap<String, String> form = rtpForm(stream);
        form.set("port", "0");
        form.set("tcp_mode", "0");
        form.set("ssrc", ssrc);
        // Release a stale receiver left by an unclean station shutdown.
        return request("closeRtpServer", rtpForm(stream)).then(request("openRtpServer", form))
            .flatMap(response -> {
                int port = response.path("port").asInt();
                route.invited = true;
                route.started = System.nanoTime();
                if (port < 1 || port > 65535) {
                    return Mono.error(new IllegalStateException("ZLM 返回了无效 RTP 端口"));
                }
                return route.sip.invite(port, ssrc);
            })
            .onErrorResume(error -> closeRtp(stream, route).then(Mono.error(error)))
            .then(Mono.delay(Duration.ofMillis(700)))
            .then(Mono.defer(() -> online(stream, null)));
    }

    private MultiValueMap<String, String> rtpForm(String stream) {
        var form = streamForm(stream);
        form.remove("stream");
        form.set("stream_id", stream);
        return form;
    }

    private Mono<Void> closeRtp(String stream, Route route) {
        if (!route.invited) {
            return Mono.empty();
        }
        route.invited = false;
        return Mono.whenDelayError(route.sip.bye(), request("closeRtpServer", rtpForm(stream)));
    }

    private Mono<Void> release(String id, Route route) {
        if (baseUrl.isEmpty()) {
            return Mono.empty();
        }
        String stream = streamName(id);
        return route.sip == null ? stopProxy(stream) : closeRtp(stream, route);
    }

    public ZlmClient(ZlmProperties properties) {
        sources = Map.copyOf(properties.getSources());
        app = properties.getApp();
        secret = properties.getSecret();
        baseUrl = Objects.toString(properties.getBaseUrl(), "").replaceFirst("/+$", "");
        if (!sources.isEmpty() || !baseUrl.isEmpty()) {
            if (!StringUtils.hasText(secret) || !validServer(baseUrl, app)) {
                throw new IllegalArgumentException("Invalid media.zlm base-url, app or secret");
            }
            sources.forEach((id, url) -> {
                if (!isName(id) || isGatewayAlias(id) || id.length() > 128 || !isEndpoint(url, true)) {
                    throw new IllegalArgumentException("Invalid media.zlm source alias or RTSP location");
                }
            });
        }
        client = WebClient.builder()
                          .baseUrl(baseUrl)
                          .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(MAX_SNAPSHOT_BYTES))
                          .build();
    }

    public static boolean validServer(String url, String app) {
        return isName(app) && StringUtils.hasText(url) && isEndpoint(url, false);
    }

    private static boolean isName(String value) {
        return value != null && value.matches("[a-zA-Z0-9_-][a-zA-Z0-9_.-]*");
    }

    private static boolean isEndpoint(String value, boolean camera) {
        try {
            URI uri = URI.create(value);
            if (uri.getHost() == null || uri.getFragment() != null || uri.getPort() > 65535 || uri.getPort() == 0) {
                return false;
            }
            if (camera) {
                return "rtsp".equalsIgnoreCase(uri.getScheme()) || "rtsps".equalsIgnoreCase(uri.getScheme());
            }
            return ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                && uri.getUserInfo() == null && uri.getQuery() == null && uri.getRawPath().matches("[a-zA-Z0-9_./-]*");
        } catch (IllegalArgumentException ignored) {
            // URI syntax errors can contain the complete camera credential.
            return false;
        }
    }

    /** Returns the configured aliases only. No discovery or network I/O is performed. */
    public Set<String> sources() {
        return sources.keySet();
    }

    /**
     * Reuse or start the proxy and check that fMP4 is registered. A pending or
     * disconnected camera returns false. Transport and ZLM API failures are errors.
     */
    public Mono<Boolean> ensure(String sourceId) {
        return serialized(sourceId, () -> target(sourceId).flatMap(target -> {
            Route route = target.route();
            if (route != null && route.sip != null) {
                return target.server().ensureRtp(target.stream(), route);
            }
            String location = route == null ? sources.get(sourceId) : route.location;
            return target.server().online(target.stream(), location)
                .flatMap(ready -> ready ? Mono.just(true) : target.server().start(target.stream(), location));
        }));
    }

    /** Poll a pending cold start without creating another proxy or issuing another INVITE. */
    public Mono<Boolean> registered(String sourceId) {
        return serialized(sourceId, () -> target(sourceId).flatMap(target -> {
            Route route = target.route();
            return target.server().online(target.stream(), route == null ? sources.get(sourceId) : route.location);
        }));
    }

    private Mono<Boolean> online(String stream, String location) {
        MultiValueMap<String, String> form = streamForm(stream);
        form.set("schema", "fmp4");
        return request("getMediaList", form)
            .map(response -> {
                JsonNode media = response.path("data");
                // ZLM omits data entirely when there are no matching streams.
                if (media.isMissingNode() || media.isNull() || (media.isArray() && media.isEmpty())) {
                    return false;
                }
                // A previous station configuration may still have a proxy for this alias.
                JsonNode item = media.path(0);
                if (!media.isArray() || media.size() != 1 || !VHOST.equals(item.path("vhost").asText())
                    || !app.equals(item.path("app").asText()) || !stream.equals(item.path("stream").asText())
                    || (location != null && item.has("originUrl") && !location.equals(item.path("originUrl").asText()))
                    || !"fmp4".equals(item.path("schema").asText())) {
                    throw new IllegalStateException("Unexpected ZLM media identity");
                }
                return true;
            });
    }

    private Mono<Boolean> start(String stream, String location) {
        MultiValueMap<String, String> form = streamForm(stream);
        form.set("url", location);
        form.set("rtp_type", "0");
        form.set("timeout_sec", "5");
        form.set("retry_count", "0");
        form.set("enable_fmp4", "1");
        form.set("fmp4_demand", "0");
        form.set("enable_hls", "0");
        form.set("enable_mp4", "0");
        form.set("auto_close", "0");
        return request("addStreamProxy", form)
            .flatMap(response -> {
                if (response.path("code").intValue() == 0
                    && !key(stream).equals(response.path("data").path("key").asText())) {
                    return Mono.error(new IllegalStateException("Unexpected ZLM proxy key"));
                }
                // Both RTSP failure and an existing proxy can return -1. Check
                // registration again instead of trusting a duplicate or a successful add.
                return online(stream, location);
            });
    }

    /** Release only this station's proxy. A previously removed proxy is a successful stop. */
    public Mono<Void> stop(String sourceId) {
        return serialized(sourceId, () -> {
            Route route = routes.get(sourceId);
            return route == null ? target(sourceId).flatMap(target -> stopProxy(target.stream()))
                : route.server.release(sourceId, route);
        });
    }

    private Mono<Void> stopProxy(String stream) {
        MultiValueMap<String, String> form = new LinkedMultiValueMap<>();
        form.set("key", key(stream));
        return request("delStreamProxy", form).then();
    }

    /**
     * Stream a previously opened proxy. The caller owns the buffers and must
     * relay or release them. Cancelling the subscription closes this reader only.
     */
    public Flux<DataBuffer> live(String sourceId) {
        return target(sourceId)
            .flatMapMany(target -> target.server().client.get()
                .uri(target.server().livePath(target.stream()))
                .exchangeToFlux(response -> {
                    if (!response.statusCode().is2xxSuccessful()
                        || response.headers().contentType().filter(FMP4::isCompatibleWith).isEmpty()) {
                        return Flux.error(new IllegalStateException("ZLM fMP4 unavailable"));
                    }
                    return response.bodyToFlux(DataBuffer.class);
                })
                .timeout(TIMEOUT)
                .onErrorMap(error -> new IllegalStateException("ZLM fMP4 unavailable")));
    }

    /** Capture a JPEG through the active proxy. The ZLM host needs FFmpeg and access to base-url. */
    public Mono<byte[]> snapshot(String sourceId) {
        return target(sourceId)
            .flatMap(target -> {
                MultiValueMap<String, String> form = new LinkedMultiValueMap<>();
                ZlmClient server = target.server();
                form.set("url", server.baseUrl + server.livePath(target.stream()));
                form.set("timeout_sec", "8");
                form.set("expire_sec", "0");
                return server.post("getSnap", form);
            })
            .filter(bytes -> bytes.length >= 4 && bytes[0] == (byte) 0xff && bytes[1] == (byte) 0xd8
                && bytes[bytes.length - 2] == (byte) 0xff && bytes[bytes.length - 1] == (byte) 0xd9)
            .switchIfEmpty(Mono.error(new IllegalStateException("ZLM JPEG unavailable")));
    }

    /** Internal routing identity only. Does not contain a camera URL or media server key. */
    public record StreamRoute(String server, String app, String stream) {}

    public Mono<StreamRoute> streamRoute(String sourceId) {
        return target(sourceId).map(t -> new StreamRoute(t.server().baseUrl, t.server().app, t.stream()));
    }

    private record Target(ZlmClient server, String stream, Route route) {}

    // Resolve once at subscription. A concurrently removed gateway route must never fall back
    // to reading a similarly named stream from the station-wide media server.
    private Mono<Target> target(String sourceId) {
        return Mono.fromSupplier(() -> {
            Route route = sourceId == null ? null : routes.get(sourceId);
            if (sourceId == null || route == null && !sources.containsKey(sourceId)) {
                throw new IllegalArgumentException("Unknown media source");
            }
            ZlmClient server = route == null ? this : route.server;
            if (server.baseUrl.isEmpty()) {
                throw new IllegalStateException("本站尚未配置 ZLM");
            }
            return new Target(server, streamName(sourceId), route);
        });
    }

    private static String streamName(String sourceId) {
        return UUID.nameUUIDFromBytes(sourceId.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private String livePath(String stream) {
        return "/" + app + "/" + stream + ".live.mp4";
    }

    private String key(String stream) {
        return VHOST + "/" + app + "/" + stream;
    }

    private MultiValueMap<String, String> streamForm(String stream) {
        MultiValueMap<String, String> form = new LinkedMultiValueMap<>();
        form.set("vhost", VHOST);
        form.set("app", app);
        form.set("stream", stream);
        return form;
    }

    private Mono<JsonNode> request(String operation, MultiValueMap<String, String> form) {
        return post(operation, form)
            .map(bytes -> {
                JsonNode response;
                try {
                    response = JSON.readTree(bytes);
                } catch (IOException ignored) {
                    throw new IllegalStateException("Invalid ZLM response for " + operation);
                }
                JsonNode code = response.path("code");
                boolean pullFailed = "addStreamProxy".equals(operation) && code.intValue() == -1;
                if (!code.isInt() || (code.intValue() != 0 && !pullFailed)) {
                    throw new IllegalStateException("ZLM rejected " + operation);
                }
                return response;
            });
    }

    private Mono<byte[]> post(String operation, MultiValueMap<String, String> form) {
        form.set("secret", secret);
        // Avoid including camera credentials in URLs, exception messages and
        // JSON decoder debug logs. ZLM may echo the complete source in its body.
        return client.post()
                     .uri("/index/api/" + operation)
                     .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                     .bodyValue(form)
                     .exchangeToMono(response -> response.statusCode().is2xxSuccessful()
                         ? response.bodyToMono(byte[].class)
                         : Mono.error(new IllegalStateException("ZLM HTTP error")))
                     .switchIfEmpty(Mono.error(new IllegalStateException("Empty ZLM response")))
                     .timeout(TIMEOUT)
                     .onErrorMap(error -> new IllegalStateException("ZLM unavailable for " + operation));
    }
}
