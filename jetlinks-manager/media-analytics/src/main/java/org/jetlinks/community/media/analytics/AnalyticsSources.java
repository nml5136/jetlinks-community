package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Set;

import static org.jetlinks.community.media.analytics.AnalyticsAccess.invalid;
import static org.jetlinks.community.media.analytics.AnalyticsAccess.name;
import static org.jetlinks.community.media.analytics.AnalyticsProperties.has;

/**
 * Only station-owned bindings can become V4 input references. A reference is immutable
 * across changes to a binding or relay. The browser never controls a path or address.
 */
@Service
@RequiredArgsConstructor
final class AnalyticsSources {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final AnalyticsProperties properties;
    private final AnalysisChannels channels;
    private final AnalyticsClient client;

    record Camera(String deviceId, long version, String ref, String reason, String mode) {}
    private record Route(Camera view, String rtsp, JsonNode remote) {}

    static String serverKey(String address) {
        return sha(address).substring(0, 32);
    }

    Flux<String> servers() {
        return channels.list().filter(AnalysisChannels.Channel::enabled)
            .flatMap(b -> channels.streamRoute(b.sourceId()).map(AnalysisChannels.Route::server)
                .onErrorResume(e -> Mono.empty()), 6)
            .distinct().sort();
    }

    private static String approved(AnalyticsProperties.Space cfg, String server, String single) {
        var chosen = cfg.routing.get(serverKey(server));
        if (chosen != null) return cfg.approvedRelays.contains(chosen) ? chosen : null;
        return server.equals(single) ? cfg.approvedRelays.get(0) : null;
    }

    Flux<Camera> cameras(String scope) {
        return routes(scope).map(Route::view);
    }

    private Flux<Route> routes(String scope) {
        var cfg = properties.space(scope);
        // A station registered before its first camera can auto-map one server to one approved relay.
        if (cfg.routing.isEmpty() && cfg.approvedRelays.size() == 1) {
            return servers().take(2).collectList().flatMapMany(list -> channels.list()
                .flatMapSequential(b -> resolve(scope, cfg, b, list.size() == 1 ? list.get(0) : null), 8, 1));
        }
        return channels.list().flatMapSequential(b -> resolve(scope, cfg, b, null), 8, 1);
    }

    private Mono<Route> resolve(String scope, AnalyticsProperties.Space cfg, AnalysisChannels.Channel b, String single) {
        if (!b.enabled()) return unavailable(b, "DISABLED");
        var pins = cfg.getCameras().stream().filter(c -> b.deviceId().equals(c.deviceId())).toList();
        if (!pins.isEmpty()) {
            var pin = pins.get(0);
            if (pins.size() != 1 || pin.version() != b.version()) return unavailable(b, "REBIND");
            return Mono.just(new Route(new Camera(b.deviceId(), b.version(), name(pin.ref()), null, "PINNED"), null, null));
        }
        if (cfg.approvedRelays.isEmpty() && (!has(cfg.getSourcesDirectory()) || properties.getRelays().isEmpty())) {
            return unavailable(b, "UNMAPPED");
        }
        return channels.streamRoute(b.sourceId()).flatMap(route -> {
            var approved = approved(cfg, route.server(), single);
            if (approved != null) {
                String ref = "jl-" + sha(scope + "\n" + b.deviceId() + "\n" + b.version() + "\n"
                    + approved + "/" + route.app() + "/" + route.stream()).substring(0, 40);
                var input = JSON.createObjectNode().put("ref", ref).put("origin", approved)
                    .put("app", route.app()).put("stream", route.stream());
                return Mono.just(new Route(new Camera(b.deviceId(), b.version(), ref, null, "REMOTE"), null, input));
            }
            if (!has(cfg.getSourcesDirectory())) return unavailable(b, "NO_RELAY");
            var relays = properties.getRelays().stream().filter(r -> route.server().equals(r.server())).toList();
            if (relays.size() != 1) return unavailable(b, "NO_RELAY");
            String origin = relays.get(0).rtsp().replaceFirst("/+$", "");
            URI uri = URI.create(origin);
            if (!Set.of("rtsp", "rtsps").contains(uri.getScheme()) || uri.getHost() == null
                || uri.getRawQuery() != null || uri.getRawFragment() != null || !uri.getRawPath().isEmpty()
                || uri.getPort() == 0 || uri.getPort() > 65535 || !route.app().matches("[a-zA-Z0-9_-][a-zA-Z0-9_.-]*")) {
                return unavailable(b, "NO_RELAY");
            }
            String rtsp = origin + "/" + route.app() + "/" + route.stream();
            String ref = "jl-" + sha(scope + "\n" + b.deviceId() + "\n" + b.version() + "\n" + rtsp).substring(0, 40);
            return Mono.just(new Route(new Camera(b.deviceId(), b.version(), ref, null, "MOUNTED"), rtsp, null));
        }).onErrorResume(e -> unavailable(b, "NO_RELAY"));
    }

    private static Mono<Route> unavailable(AnalysisChannels.Channel view, String reason) {
        return Mono.just(new Route(new Camera(view.deviceId(), view.version(), null, reason, null), null, null));
    }

    static String sha(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    static Set<String> refs(JsonNode graph) {
        var inputs = graph.path("sources");
        if (!inputs.isArray() || inputs.isEmpty() || inputs.size() > 64) throw invalid("请选择有效的视频通道");
        Set<String> selected = new LinkedHashSet<>();
        for (var source : inputs) {
            if (!selected.add(name(source.path("ref").textValue()))) throw invalid("同一视频源不能重复绑定");
        }
        return selected;
    }

    /** Registering an immutable reference never starts a pull. Only confirmed deployments do that. */
    Mono<Void> prepare(String scope, JsonNode graph, boolean start, boolean canPlay) {
        if (!graph.path("test").isBoolean() || graph.get("test").booleanValue() != scope.equals("test")) {
            return Mono.error(invalid("任务空间与当前空间不匹配"));
        }
        var selected = refs(graph);
        var cfg = properties.space(scope);
        return routes(scope).filter(r -> selected.contains(r.view.ref())).collect(
            () -> new LinkedHashMap<String, Route>(), (map, route) -> {
                if (map.put(route.view.ref(), route) != null) throw invalid("视频源引用重复，请检查通道映射");
            }).flatMap(resolved -> {
                if (!resolved.isEmpty() && !canPlay && start) {
                    return Mono.error(new BusinessException("实时分析需要视频预览权限", 403));
                }
                if (resolved.size() != selected.size()) {
                    if (!scope.equals("test") || !resolved.isEmpty()) return missing();
                    return Flux.fromIterable(selected).concatMap(ref -> {
                        if (cfg.getSamples().stream().anyMatch(s -> ref.equals(s.ref()))) return Mono.empty();
                        return LabSamples.authorize(cfg, ref);
                    }).then();
                }
                return Flux.fromIterable(resolved.values()).flatMap(route -> {
                    Mono<Void> register = Mono.empty();
                    if (route.remote != null) {
                        register = client.post(scope, "/v4/station/sources", route.remote)
                            .filter(reply -> route.view.ref().equals(reply.path("ref").asText()))
                            .switchIfEmpty(Mono.error(new BusinessException("视频分析节点未确认通道引用", 502))).then();
                    } else if (route.rtsp != null) {
                        register = write(cfg.getSourcesDirectory(), route.view.ref(), route.rtsp, scope.equals("test"));
                    }
                    if (!start) return register;
                    return register.then(Mono.defer(() ->
                        channels.retain(route.view.deviceId(), route.view.version(), true)));
                }, 4).then();
            });
    }

    static Mono<Void> missing() {
        return Mono.error(new BusinessException("视频源未接入、已改绑或样本不属于当前空间，请重新选择", 409));
    }

    Mono<Void> renew(String scope, Set<String> refs) {
        if (refs.isEmpty()) return Mono.empty();
        return routes(scope).filter(r -> refs.contains(r.view.ref()))
            .flatMap(r -> channels.retain(r.view.deviceId(), r.view.version(), false)
                .onErrorResume(BusinessException.class, e -> Mono.empty()), 6).then();
    }

    /**
     * Opt-in local/mounted V4 source contract. Link a fully-written owner-only file without
     * replacing a prior registration, including concurrent registration or a stale symlink.
     */
    static Mono<Void> write(String directory, String ref, String uri, boolean test) {
        return Mono.<Void>fromCallable(() -> {
            Path root = Path.of(directory).toRealPath();
            var target = root.resolve(name(ref) + ".json");
            var args = JSON.createObjectNode().put("test", test).put("uri", uri);
            var bytes = JSON.writeValueAsBytes(args);
            var tmp = Files.createTempFile(root, ".jl-", ".tmp",
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            try {
                Files.write(tmp, bytes);
                try {
                    Files.createLink(target, tmp);
                } catch (FileAlreadyExistsException existing) {
                    if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)
                        || Files.size(target) != bytes.length || !Arrays.equals(bytes, Files.readAllBytes(target))) {
                        throw new BusinessException("分析源引用已被占用，未覆盖原配置", 409);
                    }
                }
            } finally {
                Files.deleteIfExists(tmp);
            }
            return null;
        }).subscribeOn(Schedulers.boundedElastic())
          .onErrorMap(e -> !(e instanceof BusinessException),
              e -> new BusinessException("无法登记视频源，请检查源目录挂载和权限", 503));
    }
}
