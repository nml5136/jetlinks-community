package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static org.jetlinks.community.media.analytics.AnalyticsAccess.invalid;
import static org.jetlinks.community.media.analytics.AnalyticsProperties.has;
import static org.jetlinks.community.media.analytics.StationProfileStore.*;

/** One approved V4 server per station. Discovery is credential-free and does not enumerate networks. */
@Slf4j
@Component
final class AnalyticsRegistry {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<String> SPACES = List.of("test", "live");
    private final AnalyticsProperties properties;
    private final AnalyticsClient client;
    private final AnalyticsSources sources;
    private final AnalyticsOperations operations;
    private final StationProfileStore store;
    private volatile Profile profile;

    AnalyticsRegistry(AnalyticsProperties properties, AnalyticsClient client, AnalyticsSources sources,
                      AnalyticsOperations operations, StationProfileStore store) {
        this.properties = properties;
        this.client = client;
        this.sources = sources;
        this.operations = operations;
        this.store = store;
        properties.initialize = store.load().doOnNext(this::activate)
            .onErrorResume(failure -> {
                properties.unavailable = true;
                log.error("无法加载分析服务配置。请核对站端密钥、授权地址和加密配置文件");
                return Mono.empty();
            }).then().cache();
    }

    private static String normalize(String address) {
        try {
            if (has(address) && address.length() <= 512) {
                URI uri = URI.create(address.trim().replaceFirst("/+$", ""));
                if (uri.getHost() != null && uri.getRawUserInfo() == null && uri.getRawQuery() == null
                    && uri.getRawFragment() == null && uri.getRawPath().isEmpty()
                    && (uri.getPort() == -1 || uri.getPort() > 0 && uri.getPort() <= 65535)
                    && Set.of("https", "http").contains(uri.getScheme())) return uri.toString();
            }
        } catch (IllegalArgumentException ignored) {
            // Invalid addresses never appear in errors or logs.
        }
        throw invalid("请指定受信任的分析服务根地址");
    }

    private List<String> candidates() {
        Set<String> origins = new LinkedHashSet<>();
        if (profile != null && !profile.accounts().isEmpty()) origins.add(profile.endpoint());
        if (has(properties.getEndpoint())) origins.add(normalize(properties.getEndpoint()));
        for (var entry : properties.getTrustedEndpoints()) origins.add(normalize(entry));
        origins.add("http://127.0.0.1:18942");
        origins.add("http://127.0.0.1:19452");
        return origins.stream().limit(24).toList();
    }

    // A manual cross-host probe accepts one literal private HTTPS endpoint only. No DNS,
    // credentials, path, redirects or arbitrary ports. Other destinations require operator approval.
    static boolean privateHttps(String address) {
        if (!address.matches("https://(?:[1-9][0-9]{0,2}\\.)" +
            "(?:(?:0|[1-9][0-9]{0,2})\\.){2}(?:0|[1-9][0-9]{0,2})(?::443|:8443)?")) return false;
        String[] octets = URI.create(address).getHost().split("\\.");
        for (String part : octets) if (Integer.parseInt(part) > 255) return false;
        int a = Integer.parseInt(octets[0]), b = Integer.parseInt(octets[1]);
        return a == 10 || a == 172 && b >= 16 && b <= 31 || a == 192 && b == 168;
    }

    private String approved(String input) {
        var value = normalize(input);
        if (!candidates().contains(value) && !(properties.isPrivateHttps() && privateHttps(value))) {
            throw invalid("请使用受信地址，或使用站端允许的内网 HTTPS 地址");
        }
        return value;
    }

    private void activate(Profile active) {
        var spaces = new LinkedHashMap<String, AnalyticsProperties.Space>();
        if (!active.accounts().isEmpty()) approved(active.endpoint());
        for (var entry : active.accounts().entrySet()) {
            var account = entry.getValue();
            var initial = properties.initial(entry.getKey());
            var original = account.mounted() && has(properties.getEndpoint())
                && normalize(properties.getEndpoint()).equals(active.endpoint());
            if (account.key() == null && (!original || !has(initial.getTokenFile()))) {
                throw invalid("站端凭据引用已改变");
            }
            var settings = original ? initial.copy() : new AnalyticsProperties.Space();
            settings.managed = true;
            settings.tenant = account.tenant();
            settings.key = account.key();
            if (account.key() != null) settings.setTokenFile(null);
            settings.approvedRelays = account.origins();
            settings.routing = account.links();
            spaces.put(entry.getKey(), settings);
        }
        properties.activate(new AnalyticsProperties.Station(active.endpoint(), active.revision(), Map.copyOf(spaces)));
        profile = active;
    }

    private Map<String, Account> current() {
        if (profile != null) return new LinkedHashMap<>(profile.accounts());
        Map<String, Account> base = new LinkedHashMap<>();
        for (String space : SPACES) if (properties.configured(space)) {
            base.put(space, new Account(null, null, true, List.of(), Map.of()));
        }
        return base;
    }

    private Mono<Void> commit(String endpoint, long revision, Map<String, Account> assignments) {
        if (revision != properties.revision()) return Mono.error(conflict());
        var next = new Profile(endpoint, revision + 1, Map.copyOf(assignments));
        // Finish activation even if the submitting browser is closed after the atomic write.
        return store.save(next).then(Mono.<Void>fromRunnable(() -> {
            activate(next);
            operations.resetBindings();
        })).cache();
    }

    private static BusinessException conflict() {
        return new BusinessException("服务接入已更新，请刷新后再操作", 409);
    }

    private String scope(JsonNode request) {
        var key = request.path("space").asText();
        properties.initial(key);
        if (properties.unavailable) throw new BusinessException("站端接入配置不可读，未覆盖原配置", 503);
        var expected = request.path("expected");
        if (!expected.isIntegralNumber() || !expected.canConvertToLong()
            || expected.longValue() != properties.revision()) throw conflict();
        return key;
    }

    private static boolean compatible(String version) {
        return version != null && version.matches("4\\.([2-9]|[1-9][0-9]+)\\.[0-9]+(?:[-+][a-zA-Z0-9_.-]+)?");
    }

    private Mono<JsonNode> health(String endpoint) {
        return client.verify(endpoint, null, "/healthz")
            .filter(h -> "aistation-control".equals(h.path("service").asText()) && "ok".equals(h.path("status").asText()))
            .switchIfEmpty(Mono.error(invalid("目标未返回 AIStation 服务标识")));
    }

    Mono<Map<String, Object>> probe(String input) {
        var address = approved(input);
        return health(address).map(h -> {
            var version = h.path("version").asText();
            return Map.<String, Object>of("endpoint", address, "online", true,
                "version", compatible(version) ? version : "", "compatible", compatible(version));
        });
    }

    Mono<List<Map<String, Object>>> discover() {
        return Flux.fromIterable(candidates()).flatMapSequential(address -> probe(address)
            .onErrorReturn(Map.of("endpoint", address, "online", false, "compatible", false)), 6, 1).collectList();
    }

    private Mono<List<Map<String, String>>> routes(List<String> origins, Map<String, String> chosen) {
        return sources.servers().collectList().flatMapMany(servers -> Flux.fromIterable(servers).map(server -> {
            var key = AnalyticsSources.serverKey(server);
            var label = "媒体服务 " + key.substring(0, 8);
            try {
                URI url = URI.create(server);
                if (url.getHost() != null) label = url.getHost() + (url.getPort() < 0 ? "" : ":" + url.getPort());
            } catch (Exception ignored) {}
            var selected = chosen.getOrDefault(key, origins.size() == 1 && servers.size() == 1 && chosen.isEmpty()
                ? origins.get(0) : "");
            return Map.of("id", key, "name", label, "origin", origins.contains(selected) ? selected : "");
        })).collectList();
    }

    Mono<Map<String, Object>> configuration(String space) {
        var cfg = properties.space(space);
        var view = new LinkedHashMap<String, Object>();
        view.put("revision", properties.revision());
        view.put("endpoint", has(properties.address()) ? normalize(properties.address()) : "");
        view.put("active", properties.configured(space));
        view.put("configured", SPACES.stream().filter(properties::configured).toList());
        view.put("credential", cfg.key != null ? "STORED" : has(cfg.getTokenFile()) ? "FILE" : "NONE");
        view.put("tenant", cfg.tenant == null ? "" : cfg.tenant);
        view.put("origins", cfg.approvedRelays);
        view.put("mounted", has(cfg.getSourcesDirectory()) && !properties.getRelays().isEmpty());
        view.put("candidates", candidates());
        view.put("privateHttps", properties.isPrivateHttps());
        view.put("manual", !cfg.getCameras().isEmpty());
        return routes(cfg.approvedRelays, cfg.routing).map(list -> {
            view.put("servers", list);
            return view;
        });
    }

    /** A pre-extension V4 can still be verified against its locally mounted identity. */
    private Mono<JsonNode> mountedIdentity(String key, String space, String endpoint) {
        return Mono.<JsonNode>fromCallable(() -> {
            var cfg = properties.initial(space);
            if (!has(properties.getEndpoint()) || !normalize(properties.getEndpoint()).equals(endpoint)
                || !has(cfg.getTokenFile())) throw invalid("请更新 V4 服务以支持身份校验");
            Path file = Path.of(cfg.getTokenFile());
            String name = file.getFileName().toString();
            if (!name.endsWith(".token")) throw invalid("请挂载配套的 V4 授权文件");
            Path path = file.resolveSibling(name.substring(0, name.length() - 6) + ".json");
            if (Files.size(path) > 4096) throw invalid("授权文件无效");
            var identity = JSON.readTree(Files.readAllBytes(path));
            if (!AnalyticsSources.sha(key).equals(identity.path("sha256").asText())) {
                throw invalid("凭据未通过站端身份校验，请更新 V4 服务");
            }
            return JSON.createObjectNode().set("principal", identity.path("principal"));
        }).subscribeOn(Schedulers.boundedElastic()).onErrorMap(e -> !(e instanceof BusinessException),
            e -> invalid("无法核对凭据身份，请更新 V4 服务或挂载配套授权文件"));
    }

    private static List<String> origins(JsonNode info) {
        var allowed = new LinkedHashSet<String>();
        for (JsonNode item : info.path("relays")) {
            var text = item.asText();
            if (allowed.size() >= 48 || text.length() > 512 ||
                !text.matches("rtsps?://(?:[a-zA-Z0-9_.-]+|\\[[0-9a-fA-F:]+\\])(?::[0-9]{1,5})?")) {
                throw invalid("服务返回的媒体中继配置无效");
            }
            allowed.add(text);
        }
        return List.copyOf(allowed);
    }

    Mono<Map<String, Object>> connect(JsonNode request, boolean save) {
        var space = scope(request);
        var endpoint = approved(request.path("endpoint").asText());
        var assignments = current();
        var previous = assignments.get(space);
        var supplied = request.path("token").asText("").trim();
        if (!assignments.isEmpty() && !endpoint.equals(normalize(properties.address()))) {
            throw invalid("请先解除原服务各空间的接入，再切换到其他服务地址");
        }
        if (supplied.isEmpty() && previous == null) throw invalid("请输入此空间的接入密钥");
        if (!supplied.isEmpty() && !supplied.matches("[A-Za-z0-9_-]{24,200}")) throw invalid("接入密钥格式无效");
        Mono<String> credential = supplied.isEmpty() ? client.token(space).cache() : Mono.just(supplied);
        var other = space.equals("live") ? "test" : "live";
        return health(endpoint).flatMap(info -> {
            if (!compatible(info.path("version").textValue())) return Mono.error(invalid("需要 AIStation V4.2 或兼容版本"));
            return credential;
        }).flatMap(key -> {
            Mono<Void> distinct = properties.configured(other) ? client.token(other).flatMap(s -> key.equals(s)
                ? Mono.error(invalid("测试与生产空间必须使用不同密钥")) : Mono.empty()) : Mono.empty();
            return distinct.then(client.verify(endpoint, key, "/v4/station")
                .onErrorResume(BusinessException.class, e -> e.getStatus() == 404
                    ? mountedIdentity(key, space, endpoint) : Mono.error(e)));
        }).flatMap(identity -> {
            var user = identity.path("principal");
            var tenant = AnalyticsAccess.name(user.path("tenant").textValue());
            if (!user.path("test").isBoolean() || user.path("test").asBoolean() != space.equals("test")) {
                return Mono.error(invalid("密钥所属空间与当前选择不一致"));
            }
            if (!"admin".equals(user.path("role").asText())) {
                return Mono.error(invalid("该密钥没有任务管理权限，请使用 V4 管理身份"));
            }
            if (previous != null && previous.tenant() != null && !tenant.equals(previous.tenant())) {
                return Mono.error(invalid("更换密钥时不能切换租户"));
            }
            var origins = origins(identity);
            var selected = new LinkedHashMap<String, String>();
            if (request.has("links")) {
                if (!request.path("links").isObject() || request.path("links").size() > 128) {
                    throw invalid("请核对中继映射");
                }
                request.path("links").fields().forEachRemaining(pair -> {
                    if (!pair.getKey().matches("[0-9a-f]{32}") || !origins.contains(pair.getValue().asText())) {
                        throw invalid("只能选择分析节点批准的中继地址");
                    }
                    selected.put(pair.getKey(), pair.getValue().asText());
                });
            } else if (previous != null) {
                previous.links().forEach((server, origin) -> {
                    if (origins.contains(origin)) selected.put(server, origin);
                });
            }
            return Mono.zip(credential.flatMap(key -> client.verify(endpoint, key, "/v4/capabilities")),
                routes(origins, selected)).flatMap(pair -> {
                var caps = pair.getT1();
                if (!compatible(caps.path("version").textValue()) || !AnalyticsController.ready(caps)) {
                    return Mono.error(invalid("推理节点尚未就绪，请检查 GPU 和 DeepStream 插件"));
                }
                var result = new LinkedHashMap<String, Object>();
                result.put("tenant", tenant);
                result.put("space", space);
                result.put("version", caps.path("version").asText());
                result.put("gpu", caps.path("gpu"));
                result.put("sdk", caps.path("sdk").asText());
                result.put("origins", origins);
                result.put("servers", pair.getT2());
                result.put("restart", identity.path("restart").asBoolean());
                result.put("resources", identity.path("resources").asBoolean());
                if (!save) return Mono.just((Map<String,Object>) result);
                // Never silently send a newly bound media server to a different server's relay.
                var effective = new LinkedHashMap<String, String>();
                if (!origins.isEmpty()) {
                    for (var media : pair.getT2()) {
                        if (!has(media.get("origin"))) return Mono.error(invalid("请为每个媒体服务选择对应的中继"));
                        effective.put(media.get("id"), media.get("origin"));
                    }
                    if (request.has("links") && !effective.keySet().containsAll(selected.keySet())) {
                        return Mono.error(invalid("通道绑定已变更，请重新验证连接"));
                    }
                }
                String secret = supplied.isEmpty() ? previous.key() : supplied;
                boolean keepMount = previous != null && previous.mounted() &&
                    (supplied.isEmpty() || tenant.equals(previous.tenant()));
                var next = new Account(tenant, secret, keepMount, origins, Map.copyOf(effective));
                assignments.put(space, next);
                var changing = previous != null && (!previous.links().equals(next.links())
                    || !previous.origins().equals(next.origins()) || previous.mounted() != keepMount);
                var safe = changing ? idle(space, false) : Mono.<Void>empty();
                return safe.then(Mono.defer(() -> commit(endpoint, request.get("expected").longValue(), assignments)))
                    .thenReturn((Map<String,Object>) result);
            });
        });
    }

    private Mono<Void> idle(String space, boolean detachOffline) {
        return client.get(space, "/v4/graphs")
            .onErrorResume(BusinessException.class, e -> detachOffline && (e.getStatus() >= 500)
                ? Mono.just(JSON.createArrayNode()) : Mono.error(e))
            .flatMap(rows -> {
                if (!rows.isArray()) return Mono.error(invalid("无法核对任务状态"));
                for (var row : rows) if (row.path("target").asText().equals("RUNNING")) {
                    return Mono.error(new BusinessException("请先停止该空间正在运行的任务", 409));
                }
                return Mono.empty();
            });
    }

    Mono<Map<String, Boolean>> remove(JsonNode request) {
        var space = scope(request);
        var active = current();
        if (!request.path("confirm").asBoolean() || active.remove(space) == null) {
            throw invalid("请明确确认解除当前空间的接入");
        }
        return idle(space, request.path("offline").asBoolean(false))
            .then(Mono.defer(() -> commit(active.isEmpty() ? "" : normalize(properties.address()),
                request.get("expected").longValue(), active)))
            .thenReturn(Map.of("removed", true));
    }

    Mono<JsonNode> resources(String space, boolean operator) {
        return client.get(space, "/v4/station/resources").map(data -> {
            if (!(data instanceof ObjectNode values)) throw invalid("资源数据格式无效");
            var result = JSON.createObjectNode();
            result.put("instance", AnalyticsAccess.name(values.path("instance").textValue()));
            result.put("restart", operator && values.path("restart").asBoolean(false));
            result.put("busy", values.path("busy").asBoolean(true));
            for (var field : List.of("sampled_at", "uptime_s", "cpu_percent", "disk_used_mib",
                "disk_total_mib", "memory_used_mib", "memory_total_mib")) {
                if (values.path(field).isNumber()) result.set(field, values.get(field));
            }
            var cards = result.putArray("gpus");
            for (var card : values.path("gpus")) {
                if (cards.size() >= 32 || !card.path("index").isInt() || !card.path("name").isTextual()) continue;
                var view = cards.addObject().put("index", card.get("index").asInt()).put("name", card.get("name").asText());
                for (var field : List.of("utilization", "memory_used_mib", "memory_total_mib", "temperature_c", "power_w")) {
                    if (card.path(field).isNumber()) view.set(field, card.get(field));
                }
            }
            return (JsonNode) result;
        }).onErrorResume(BusinessException.class, e -> e.getStatus() == 404
            ? Mono.just(JSON.createObjectNode().put("unsupported", true).put("restart", false)) : Mono.error(e));
    }

    Mono<JsonNode> restart(String space, JsonNode request) {
        String instance = AnalyticsAccess.name(request.path("instance").textValue());
        if (!request.path("confirm").asBoolean() || !space.equals(scope(request))) throw invalid("请明确确认重启分析服务");
        return resources(space, true).flatMap(values -> {
            if (!values.path("restart").asBoolean()) return Mono.error(new BusinessException("该节点未开放重启权限", 403));
            if (values.path("busy").asBoolean(true)) return Mono.error(new BusinessException("任务或灰度操作尚未结束", 409));
            if (!instance.equals(values.path("instance").asText())) return Mono.error(conflict());
            return client.post(space, "/v4/station/restart", JSON.createObjectNode().put("instance", instance))
                .filter(reply -> reply.path("accepted").asBoolean() && instance.equals(reply.path("instance").asText()))
                .switchIfEmpty(Mono.error(new BusinessException("未确认重启结果，请检查服务状态", 502)))
                .map(reply -> (JsonNode) JSON.createObjectNode().put("accepted", true).put("instance", instance));
        });
    }
}
