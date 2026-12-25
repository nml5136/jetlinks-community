package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.ResourceAction;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.logging.AccessLogger;
import org.springframework.http.MediaType;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.jetlinks.community.media.analytics.entity.AnalysisReviewEntity;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.jetlinks.community.media.analytics.AnalyticsAccess.*;
import static org.jetlinks.community.media.analytics.AnalyticsOperations.graph;

/** JetLinks station entry point. The independent video gateway never depends on V4 availability. */
@RestController
@RequestMapping("/media/analytics")
@Authorize
@Resource(id = RESOURCE, name = "视频分析")
@Tag(name = "视频分析")
@RequiredArgsConstructor
public class AnalyticsController {
    private final AnalyticsClient client;
    private final AnalyticsProperties properties;
    private final AnalyticsSources sources;
    private final AnalyticsOperations operations;
    private final LabSamples lab;
    private final AnalysisRecords records;
    private final AnalyticsRegistry registry;

    @GetMapping("/status")
    @QueryAction
    public Mono<Map<String, Object>> status(@RequestParam(defaultValue = "test") String space) {
        return require("query").flatMap(auth -> {
            List<String> available = List.of("test", "live").stream().filter(properties::configured).toList();
            var result = new LinkedHashMap<String, Object>();
            result.put("spaces", available);
            result.put("actions", ACTIONS.stream().filter(action -> allows(auth, action)).toList());
            result.put("play", auth.hasPermission(BINDING, "play"));
            result.put("snapshot", auth.hasPermission(BINDING, "snapshot"));
            result.put("connectionRevision", properties.revision());
            if (properties.unavailable) {
                result.put("state", "UNAVAILABLE");
                result.put("message", "接入配置读取失败，请核对站端配置文件及加密密钥");
                return Mono.just(result);
            }
            if (available.isEmpty()) {
                result.put("state", "UNREGISTERED");
                return Mono.just(result);
            }
            String selected = available.contains(space) ? space : available.get(0);
            result.put("space", selected);
            result.put("upload", "test".equals(selected) && LabSamples.enabled(properties.space("test")));
            return client.probe(selected).map(caps -> {
                if (!caps.path("version").asText().matches("4\\.([2-9]|[1-9][0-9]+)\\..*")) {
                    result.put("state", "INCOMPATIBLE");
                } else if (!ready(caps)) {
                    result.put("state", "NOT_READY");
                } else {
                    result.put("state", "READY");
                    result.put("capabilities", caps);
                }
                return result;
            }).onErrorResume(BusinessException.class, e -> {
                result.put("state", "UNAVAILABLE");
                result.put("message", e.getMessage());
                return Mono.just(result);
            });
        });
    }

    static boolean ready(JsonNode caps) {
        var plugins = new java.util.HashSet<String>();
        caps.path("plugins").forEach(plugin -> plugins.add(plugin.asText()));
        return caps.path("gpu").isArray() && !caps.path("gpu").isEmpty()
            && plugins.containsAll(Set.of("nvurisrcbin", "nvv4l2decoder", "nvstreammux", "nvinfer", "nvtracker"));
    }

    @GetMapping("/service")
    @ResourceAction(id = "configure", name = "服务接入配置")
    public Mono<Map<String, Object>> configuration(@RequestParam(defaultValue = "test") String space) {
        return require("configure").flatMap(auth -> registry.configuration(space));
    }

    @GetMapping("/service/discover")
    @ResourceAction(id = "configure", name = "服务接入配置")
    public Mono<List<Map<String, Object>>> discover() {
        return require("configure").flatMap(auth -> registry.discover());
    }

    @PostMapping("/service/probe")
    @ResourceAction(id = "configure", name = "服务接入配置")
    @AccessLogger(ignoreParameter = "*")
    public Mono<Map<String, Object>> probe(@RequestBody Mono<JsonNode> body) {
        return require("configure").then(body).flatMap(input -> registry.probe(input.path("endpoint").asText()));
    }

    @PostMapping("/service/check")
    @ResourceAction(id = "configure", name = "服务接入配置")
    @AccessLogger(ignoreParameter = "*")
    public Mono<Map<String, Object>> check(@RequestBody Mono<JsonNode> body) {
        return require("configure").then(body).flatMap(input -> registry.connect(input, false));
    }

    @PostMapping("/service/save")
    @ResourceAction(id = "configure", name = "服务接入配置")
    @AccessLogger(ignoreParameter = "*")
    public Mono<Map<String, Object>> configure(@RequestBody Mono<JsonNode> body) {
        return require("configure").then(body).flatMap(input -> registry.connect(input, true));
    }

    @PostMapping("/service/remove")
    @ResourceAction(id = "configure", name = "服务接入配置")
    @AccessLogger(ignoreParameter = "*")
    public Mono<Map<String, Boolean>> disconnect(@RequestBody Mono<JsonNode> body) {
        return require("configure").then(body).flatMap(registry::remove);
    }

    @GetMapping("/{space}/resources")
    @QueryAction
    public Mono<JsonNode> resources(@PathVariable String space) {
        return require("query").flatMap(auth -> registry.resources(space, allows(auth, "operate")));
    }

    @PostMapping("/{space}/restart")
    @ResourceAction(id = "operate", name = "分析服务运维")
    public Mono<JsonNode> restart(@PathVariable String space, @RequestBody Mono<JsonNode> body) {
        return require("operate").then(body).flatMap(input -> registry.restart(space, input));
    }

    @GetMapping("/{space}/cameras")
    @QueryAction
    public Flux<AnalyticsSources.Camera> cameras(@PathVariable String space) {
        return require("query").flatMapMany(auth -> sources.cameras(space));
    }

    @GetMapping("/test/samples")
    @QueryAction
    public Mono<List<AnalyticsProperties.Sample>> samples() {
        return require("query").flatMap(auth -> lab.list());
    }

    @GetMapping("/test/samples/{id}/media")
    @ResourceAction(id = "evidence", name = "查看分析证据")
    public Mono<Void> sampleMedia(@PathVariable String id, ServerHttpResponse response) {
        return require("evidence").then(require("save")).flatMap(auth -> lab.stream(id, response));
    }

    @PostMapping(value = "/test/samples", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    @SaveAction
    @AccessLogger(ignoreParameter = "*")
    public Mono<AnalyticsProperties.Sample> upload(@RequestPart("file") Mono<FilePart> file) {
        return require("save").flatMap(auth -> {
            if (!properties.configured("test")) return Mono.error(invalid("未配置测试空间"));
            return client.checkCredential("test").then(file).flatMap(lab::upload);
        });
    }

    @GetMapping("/{space}/discovery")
    @QueryAction
    public Mono<JsonNode> discovery(@PathVariable String space) {
        return read(space, "/v4/discovery");
    }

    @GetMapping("/{space}/catalog")
    @QueryAction
    public Mono<JsonNode> catalog(@PathVariable String space, @RequestParam(defaultValue = "0") long after) {
        return read(space, "/v4/catalog" + page(after, 200));
    }

    @GetMapping("/{space}/catalog/{kind}/{id}/{version}")
    @QueryAction
    public Mono<JsonNode> detail(@PathVariable String space, @PathVariable String kind,
                                  @PathVariable String id, @PathVariable String version) {
        return read(space, asset(kind, id, version));
    }

    @PostMapping("/{space}/catalog")
    @ResourceAction(id = "manage", name = "维护算法及模型")
    @AccessLogger(ignoreParameter = "*")
    public Mono<JsonNode> register(@PathVariable String space, @RequestBody Mono<JsonNode> body) {
        return require("manage").then(body).flatMap(input -> client.post(space, "/v4/catalog", input));
    }

    @PostMapping("/{space}/catalog/{kind}/{id}/{version}/transition")
    @ResourceAction(id = "manage", name = "维护算法及模型")
    public Mono<JsonNode> transition(@PathVariable String space, @PathVariable String kind,
                                    @PathVariable String id, @PathVariable String version, @RequestBody Mono<JsonNode> body) {
        return require("manage").then("live".equals(space) ? require("publish") : Mono.empty())
            .then(body).flatMap(input -> client.post(space, asset(kind, id, version) + "/transition", input));
    }

    @PostMapping("/{space}/instances")
    @SaveAction
    public Mono<JsonNode> instantiate(@PathVariable String space, @RequestBody Mono<JsonNode> body) {
        return require("save").then(body).flatMap(input -> client.post(space, "/v4/instances", input));
    }

    @PostMapping("/{space}/validate")
    @SaveAction
    @AccessLogger(ignoreParameter = "*")
    public Mono<JsonNode> validate(@PathVariable String space, @RequestBody Mono<JsonNode> body) {
        return require("save").then(body).flatMap(input -> operations.deploy(space, input, false, false));
    }

    @PostMapping("/{space}/graphs")
    @SaveAction
    @AccessLogger(ignoreParameter = "*")
    public Mono<JsonNode> deploy(@PathVariable String space, @RequestBody Mono<JsonNode> body) {
        return require("save").then(operate(space, false)).flatMap(auth -> body.flatMap(input ->
            operations.deploy(space, input, true, auth.hasPermission(BINDING, "play"))));
    }

    @GetMapping("/{space}/graphs")
    @QueryAction
    public Mono<JsonNode> graphs(@PathVariable String space) {
        return read(space, "/v4/graphs");
    }

    @GetMapping("/{space}/graphs/{id}")
    @QueryAction
    public Mono<JsonNode> state(@PathVariable String space, @PathVariable String id) {
        return read(space, graph(id));
    }

    @GetMapping("/{space}/graphs/{id}/versions")
    @QueryAction
    public Mono<JsonNode> versions(@PathVariable String space, @PathVariable String id) {
        return read(space, graph(id) + "/versions");
    }

    @GetMapping("/{space}/graphs/{id}/versions/{revision}")
    @QueryAction
    public Mono<JsonNode> version(@PathVariable String space, @PathVariable String id, @PathVariable long revision) {
        return read(space, AnalyticsOperations.revision(id, revision));
    }

    @PostMapping("/{space}/graphs/{id}/rollback")
    @SaveAction
    public Mono<JsonNode> rollback(@PathVariable String space, @PathVariable String id, @RequestBody Mono<JsonNode> body) {
        return require("save").then(operate(space, false)).flatMap(auth -> body.flatMap(input ->
            operations.rollback(space, id, input, auth.hasPermission(BINDING, "play"))));
    }

    @PostMapping("/{space}/graphs/{id}/stop")
    @SaveAction
    public Mono<JsonNode> stop(@PathVariable String space, @PathVariable String id, @RequestBody Mono<JsonNode> body) {
        return require("save").then(operate(space, false)).then(body).flatMap(input -> {
            AnalyticsOperations.number(input, "expected", 1);
            return client.post(space, graph(id) + "/stop", input);
        });
    }

    @GetMapping("/{space}/rollouts")
    @QueryAction
    public Mono<JsonNode> rollouts(@PathVariable String space) {
        return read(space, "/v4/rollouts");
    }

    @GetMapping("/{space}/rollouts/{id}")
    @QueryAction
    public Mono<JsonNode> rollout(@PathVariable String space, @PathVariable String id) {
        return read(space, "/v4/rollouts/" + name(id));
    }

    @PostMapping("/{space}/rollouts")
    @ResourceAction(id = "publish", name = "生产发布及灰度")
    public Mono<JsonNode> create(@PathVariable String space, @RequestBody Mono<JsonNode> body) {
        return require("publish").then(operate(space, true)).then(body)
            .flatMap(input -> operations.plan(space, input));
    }

    @PostMapping("/{space}/rollouts/{id}/steps")
    @ResourceAction(id = "publish", name = "生产发布及灰度")
    public Mono<JsonNode> step(@PathVariable String space, @PathVariable String id, @RequestBody Mono<JsonNode> body) {
        return require("publish").then(operate(space, true)).then(body)
            .flatMap(input -> operations.step(space, id, input));
    }

    @GetMapping("/{space}/graphs/{id}/instruments")
    @QueryAction
    public Mono<JsonNode> instruments(@PathVariable String space, @PathVariable String id) {
        return read(space, graph(id) + "/instruments");
    }

    @GetMapping("/test/graphs/{id}/trace")
    @SaveAction
    public Mono<JsonNode> trace(@PathVariable String id, @RequestParam(defaultValue = "0") long after,
                                @RequestParam(defaultValue = "50") int limit) {
        if (limit > 200) throw invalid("调试跟踪最多一次读取 200 帧");
        return require("save").flatMap(auth -> client.get("test", graph(id) + "/trace" + page(after, limit)));
    }

    @GetMapping("/{space}/graphs/{id}/events")
    @QueryAction
    public Mono<JsonNode> events(@PathVariable String space, @PathVariable String id,
                                 @RequestParam(defaultValue = "0") long after,
                                 @RequestParam(defaultValue = "100") int limit, @RequestParam(required = false) String kind) {
        return read(space, graph(id) + "/events" + page(after, limit) + (kind == null ? "" : "&kind=" + name(kind)));
    }

    @GetMapping("/{space}/correlations")
    @QueryAction
    public Mono<JsonNode> correlations(@PathVariable String space, @RequestParam(defaultValue = "0") long after,
                                       @RequestParam(defaultValue = "100") int limit) {
        return read(space, "/v4/correlations" + page(after, limit));
    }

    @GetMapping("/{space}/graphs/{id}/events/{eventId}/provenance")
    @QueryAction
    public Mono<JsonNode> provenance(@PathVariable String space, @PathVariable String id, @PathVariable String eventId) {
        return read(space, record(id, eventId) + "/provenance");
    }

    @GetMapping("/{space}/graphs/{id}/events/{eventId}/evidence")
    @ResourceAction(id = "evidence", name = "查看分析证据")
    public Mono<Void> evidence(@PathVariable String space, @PathVariable String id, @PathVariable String eventId,
                               @RequestParam(defaultValue = "false") boolean clip, ServerHttpResponse response) {
        return require("evidence").flatMap(auth ->
            client.evidence(space, record(id, eventId) + "/evidence?clip=" + clip, clip, response));
    }

    @GetMapping("/{space}/graphs/{id}/events/{eventId}/reviews")
    @QueryAction
    public Mono<JsonNode> reviews(@PathVariable String space, @PathVariable String id, @PathVariable String eventId) {
        return read(space, record(id, eventId) + "/reviews");
    }

    @PostMapping("/{space}/graphs/{id}/events/{eventId}/reviews")
    @ResourceAction(id = "review", name = "复核分析事件")
    public Mono<JsonNode> review(@PathVariable String space, @PathVariable String id, @PathVariable String eventId,
                                 @RequestBody Mono<JsonNode> body) {
        return require("review").then(body)
            .flatMap(input -> client.post(space, record(id, eventId) + "/reviews", input));
    }

    @GetMapping("/{space}/graphs/{id}/events/{eventId}/decisions")
    @QueryAction
    public Flux<AnalysisReviewEntity> decisions(@PathVariable String space, @PathVariable String id,
                                                @PathVariable String eventId) {
        return require("query").flatMapMany(auth -> {
            if (!properties.configured(space)) return Flux.error(invalid("分析空间未接入"));
            return records.history(space, name(id), event(eventId));
        });
    }

    @PostMapping("/{space}/graphs/{id}/events/{eventId}/decisions")
    @ResourceAction(id = "review", name = "复核分析事件")
    @AccessLogger(ignoreParameter = "*")
    public Mono<AnalysisReviewEntity> decide(@PathVariable String space, @PathVariable String id,
                                            @PathVariable String eventId, @RequestBody Mono<JsonNode> body) {
        return require("review").flatMap(auth -> body.flatMap(input ->
            client.get(space, record(id, eventId) + "/provenance")
                .flatMap(proof -> records.append(space, id, eventId, proof, auth.getUser().getId(), input))));
    }

    private static String record(String id, String eventId) {
        return graph(id) + "/events/" + event(eventId);
    }

    private Mono<JsonNode> read(String scope, String path) {
        return require("query").flatMap(user -> client.get(scope, path));
    }

    private static String asset(String kind, String id, String version) {
        return "/v4/catalog/" + name(kind) + "/" + name(id) + "/" + name(version);
    }

    static String page(long after, int limit) {
        if (after < 0 || limit < 1 || limit > 500) throw invalid("请检查事件游标和分页大小");
        return "?after=" + after + "&limit=" + limit;
    }
}
