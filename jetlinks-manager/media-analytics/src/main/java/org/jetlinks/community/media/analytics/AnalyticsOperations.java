package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.jetlinks.community.media.analytics.AnalyticsAccess.invalid;
import static org.jetlinks.community.media.analytics.AnalyticsAccess.name;

/** V4 owns graph state, optimistic revisions and recovery. Never retry a timed-out mutation. */
@Service
@RequiredArgsConstructor
@Slf4j
final class AnalyticsOperations implements SmartLifecycle {
    private final AnalyticsProperties properties;
    private final AnalyticsClient client;
    private final AnalyticsSources sources;
    private final Map<String, Map<Revision, Set<String>>> cache = new ConcurrentHashMap<>();
    private volatile Disposable watcher;
    private boolean started;

    static String graph(String id) {
        return "/v4/graphs/" + name(id);
    }

    static String revision(String graph, long revision) {
        if (revision < 1) throw invalid("任务修订号无效");
        return graph(graph) + "/versions/" + revision;
    }

    static long number(JsonNode body, String key, int min) {
        var value = body.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < min) {
            throw invalid("缺少有效修订号");
        }
        return value.longValue();
    }

    Mono<JsonNode> deploy(String scope, JsonNode input, boolean apply, boolean canPlay) {
        var graph = input.path("graph");
        name(graph.path("graph").textValue());
        number(input, "expected", 0);
        // Never retry or silently force a graph rebuild on a failed in-place update.
        ObjectNode body = (ObjectNode) input.deepCopy();
        JsonNode preview = body.remove("preview");
        return client.checkCredential(scope)
            .then(Mono.defer(() -> sources.prepare(scope, graph, false, canPlay)))
            .then(Mono.defer(() -> client.post(scope, "/v4/validate", body)))
            .flatMap(result -> {
                if (!apply) return Mono.just(result);
                if (preview == null || !preview.isTextual() || !preview.asText().matches("[a-f0-9]{64}")
                    || !preview.asText().equals(result.path("digest").asText())) {
                    return Mono.error(new BusinessException("任务或依赖已变更，请重新预检", 409));
                }
                return sources.prepare(scope, graph, true, canPlay)
                    .then(Mono.defer(() -> client.post(scope, "/v4/graphs", body)));
            });
    }

    Mono<JsonNode> rollback(String scope, String id, JsonNode input, boolean canPlay) {
        number(input, "expected", 1);
        return client.get(scope, revision(id, number(input, "revision", 1)))
            .flatMap(spec -> sources.prepare(scope, spec, true, canPlay))
            .then(Mono.defer(() -> client.post(scope, graph(id) + "/rollback", input)));
    }

    // V4 rollouts replace a model in an existing graph. Check the pinned baseline
    // sources again before a rollout starts or moves to a new group. The V4 owner
    // retains its original optimistic lock on all graphs in the rollout.
    private Mono<Void> checkTargets(String scope, JsonNode request) {
        var groups = request.path("groups");
        if (!groups.isArray() || groups.isEmpty() || groups.size() > 32) throw invalid("灰度分组无效");
        var targets = new java.util.LinkedHashMap<String, Long>();
        for (var group : groups) {
            if (!group.isArray() || group.isEmpty() || group.size() > 16) throw invalid("灰度分组无效");
            for (var item : group) {
                var id = name(item.path("graph").textValue());
                if (targets.put(id, number(item, "expected", 1)) != null || targets.size() > 64) {
                    throw invalid("灰度任务重复或超出上限");
                }
            }
        }
        return Flux.fromIterable(targets.entrySet())
            .flatMap(entry -> client.get(scope, revision(entry.getKey(), entry.getValue()))
                .flatMap(spec -> sources.prepare(scope, spec, false, true)), 4)
            .then();
    }

    Mono<JsonNode> plan(String scope, JsonNode request) {
        return checkTargets(scope, request)
            .then(Mono.defer(() -> client.post(scope, "/v4/rollouts", request)));
    }

    Mono<JsonNode> step(String scope, String id, JsonNode input) {
        String path = "/v4/rollouts/" + name(id);
        long expected = number(input, "expected", 1);
        var action = input.path("action").asText();
        if (!Set.of("advance", "rollback", "finalize").contains(action)) throw invalid("灰度操作无效");
        if (action.equals("finalize")) return client.post(scope, path + "/steps", input);
        return client.get(scope, path).flatMap(current -> {
            if (number(current, "version", 1) != expected) {
                return Mono.error(new BusinessException("灰度计划已被更新，请先刷新", 409));
            }
            return checkTargets(scope, current.path("request"));
        }).then(Mono.defer(() -> client.post(scope, path + "/steps", input)));
    }

    /** Resolve the source set only for new revisions. Recheck current bindings every pass. */
    Mono<Void> renew(String scope) {
        Map<Revision, Set<String>> previous = cache.getOrDefault(scope, Map.of());
        return client.get(scope, "/v4/graphs")
            .flatMapMany(rows -> Flux.fromIterable(rows).filter(r -> "RUNNING".equals(r.path("target").asText())))
            .flatMap(row -> {
                var key = new Revision(name(row.path("graph").textValue()), number(row, "revision", 1));
                if (previous.containsKey(key)) return Mono.just(Map.entry(key, previous.get(key)));
                return client.get(scope, revision(key.id, key.number))
                    .map(AnalyticsSources::refs)
                    .map(refs -> Map.entry(key, refs))
                    .onErrorResume(e -> Mono.empty());
            }, 4)
            .collectMap(Map.Entry::getKey, Map.Entry::getValue)
            .flatMap(active -> {
                cache.put(scope, active);
                var refs = new HashSet<String>();
                active.values().forEach(refs::addAll);
                return sources.renew(scope, refs);
            });
    }

    synchronized void resetBindings() {
        cache.clear();
        if (started) {
            stop();
            start();
        }
    }

    private record Revision(String id, long number) {}

    @Override
    public synchronized void start() {
        if (started) return;
        started = true;
        properties.initialize.subscribe(null, error -> log.error("初始化视频分析配置失败"), this::watchConfigured);
    }

    private synchronized void watchConfigured() {
        if (!started || isRunning()) return;
        var scopes = List.of("test", "live").stream().filter(properties::configured).toList();
        if (scopes.isEmpty()) return;
        watcher = Flux.fromIterable(scopes)
            .flatMap(space -> Mono.defer(() -> renew(space)).timeout(Duration.ofSeconds(26))
                .onErrorResume(e -> {
                    log.debug("视频分析任务拉流续约失败，等待下轮检测 ({})", e.getClass().getSimpleName());
                    return Mono.empty();
                }), 2)
            .repeatWhen(end -> end.delayElements(Duration.ofSeconds(12)))
            .subscribe();
    }

    @Override
    public boolean isRunning() {
        return watcher != null && !watcher.isDisposed();
    }

    @Override
    public synchronized void stop() {
        started = false;
        if (watcher != null) watcher.dispose();
        cache.clear();
    }
}
