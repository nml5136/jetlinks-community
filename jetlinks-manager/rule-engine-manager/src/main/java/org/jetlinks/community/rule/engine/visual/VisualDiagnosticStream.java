package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.Authentication;
import org.jetlinks.community.gateway.external.Message;
import org.jetlinks.community.gateway.external.SubscribeRequest;
import org.jetlinks.community.gateway.external.SubscriptionAuthorization;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

@RequiredArgsConstructor
class VisualDiagnosticStream implements VisualDiagnostics {
    private static final Pattern PATH = Pattern.compile(
        "/rule-engine/(vf-[a-f0-9]{32})/([a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,63})/(event/(?:result|error)|logger/(?:info|warn|error))");
    private static final Duration MAX_AGE = Duration.ofMinutes(10);
    private static final int LIMIT = 64;
    private final VisualFlowStore store;
    private final VisualRunRegistry runs;
    private final AtomicInteger listeners = new AtomicInteger();

    int size() {
        return listeners.get();
    }

    @Override
    public Flux<Message> subscribe(SubscribeRequest request) {
        var match = PATH.matcher(request.getTopic());
        var auth = request.getAuthentication();
        if (!match.matches() || !allowed(auth)) {
            return Flux.just(denied(request));
        }
        String id = match.group(1);
        String node = match.group(2);
        String stream = match.group(3);
        var params = request.getParameter() == null ? Map.of() : request.getParameter();
        if (!(params.get("version") instanceof Number version) || version.intValue() < 1) {
            return Flux.just(denied(request));
        }
        var permission = SubscriptionAuthorization.current()
            .filter(current -> allowed(current) && current.getUser().getId().equals(auth.getUser().getId()))
            .timeout(Duration.ofSeconds(4))
            .switchIfEmpty(Mono.error(VisualFlowStore::absent));
        return Flux.defer(() -> {
            if (listeners.incrementAndGet() > LIMIT) {
                listeners.decrementAndGet();
                return Flux.just(Message.error(request.getId(), request.getTopic(), "实时诊断连接数已达上限"));
            }
            var cursor = new AtomicLong(params.get("after") instanceof Number value ? value.longValue() : -1);
            return permission.then(store.managed(id))
                .filter(row -> row.version() == version.intValue())
                .flatMap(store::published).map(store::checked)
                .filter(model -> model.getNode(node).isPresent())
                .mapNotNull(model -> runs.generation(id))
                .switchIfEmpty(Mono.error(VisualFlowStore::absent))
                .flatMapMany(run -> Flux.interval(Duration.ZERO, Duration.ofSeconds(1))
                    .onBackpressureDrop()
                    .concatMap(tick -> permission.map(checked -> {
                        if (!run.equals(runs.generation(id))) {
                            throw VisualFlowStore.absent();
                        }
                        String runId = VisualRunRegistry.shortId(run);
                        boolean reset = tick == 0 && params.get("runId") instanceof String previous
                            && !previous.equals(runId);
                        var page = runs.page(id, version.intValue(), node, stream, runId, reset ? 0 : cursor.get());
                        cursor.set(page.next());
                        return Message.success(request.getId(), request.getTopic(),
                            Map.of("events", page.events().stream().map(VisualDiagnosticStream::event).toList(),
                                   "next", page.next(), "gap", reset || page.gap(), "dropped", page.dropped(),
                                   "runId", runId, "version", version.intValue()));
                    }), 1))
                .take(MAX_AGE)
                .onErrorResume(error -> Mono.just(denied(request)))
                .doFinally(signal -> listeners.decrementAndGet());
        });
    }

    private static boolean allowed(Authentication auth) {
        return auth != null && auth.getUser() != null && auth.hasPermission(VisualAccess.RESOURCE, "query")
            && auth.hasPermission(VisualAccess.RESOURCE, "debug");
    }

    private static Message denied(SubscribeRequest request) {
        return Message.error(request.getId(), request.getTopic(), "实时诊断已停止，请核对权限、运行版本和节点");
    }

    // The existing gateway serializes maps with Fastjson, while HTTP serializes the Result record with Jackson.
    private static Map<String, Object> event(VisualRunRegistry.Result row) {
        return Map.of("instanceId", row.instanceId(), "nodeId", row.nodeId(), "version", row.version(),
            "sequence", row.sequence(), "timestamp", row.timestamp(), "runId", row.runId(),
            "outcome", row.outcome(), "summary", row.summary());
    }
}
