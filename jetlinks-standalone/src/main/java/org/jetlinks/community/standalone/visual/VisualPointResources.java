package org.jetlinks.community.standalone.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.Authentication;
import org.jetlinks.community.collector.CollectorChannelService;
import org.jetlinks.community.collector.CollectorDiagnostic;
import org.jetlinks.community.collector.CollectorRuntime;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.*;

@RequiredArgsConstructor
final class VisualPointResources implements VisualResourceProvider, VisualConnector {
    private final ObjectProvider<CollectorRuntime> runtime;
    private final ObjectProvider<CollectorChannelService> channels;

    public Set<String> kinds() {
        return Set.of("channels", "collectors", "points");
    }

    public Set<VisualNode> nodes() {
        return Set.of(VisualNode.POINT);
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        VisualResourceProvider.allow(auth, "modbus-channel", "query");
        VisualResourceProvider.allow(auth, "modbus-channel", "read");
        Flux<CollectorRuntime.Point> source = runtime.getObject().points();
        if (query.kind().equals("channels")) {
            return query.page(source.distinct(CollectorRuntime.Point::channel).map(p -> new Option(p.channel(), p.channelName())));
        }
        boolean collectors = query.kind().equals("collectors");
        String[] parent = query.parents(collectors ? 1 : 2);
        source = source.filter(point -> point.channel().equals(parent[0]));
        if (collectors) {
            return query.page(source.distinct(CollectorRuntime.Point::collector)
                .map(point -> new Option(point.collector(), point.collectorName())));
        }
        return query.page(source.filter(point -> point.collector().equals(parent[1]))
            .map(point -> new Option(point.id(), point.name(), "@point:" + query.parent() + ":" + point.id())));
    }

    @SuppressWarnings("unchecked")
    private static List<String> selected(Map<String, Object> config, String[] ref) {
        return (List<String>) config.getOrDefault("pointIds", List.of(ref[3]));
    }

    public Mono<Void> validate(VisualNode type, String id, Map<String, Object> config) {
        boolean polling = "subscribe".equals(config.get("operation"));
        if (!polling && !config.containsKey("pointIds")) return Mono.empty();
        var ref = VisualRef.parts((String) config.get("resource"), "point", 4, id, "resource");
        var points = selected(config, ref);
        return runtime.getObject().points()
            .filter(point -> point.channel().equals(ref[1]) && point.collector().equals(ref[2]) && points.contains(point.id()))
            .filter(point -> !polling || point.polling()).map(CollectorRuntime.Point::id).distinct().count()
            .filter(count -> count == points.size())
            .switchIfEmpty(Mono.error(new VisualFlowException(id, "operation", "所选点位不可用，或订阅通道未开启轮询"))).then();
    }

    private static Map<String, Object> sample(CollectorDiagnostic row) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("timestamp", row.timestamp());
        data.put("quality", row.quality());
        data.put("pointId", row.pointId());
        if (row.value() != null) data.put("value", row.value());
        return data;
    }

    public Flux<Map<String, Object>> subscribe(VisualNode type, ScheduleJob job) {
        var p = VisualRef.parts((String) job.getConfiguration().get("resource"), "point", 4, job.getNodeId(), "resource");
        return Flux.fromIterable(selected(job.getConfiguration(), p))
            .flatMap(point -> runtime.getObject().readings(p[1], p[2], point), 32, 1).map(VisualPointResources::sample);
    }

    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        return applyMany(type, job, data).single();
    }

    public Flux<Map<String, Object>> applyMany(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var p = VisualRef.parts((String) job.getConfiguration().get("resource"), "point", 4, job.getNodeId(), "resource");
        var points = selected(job.getConfiguration(), p);
        return channels.getObject().trial(p[1], p[2], points, null)
            .filter(row -> points.contains(row.pointId()) && row.collectorId().equals(p[2]))
            .collectMap(CollectorDiagnostic::pointId)
            .filter(rows -> rows.keySet().containsAll(points))
            .switchIfEmpty(Mono.error(() -> new IllegalStateException("采集结果缺失")))
            .flatMapMany(rows -> Flux.fromIterable(points).map(rows::get)).map(row -> {
                Map<String, Object> result = new LinkedHashMap<>(data);
                result.remove("value");
                result.putAll(sample(row));
                return result;
            });
    }
}
