package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Only installed adapters are eligible. Never load a class, plugin or transport by a name from a graph. */
public interface VisualConnector {
    Set<VisualNode> nodes();

    default Mono<Void> validate(VisualNode type, String id, Map<String, Object> config) {
        return Mono.empty();
    }

    default Flux<Map<String, Object>> subscribe(VisualNode type, ScheduleJob job) {
        return Flux.error(new IllegalArgumentException("该资源不能订阅"));
    }

    default Mono<Void> attach(ExecutionContext context) {
        return Mono.error(new IllegalArgumentException("没有可用的规则插件"));
    }

    /** Attach adapter-owned resources to the job subscription. Never share these between revisions. */
    default Flux<Void> duringJob(VisualNode type, ScheduleJob job, Flux<Void> execution) {
        return execution;
    }

    default Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        return Mono.error(new IllegalArgumentException("该资源不支持动作"));
    }

    default Flux<Map<String, Object>> applyMany(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        return apply(type, job, data)
            .switchIfEmpty(Mono.error(() -> new IllegalStateException("未收到执行结果"))).flux();
    }

    default Mono<Long> batch(ScheduleJob job, List<Map<String, Object>> rows) {
        return Mono.error(new UnsupportedOperationException());
    }
}
