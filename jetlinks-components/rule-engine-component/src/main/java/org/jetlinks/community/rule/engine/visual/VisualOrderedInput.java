package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.function.Function;

/** A single source owns the handoff, including both the high and low branches of its window. */
final class VisualOrderedInput implements Disposable {
    private final Sinks.Many<Map<String, Object>> samples = Sinks.many().unicast()
        .onBackpressureBuffer(new ArrayBlockingQueue<>(64));
    private final ScheduleJob job;
    private final VisualRunRegistry runs;
    private final Disposable worker;

    VisualOrderedInput(ScheduleJob job, VisualRunRegistry runs, Function<Map<String, Object>, Mono<Void>> forward) {
        this.job = job;
        this.runs = runs;
        // The task owns the subscription. Only the small, decoded sample crosses this boundary,
        // never a pooled TopicPayload or the publisher's authentication context.
        worker = samples.asFlux()
            .publishOn(Schedulers.parallel(), 1)
            .concatMap(forward, 0)
            .subscribe(ignored -> {}, error -> runs.reject(job, "input-failed"));
    }

    synchronized void offer(Map<String, Object> sample) {
        if (runs.active(job) && samples.tryEmitNext(sample).isFailure()) {
            // A dropped reading invalidates a consecutive threshold. Require a fresh warmup.
            runs.reject(job, "input-overflow");
        }
    }

    @Override
    public void dispose() {
        worker.dispose();
    }
}
