package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.RuleDataHelper;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.function.Function;

/** Keep the existing delay executor, but never make a device publisher wait for its timer. */
public final class VisualDelayInput {
    private static final int MAX_PENDING = 64;

    private VisualDelayInput() {
    }

    public static boolean extended(ScheduleJob job) {
        return VisualRunRegistry.isVisual(job) && !"delay".equals(job.getConfiguration().get("pauseType"));
    }

    public static Disposable subscribe(Flux<RuleData> input, Function<RuleData, Mono<Boolean>> listener,
                                       ScheduleJob job, VisualRunRegistry runs) {
        // DelayTaskExecutor owns this subscription. Disposal also cancels every outstanding timer.
        // Drop new input at capacity instead of queueing messages beyond their intended delay.
        var timing = new VisualDelay();
        return input.onBackpressureDrop(ignored -> runs.record(job, "dropped", Map.of()))
                    .flatMap(data -> Mono.defer(() -> {
                        if (!extended(job)) return listener.apply(data);
                        var values = RuleDataHelper.toContextMap(data);
                        long delay = timing.waitMillis(job.getConfiguration(), values, System.currentTimeMillis(),
                            java.util.concurrent.ThreadLocalRandom.current());
                        if (delay < 0) {
                            runs.record(job, Boolean.TRUE.equals(job.getConfiguration().get("errorOnDrop"))
                                ? "rate-failed" : "dropped", values);
                            return Mono.empty();
                        }
                        if (delay == 0) return listener.apply(data);
                        return Mono.delay(java.time.Duration.ofMillis(delay)).then(Mono.defer(() -> listener.apply(data)));
                    })
                                         .onErrorResume(error -> {
                                             runs.record(job, "failed", RuleDataHelper.toContextMap(data));
                                             return Mono.empty();
                                         }), MAX_PENDING, 1)
                    .subscribe(ignored -> {}, error -> runs.record(job, "failed", Map.of()));
    }
}
