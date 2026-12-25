package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.RuleDataHelper;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.task.Output;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Capture only the local, active job's output. A delayed completion must not publish to a new
 * generation. Terminal timer, delay and filter nodes also need a result when there are no links.
 */
public record VisualOutput(Output delegate, ScheduleJob job, VisualRunRegistry runs) implements Output {
    private boolean active() {
        return runs != null && runs.active(job);
    }

    @Override
    public Mono<Boolean> write(Publisher<RuleData> data) {
        return Flux.from(data).concatMap(item -> {
            if (!active()) {
                return Mono.just(false);
            }
            if (VisualNode.ofExecutor(job.getExecutor()).needsInput(job.getConfiguration()) || VisualNode.TIMER.type.equals(job.getExecutor())) {
                runs.record(job, "output", RuleDataHelper.toContextMap(item));
            }
            return delegate.write(item);
        }).reduce(false, Boolean::logicalOr);
    }

    @Override
    public Mono<Void> write(String target, Publisher<RuleData> data) {
        return Mono.defer(() -> active() ? delegate.write(target, data) : Mono.empty());
    }

    @Override
    public void dispose() {
        delegate.dispose();
    }

    @Override
    public boolean isDisposed() {
        return delegate.isDisposed();
    }
}
