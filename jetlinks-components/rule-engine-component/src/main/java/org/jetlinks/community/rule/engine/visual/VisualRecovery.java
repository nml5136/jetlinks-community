package org.jetlinks.community.rule.engine.visual;

import reactor.core.publisher.Mono;

/** A hook in the existing scheduler startup sequence, after ordinary snapshots have been restored. */
public interface VisualRecovery {
    Mono<Void> recover();
}
