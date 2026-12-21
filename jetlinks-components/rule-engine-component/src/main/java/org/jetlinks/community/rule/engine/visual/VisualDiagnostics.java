package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.community.gateway.external.Message;
import org.jetlinks.community.gateway.external.SubscribeRequest;
import reactor.core.publisher.Flux;

/** A single dispatcher owns /rule-engine/**. Managed ids may only reach this projection. */
public interface VisualDiagnostics {
    Flux<Message> subscribe(SubscribeRequest request);
}
