package org.jetlinks.community.gateway.external;

import org.hswebframework.web.authorization.Authentication;
import reactor.core.publisher.Mono;

/** Session-owned authorization refresh. A request parameter cannot supply or replace it. */
@FunctionalInterface
public interface SubscriptionAuthorization {
    Mono<Authentication> refresh();

    static Mono<Authentication> current() {
        return Mono.deferContextual(context -> context.hasKey(SubscriptionAuthorization.class)
            ? context.get(SubscriptionAuthorization.class).refresh() : Mono.empty());
    }
}
