package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.exception.BusinessException;
import reactor.core.publisher.Mono;

import java.util.Arrays;

final class VisualAccess {
    static final String RESOURCE = "rule-instance";

    private VisualAccess() {
    }

    static Mono<Authentication> current() {
        return Authentication.currentReactive()
                             .switchIfEmpty(Mono.error(() -> new BusinessException("需要登录", 401)));
    }

    static Mono<String> actor() {
        return current().map(auth -> auth.getUser().getId());
    }

    static boolean canSeeCandidates(Authentication auth) {
        return Arrays.stream(new String[]{"save", "submit", "review", "publish", "rollback"})
                     .anyMatch(action -> auth.hasPermission(RESOURCE, action));
    }
}
