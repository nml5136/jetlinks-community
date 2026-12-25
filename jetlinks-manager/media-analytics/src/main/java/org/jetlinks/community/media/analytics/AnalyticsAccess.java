package org.jetlinks.community.media.analytics;

import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.exception.BusinessException;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.regex.Pattern;

/** Keep all actions scoped to the same station as the existing video binding resource. */
final class AnalyticsAccess {
    static final String RESOURCE = "video-analytics";
    static final String BINDING = "video-binding";
    static final List<String> ACTIONS = List.of("query", "save", "publish", "manage", "review", "evidence", "configure", "operate");
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,62}");
    private static final Pattern EVENT = Pattern.compile("[a-f0-9]{64}");

    private AnalyticsAccess() {}

    static boolean allows(Authentication auth, String action) {
        return auth.hasPermission(RESOURCE, "query") && auth.hasPermission(BINDING, "query")
            && auth.hasPermission(RESOURCE, action);
    }

    static Mono<Authentication> require(String action) {
        return Authentication.currentReactive()
            .switchIfEmpty(Mono.error(() -> new BusinessException("请先登录", 401)))
            .filter(auth -> allows(auth, action))
            .switchIfEmpty(Mono.error(() -> new BusinessException("缺少视频接入或视频分析操作权限", 403)));
    }

    static Mono<Authentication> operate(String space, boolean stream) {
        return require("live".equals(space) ? "publish" : "save")
            .filter(auth -> !stream || auth.hasPermission(BINDING, "play"))
            .switchIfEmpty(Mono.error(() -> new BusinessException("实时分析需要视频预览权限", 403)));
    }

    static String name(String value) {
        if (value == null || !NAME.matcher(value).matches()) throw invalid("标识格式无效");
        return value;
    }

    static String event(String value) {
        if (value == null || !EVENT.matcher(value).matches()) throw invalid("事件编号无效");
        return value;
    }

    static BusinessException invalid(String message) {
        return new BusinessException(message, 400);
    }
}
