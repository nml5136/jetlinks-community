package org.jetlinks.community.media.analytics;

import lombok.RequiredArgsConstructor;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.http.HttpMethod;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/** Never mix two service identities in the same request or switch during a task publication. */
@Component
@RequiredArgsConstructor
final class StationChangeGuard implements WebFilter {
    private final AnalyticsProperties properties;
    private boolean changing;
    private int requests;

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getPath().pathWithinApplication().value();
        if (!path.startsWith("/media/analytics/")) return chain.filter(exchange);
        boolean exclusive = HttpMethod.POST.equals(exchange.getRequest().getMethod()) &&
            (path.endsWith("/service/save") || path.endsWith("/service/remove") || path.endsWith("/restart"));
        return properties.initialize.then(Mono.defer(() -> {
            synchronized (this) {
                if (changing || exclusive && requests > 0) {
                    return Mono.error(new BusinessException("服务配置或分析操作正在执行，请稍后重试", 409));
                }
                changing = exclusive;
                requests++;
            }
            return Mono.defer(() -> chain.filter(exchange)).doFinally(signal -> {
                synchronized (this) {
                    requests--;
                    if (exclusive) changing = false;
                }
            });
        }));
    }
}
