package org.jetlinks.community.standalone.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.logging.AccessLogger;
import org.jetlinks.community.rule.engine.visual.VisualResourceProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/rule-editor/connections")
@Authorize
@Resource(id = "rule-instance", name = "规则编排")
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualConnectionController {
    private final VisualConnections connections;
    private final VisualRemoteTable tables;

    public record Create(String name, String kind, String host, int port, boolean tls,
                         String username, String password, String database, String table) {
        @Override public String toString() { return "Create[redacted]"; }
    }

    @PostMapping
    @SaveAction
    @AccessLogger(ignoreParameter = "*")
    public Mono<VisualResourceProvider.Option> create(@RequestBody Create request) {
        return Authentication.currentReactive()
            .switchIfEmpty(Mono.error(new BusinessException("需要登录", 401)))
            .flatMap(auth -> connections.create(auth, request));
    }

    @GetMapping("/{id}/columns")
    @SaveAction
    public Mono<VisualPostgres.Schema> columns(@PathVariable String id) {
        return Authentication.currentReactive()
            .switchIfEmpty(Mono.error(new BusinessException("需要登录", 401)))
            .flatMap(auth -> {
                VisualConnections.permission(auth);
                return tables.describe(id)
                    .onErrorMap(error -> new BusinessException("读取目标表结构失败，请检查连接、权限与表名", 422));
            });
    }

    @DeleteMapping("/{id}")
    @SaveAction
    public Mono<Void> delete(@PathVariable String id) {
        return Authentication.currentReactive()
            .switchIfEmpty(Mono.error(new BusinessException("需要登录", 401)))
            .flatMap(auth -> connections.delete(auth, id));
    }
}
