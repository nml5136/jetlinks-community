package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.ReactiveAuthenticationManager;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.visual.VisualResourceProvider.Lookup;
import org.jetlinks.community.rule.engine.visual.VisualResourceProvider.Option;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.jetlinks.rule.engine.api.model.RuleNodeModel;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;

/** One authority for editor lookups, validation, admission, recovery and live dispatch. */
final class VisualCatalog {
    private final ObjectProvider<ReactiveAuthenticationManager> accounts;
    private final Map<String, VisualResourceProvider> providers = new HashMap<>();
    private final Map<VisualNode, VisualConnector> connectors = new EnumMap<>(VisualNode.class);

    VisualCatalog(ObjectProvider<ReactiveAuthenticationManager> accounts,
                  List<VisualResourceProvider> resources, List<VisualConnector> adapters) {
        this.accounts = accounts;
        resources.forEach(provider -> provider.kinds().forEach(kind -> {
            if (providers.putIfAbsent(kind, provider) != null) {
                throw new IllegalStateException("重复的资源提供者 " + kind);
            }
        }));
        adapters.forEach(adapter -> adapter.nodes().forEach(type -> {
            if (connectors.putIfAbsent(type, adapter) != null) {
                throw new IllegalStateException("重复的节点适配器 " + type.type);
            }
        }));
    }

    VisualConnector connector(VisualNode type, String id) {
        var adapter = connectors.get(type);
        if (adapter == null) {
            throw new VisualFlowException(id, "resource", "当前站点未安装对应的资源适配器");
        }
        return adapter;
    }

    Flux<Option> list(Authentication auth, Lookup query) {
        return Flux.defer(() -> {
            var provider = providers.get(query.kind());
            if (provider == null) {
                return Flux.error(new BusinessException("本站未提供此类资源", 422));
            }
            var items = provider.list(auth, query);
            if ("db".equals(query.kind()) && providers.containsKey("postgres") && auth.hasPermission("network-config", "save")
                && auth.hasPermission("network-config", "query")) {
                var remote = new Lookup("postgres", "", query.id(), query.search(), query.page());
                items = items.concatWith(providers.get("postgres").list(auth, remote));
            }
            return items
                .filter(o -> Lookup.validId(query.kind(), o.id()) && VisualRef.valid(o.value()))
                .filter(o -> query.id().isEmpty() || query.id().equals(o.id()))
                .take("db".equals(query.kind()) ? VisualResourceProvider.SIZE + 1 : VisualResourceProvider.SIZE);
        });
    }

    private Mono<Authentication> authority(String actor) {
        if (actor == null) {
            return VisualAccess.current();
        }
        return Mono.justOrEmpty(accounts.getIfUnique()).flatMap(manager -> manager.getByUserId(actor))
            .filter(auth -> auth.getUser() != null && actor.equals(auth.getUser().getId())
                && auth.hasPermission(VisualAccess.RESOURCE, "submit"))
            .switchIfEmpty(Mono.error(() -> new BusinessException("提交人已停用或提交权限已变更", 403)));
    }

    private static String field(VisualNode type) {
        return switch (type) {
            case ALARM, ALARM_STATE -> "alarm";
            case PROPERTY, STATE, EVENT, INFO -> "source";
            case NOTIFY -> "channel";
            default -> "resource";
        };
    }

    static boolean dynamic(RuleNodeModel node) {
        VisualNode type = VisualNode.ofExecutor(node.getExecutor());
        if (type == INFO) return Boolean.TRUE.equals(node.getConfiguration().get("selected"));
        return type.connector() || node.getConfiguration().get(field(type)) instanceof String ref && ref.startsWith("@");
    }

    Mono<Void> verify(RuleModel model, String submitter, boolean activating, boolean actionsEnabled) {
        List<RuleNodeModel> nodes = model.getNodes().stream().filter(VisualCatalog::dynamic).toList();
        if (nodes.isEmpty()) {
            return Mono.empty();
        }
        return authority(submitter).flatMapMany(auth -> Flux.fromIterable(nodes)
            .concatMap(node -> check(auth, node, activating, actionsEnabled))).then()
            .timeout(Duration.ofSeconds(15), Mono.error(new VisualFlowException(null, "resource", "检查资源超时")));
    }

    Mono<Void> verify(RuleNodeModel node, String submitter) {
        return authority(submitter).flatMap(auth -> check(auth, node, true, true));
    }

    private Mono<Void> check(Authentication auth, RuleNodeModel node, boolean activating, boolean actionsEnabled) {
        var type = VisualNode.ofExecutor(node.getExecutor());
        String field = field(type);
        String id = node.getId();
        var config = node.getConfiguration();
        String value = (String) config.get(field);
        boolean external = type.connector() || type == NOTIFY && VisualRef.template(value);
        return Mono.defer(() -> {
            if (external && activating && !actionsEnabled) {
                throw new VisualFlowException(id, field, "站端业务动作开关未开启，不能启用外部节点");
            }
            Mono<Void> check = type == HTTP_RESPONSE ? Mono.empty() : resolve(auth, type, value, id, field);
            if (type == SEND && config.containsKey("deviceIds")) {
                check = Flux.fromIterable(VisualRef.commands(id, config))
                    .concatMap(ref -> resolve(auth, type, ref, id, "deviceIds")).then();
            }
            if (type == POINT) {
                VisualResourceProvider.allow(auth, "modbus-channel", "read");
            }
            return external ? check.then(Mono.defer(() -> connector(type, id).validate(type, id, config))) : check;
        }).onErrorMap(BusinessException.class, e -> new VisualFlowException(id, field, "资源不可用或缺少所需权限"))
          .onErrorMap(e -> !(e instanceof VisualFlowException),
                      e -> new VisualFlowException(id, field, "资源检查失败，请重新选择"));
    }

    private Mono<Void> resolve(Authentication auth, VisualNode type, String ref, String node, String field) {
        String[] p = ref.split(":");
        String kind;
        String parent = "";
        String expected = ref;
        String key = p[p.length - 1];
        switch (p[0]) {
            case "@d" -> { kind = "devices"; parent = p[1]; }
            case "@p" -> { kind = "properties"; parent = p[1] + ":" + p[2]; key = p[3]; }
            case "@e" -> { kind = "events"; parent = p[1] + ":" + p[2]; key = p[4].equals("-") ? p[3] : p[3] + "." + p[4]; }
            case "@a" -> {
                var alarm = match(auth, "alarms", "", p[1], "@a:" + p[1], node, field);
                String[] binding = ref.split(":", 3);
                return binding.length == 3 && binding[2].startsWith("@p:")
                    ? alarm.then(resolve(auth, PROPERTY, binding[2], node, "source")) : alarm;
            }
            case "@s" -> {
                return match(auth, "alarm-inputs", "", p[1], "@a:" + p[1], node, field)
                    .then(match(auth, "devices", p[2], p[3], "@d:" + p[2] + ":" + p[3], node, field));
            }
            case "@t" -> { kind = "templates"; parent = p[1]; }
            case "@n" -> kind = "recipients";
            case "@m" -> { kind = "commands"; parent = p[1] + ":" + p[2] + ":" + p[3]; }
            case "@point" -> { kind = "points"; parent = p[1] + ":" + p[2]; }
            case "@db", "@plugin", "@mqtt", "@httpserver", "@httpclient", "@kafka", "@rabbit", "@gateway",
                 "@tcpserver", "@tcp", "@udpbind", "@udp", "@ws" ->
                kind = p[0].substring(1);
            default -> throw new VisualFlowException(node, field, "资源类型无效");
        }
        return match(auth, kind, parent, key, expected, node, field);
    }

    private Mono<Void> match(Authentication auth, String kind, String parent, String id, String expected,
                             String node, String field) {
        return list(auth, new Lookup(kind, parent, id, "", 0)).filter(o -> expected.equals(o.value())).next()
            .switchIfEmpty(Mono.error(() -> new VisualFlowException(node, field, "资源已变更、停用或不可用，请重新选择"))).then();
    }
}
