package org.jetlinks.community.standalone.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.gateway.VideoProfileCipher;
import org.jetlinks.community.rule.engine.visual.VisualResourceProvider;
import org.jetlinks.community.rule.engine.visual.store.VisualConnection;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualResourceProvider.allow;

/** Network administrators can register an immutable endpoint without storing credentials in a graph. */
@RequiredArgsConstructor
final class VisualConnections implements VisualResourceProvider {
    private final ReactiveRepository<VisualConnection, String> repository;
    private final VideoProfileCipher vault = new VideoProfileCipher(Path.of("data", "visual", "connections.key"));
    private final Sinks.Many<String> removed = Sinks.many().multicast().directBestEffort();

    record Target(VisualConnection row, String username, String password) {
        @Override public String toString() { return "Target[redacted]"; }
    }

    @Override
    public Set<String> kinds() {
        return Set.of("httpclient", "kafka", "rabbit", "postgres", "tcp", "ws", "udpbind", "udp");
    }

    static void permission(Authentication auth) {
        allow(auth, "network-config", "query");
        allow(auth, "network-config", "save");
    }

    private static Option option(VisualConnection row) {
        String kind = "postgres".equals(row.getKind()) ? "db" : row.getKind();
        return new Option(row.getId(), row.getName(), "@" + kind + ":" + row.getId());
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        permission(auth);
        return query.fetch(repository.createQuery().select("id", "name", "kind")
            .where(VisualConnection::getKind, query.kind())).map(VisualConnections::option);
    }

    Mono<Option> create(Authentication auth, VisualConnectionController.Create request) {
        permission(auth);
        String username = Objects.toString(request.username(), "");
        String password = Objects.toString(request.password(), "");
        String host = Objects.toString(request.host(), "").trim().toLowerCase(Locale.ROOT);
        if (request.kind() == null || !kinds().contains(request.kind())
            || request.name() == null || request.name().isBlank() || request.name().length() > 64
            || request.name().contains("<") || request.name().chars().anyMatch(Character::isISOControl)
            || request.port() < 1 || request.port() > 65535 || host.length() > 253
            || !host.matches("[a-z0-9][a-z0-9.-]*") || host.contains("..") || host.startsWith("169.254.")
            || username.length() > 128 || password.length() > 256 || username.isBlank() != password.isEmpty()
            || username.chars().anyMatch(Character::isISOControl) || password.chars().anyMatch(Character::isISOControl)) {
            return Mono.error(new BusinessException("请检查名称、主机、端口和认证信息", 400));
        }
        if (!password.isEmpty() && !request.tls() && !Set.of("127.0.0.1", "localhost").contains(host)) {
            return Mono.error(new BusinessException("向远程服务传递凭据时请启用 TLS", 400));
        }
        if (Set.of("tcp", "udpbind", "udp").contains(request.kind()) && !username.isEmpty()) {
            return Mono.error(new BusinessException("该连接不支持用户名密码", 400));
        }
        if (request.kind().startsWith("udp") && (request.tls() || host.equals("0.0.0.0") || host.endsWith(".255")
            || "udpbind".equals(request.kind()) && (request.port() < 1024 || !host.matches("[0-9.]+")))) {
            return Mono.error(new BusinessException("UDP 请填写单播地址，监听须指定本站 IP 和 1024 以上端口", 400));
        }
        var row = new VisualConnection();
        row.setId(UUID.randomUUID().toString().replace("-", ""));
        row.setName(request.name().trim());
        row.setKind(request.kind());
        row.setHost(host);
        row.setPort(request.port());
        row.setTls(request.tls());
        row.setCreatorId(auth.getUser().getId());
        row.setCreateTime(System.currentTimeMillis());
        if ("postgres".equals(request.kind())) {
            if (username.isBlank() || !identifier(request.database()) || !identifier(request.table())) {
                return Mono.error(new BusinessException("请填写数据库、目标表和专用账号", 400));
            }
            row.setDatabaseName(request.database());
            row.setTargetTable(request.table());
        }
        Mono<Void> seal = Mono.empty();
        if (!password.isEmpty()) {
            byte[] bytes = (username + "\n" + password).getBytes(StandardCharsets.UTF_8);
            seal = vault.seal(row.getId(), binding(row), bytes).doOnNext(row::setSealed)
                .doFinally(ignored -> Arrays.fill(bytes, (byte) 0)).then();
        }
        return seal.then(Mono.defer(() -> repository.insert(row))).map(ignored -> option(row));
    }

    private static boolean identifier(String name) {
        return name != null && name.matches("[a-zA-Z_][a-zA-Z0-9_]{0,62}");
    }

    private static String binding(VisualConnection row) {
        return row.getKind() + ":" + row.getHost() + ":" + row.getPort() + ":" + row.getTls()
            + ":" + row.getDatabaseName() + ":" + row.getTargetTable();
    }

    Mono<Target> target(String kind, String id) {
        return repository.findById(id).filter(row -> kind.equals(row.getKind()))
            .switchIfEmpty(Mono.error(() -> new BusinessException("连接已移除或类型不匹配", 422)))
            .flatMap(row -> {
                if (row.getSealed() == null) return Mono.just(new Target(row, "", ""));
                return vault.open(id, binding(row), row.getSealed()).map(bytes -> {
                    try {
                        String[] login = new String(bytes, StandardCharsets.UTF_8).split("\n", 2);
                        return new Target(row, login[0], login[1]);
                    } finally {
                        Arrays.fill(bytes, (byte) 0);
                    }
                }).onErrorMap(error -> new BusinessException("无法读取连接凭据，请检查规则连接密钥", 422));
            });
    }

    Mono<Void> delete(Authentication auth, String id) {
        permission(auth);
        allow(auth, "network-config", "delete");
        return repository.deleteById(id).doOnNext(count -> {
            if (count > 0) {
                synchronized (removed) {
                    removed.tryEmitNext(id);
                }
            }
        }).then();
    }

    Mono<Void> removal(String id) {
        return removed.asFlux().filter(id::equals).next()
            .flatMap(ignored -> Mono.error(new IllegalStateException("已撤销连接")));
    }
}
