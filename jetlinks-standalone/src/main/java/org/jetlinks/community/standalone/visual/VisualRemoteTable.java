package org.jetlinks.community.standalone.visual;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import lombok.RequiredArgsConstructor;
import org.jetlinks.community.rule.engine.visual.VisualExternalTable;
import org.jetlinks.community.rule.engine.visual.VisualFlowException;
import org.jetlinks.community.rule.engine.visual.VisualSql;
import org.jetlinks.community.rule.engine.visual.VisualTransforms;
import org.springframework.r2dbc.core.DatabaseClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.r2dbc.spi.ConnectionFactoryOptions.*;

/** Both fixed and custom operations remain scoped to the administrator's connection and table. */
@RequiredArgsConstructor
final class VisualRemoteTable implements VisualExternalTable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final VisualConnections connections;

    private ConnectionFactory factory(VisualConnections.Target target) {
        var row = target.row();
        var options = ConnectionFactoryOptions.builder()
            .option(DRIVER, "postgresql").option(HOST, row.getHost()).option(PORT, row.getPort())
            .option(USER, target.username()).option(PASSWORD, target.password()).option(DATABASE, row.getDatabaseName())
            .option(SSL, row.getTls()).option(CONNECT_TIMEOUT, Duration.ofSeconds(4)).build();
        return ConnectionFactories.get(options);
    }

    private Mono<VisualPostgres> target(String id, String node, Map<String, Object> config) {
        return connections.target("postgres", id).map(target -> {
            String table = target.row().getTargetTable();
            if (!table.equals(config.getOrDefault("table", table))) {
                throw new VisualFlowException(node, "table", "目标表与连接不匹配，请重新选择");
            }
            if ("sql".equals(config.get("operation"))) {
                VisualSql.compile(node, (String) config.get("sql")).sql(table);
            }
            return new VisualPostgres(factory(target), table);
        });
    }

    @Override
    public Mono<Void> validate(String id, String node, Map<String, Object> config) {
        // Local binding only. Draft checks and replay must never connect to a remote database.
        return target(id, node, config).then();
    }

    Mono<VisualPostgres.Schema> describe(String id) {
        return target(id, "", Map.of()).flatMap(VisualPostgres::describe).timeout(Duration.ofSeconds(6));
    }

    @Override
    public Flux<Map<String, Object>> executeSql(String id, String node, Map<String, Object> config, Map<String, Object> message) {
        return target(id, node, config).flatMapMany(db -> db.execute(VisualSql.compile(node, (String) config.get("sql")), message));
    }

    @Override
    public Mono<Long> upsert(String id, String node, Map<String, Object> config, List<Map<String, Object>> rows) {
        return target(id, node, config).flatMap(db -> db.upsert(rows, (List<?>) config.get("ignoreUpdateColumns")));
    }

    public Mono<Map<String, Object>> execute(String id, String operation, String key, Map<String, Object> message) {
        return connections.target("postgres", id).flatMap(target -> {
            var row = target.row();
            if (!row.getTargetTable().matches("[a-zA-Z_][a-zA-Z0-9_]{0,62}")) {
                return Mono.error(new IllegalArgumentException("表名无效"));
            }
            var db = DatabaseClient.create(factory(target));
            String table = "public.\"" + row.getTargetTable() + "\"";
            if (operation.equals("query")) {
                return db.sql("select content from " + table + " where data_key = :key")
                    .bind("key", key).map(r -> r.get(0, String.class)).one()
                    .flatMap(text -> Mono.fromCallable(() -> {
                        if (text.length() > 4096) throw new IllegalArgumentException("记录过长");
                        var values = JSON.readValue(text, new TypeReference<Map<String, Object>>() {});
                        Map<String, Object> data = new LinkedHashMap<>(message);
                        data.putAll(VisualTransforms.publicData(values));
                        return data;
                    }));
            }
            String content = JSON.valueToTree(VisualTransforms.publicData(message)).toString();
            if (content.length() > 4096) return Mono.error(new IllegalArgumentException("记录过长"));
            String sql = "insert into " + table + "(data_key, content, updated_at) values(:key, :content, :time)";
            if ("upsert".equals(operation)) {
                sql += " on conflict (data_key) do update set content = excluded.content, updated_at = excluded.updated_at";
            }
            return db.sql(sql).bind("key", key).bind("content", content).bind("time", System.currentTimeMillis())
                .fetch().rowsUpdated().filter(count -> count == 1).map(ignored -> message);
        });
    }
}
