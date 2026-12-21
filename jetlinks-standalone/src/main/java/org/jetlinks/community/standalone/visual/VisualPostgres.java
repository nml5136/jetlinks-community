package org.jetlinks.community.standalone.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Result;
import org.jetlinks.community.rule.engine.visual.VisualSql;
import org.jetlinks.community.rule.engine.visual.VisualTransforms;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.temporal.TemporalAccessor;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** One dedicated PostgreSQL resource. A result is observable only after commit. */
final class VisualPostgres {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final DatabaseClient client;
    private final TransactionalOperator tx;
    private final String table;

    VisualPostgres(ConnectionFactory factory, String table) {
        if (!VisualSql.identifier(table)) throw new IllegalArgumentException("无效的目标表");
        this.table = table;
        this.client = DatabaseClient.create(factory);
        this.tx = TransactionalOperator.create(new R2dbcTransactionManager(factory));
    }

    record Column(String name, boolean primary, String type) {}
    record Schema(String table, List<Column> columns) {}

    Mono<Schema> describe() {
        return client.sql("""
            SELECT a.attname AS name, a.attnum = ANY(coalesce(k.conkey, '{}'::smallint[])) AS pk,
                   pg_catalog.format_type(a.atttypid, a.atttypmod) AS type
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_catalog.pg_constraint k ON k.conrelid = c.oid AND k.contype = 'p'
            WHERE n.nspname = 'public' AND c.relname = :table AND c.relkind IN ('r', 'p')
              AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' AND a.attidentity <> 'a'
              AND pg_catalog.has_table_privilege(c.oid, 'SELECT, INSERT, UPDATE, DELETE')
            ORDER BY a.attnum
            LIMIT 129
            """).bind("table", table)
            .map(row -> new Column(row.get("name", String.class), Boolean.TRUE.equals(row.get("pk", Boolean.class)),
                                   row.get("type", String.class)))
            .all().collectList()
            .filter(columns -> !columns.isEmpty() && columns.size() <= 128)
            .switchIfEmpty(Mono.error(() -> new IllegalArgumentException("目标表不存在、没有权限或列数超过 128")))
            .map(columns -> new Schema(table, columns));
    }

    private <T> Mono<T> transaction(Mono<T> work) {
        return client.sql("SET LOCAL search_path = pg_catalog").then()
            .then(client.sql("SET LOCAL statement_timeout = '4s'").then())
            .then(client.sql("SET LOCAL lock_timeout = '2s'").then())
            .then(work).as(tx::transactional).timeout(Duration.ofSeconds(10));
    }

    Flux<Map<String, Object>> execute(VisualSql plan, Map<String, Object> message) {
        return Flux.defer(() -> {
            var command = client.sql(plan.sql(table));
            for (var param : plan.bind(message).entrySet()) command = command.bind(param.getKey(), param.getValue());
            if (plan.returnsRows()) {
                var rows = command.map((row, metadata) -> {
                    var result = new LinkedHashMap<String, Object>();
                    for (var column : metadata.getColumnMetadatas()) {
                        Object value = row.get(column.getName());
                        if (value instanceof TemporalAccessor || value instanceof UUID) value = value.toString();
                        if (value != null && !(value instanceof Number || value instanceof Boolean ||
                            value instanceof String s && s.length() <= 4096)) {
                            throw new IllegalArgumentException("请查询数值、布尔、日期或短文本字段");
                        }
                        result.put(column.getName(), value);
                    }
                    return result;
                }).all().take(101).collectList().flatMap(items -> Mono.fromCallable(() -> {
                    if (items.size() > 100) throw new IllegalArgumentException("返回超过 100 行，事务已回滚");
                    if (JSON.writeValueAsBytes(items).length > 65536) throw new IllegalArgumentException("查询结果超过 64 KiB");
                    return items;
                }));
                return transaction(rows).flatMapIterable(list -> list)
                    .map(row -> {
                        var result = VisualTransforms.result(message, row);
                        // Preserve columns that share a name with a protected message field under payload.
                        if (!row.containsKey("payload")) result.put("payload", row);
                        return result;
                    });
            }
            return transaction(command.fetch().rowsUpdated().map(count -> {
                if (count > 500) throw new IllegalArgumentException("单次修改超过 500 行，事务已回滚");
                return count;
            })).map(count -> VisualTransforms.result(message, Map.of("value", count, "affectedRows", count))).flux();
        });
    }

    Mono<Long> upsert(List<Map<String, Object>> messages, Collection<?> ignored) {
        if (messages.isEmpty() || messages.size() > 500) return Mono.error(new IllegalArgumentException("批量行数无效"));
        return transaction(describe().flatMap(schema -> {
            var names = schema.columns.stream().map(Column::name).filter(VisualSql::identifier).toList();
            var keys = schema.columns.stream().filter(Column::primary).map(Column::name).toList();
            if (keys.isEmpty() || !names.containsAll(keys) || !names.containsAll(ignored)) {
                return Mono.error(new IllegalArgumentException("目标表必须有主键且忽略更新的列必须存在"));
            }
            return Flux.fromIterable(messages).map(VisualTransforms::values)
                .bufferUntilChanged(values -> names.stream().filter(values::containsKey).toList())
                .<Long>concatMap(rows -> write(rows, names, keys, ignored), 1)
                .reduce(0L, Long::sum);
        }));
    }

    private static String quote(String name) {
        if (!VisualSql.identifier(name)) throw new IllegalArgumentException("字段名无效");
        return "\"" + name + "\"";
    }

    private Mono<Long> write(List<Map<String, Object>> rows, List<String> names, List<String> keys, Collection<?> ignored) {
        var columns = names.stream().filter(rows.get(0)::containsKey).toList();
        if (!columns.containsAll(keys)) return Mono.error(new IllegalArgumentException("消息缺少主键"));
        String updates = columns.stream().filter(c -> !keys.contains(c) && !ignored.contains(c))
            .map(c -> quote(c) + " = EXCLUDED." + quote(c)).collect(Collectors.joining(", "));
        String sql = "INSERT INTO public." + quote(table) + " (" +
            columns.stream().map(VisualPostgres::quote).collect(Collectors.joining(", ")) + ") VALUES (" +
            IntStream.rangeClosed(1, columns.size()).mapToObj(n -> "$" + n).collect(Collectors.joining(", ")) +
            ") ON CONFLICT (" + keys.stream().map(VisualPostgres::quote).collect(Collectors.joining(", ")) +
            ") DO " + (updates.isEmpty() ? "NOTHING" : "UPDATE SET " + updates);
        return client.inConnectionMany(connection -> {
            var statement = connection.createStatement(sql);
            for (int i = 0; i < rows.size(); ++i) {
                if (i > 0) statement.add();
                for (int p = 0; p < columns.size(); ++p) {
                    Object value = rows.get(i).get(columns.get(p));
                    if (value == null) statement.bindNull(p, String.class);
                    else if (value instanceof Number || value instanceof Boolean || value instanceof String s && s.length() <= 4096) {
                        statement.bind(p, value);
                    } else throw new IllegalArgumentException("批量写入仅支持标量列");
                }
            }
            return Flux.from(statement.execute()).concatMap(Result::getRowsUpdated, 1);
        }).reduce(0L, Long::sum);
    }
}
