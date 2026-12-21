package org.jetlinks.community.standalone.visual;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.jetlinks.community.rule.engine.visual.VisualSql;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.r2dbc.core.DatabaseClient;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** A disposable loopback database named visual. Only the per-test table is created and dropped. */
@EnabledIfEnvironmentVariable(named = "JETLINKS_VISUAL_TEST_PG_PORT", matches = "[0-9]{4,5}")
class VisualPostgresTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private final String name = "visual_test_" + UUID.randomUUID().toString().replace("-", "");
    private final ConnectionFactory factory = ConnectionFactories.get("r2dbc:postgresql://visual@127.0.0.1:"
        + System.getenv("JETLINKS_VISUAL_TEST_PG_PORT") + "/visual");
    private final DatabaseClient db = DatabaseClient.create(factory);
    private final VisualPostgres target = new VisualPostgres(factory, name);

    @BeforeEach
    void createTable() {
        db.sql("CREATE TABLE public." + name +
            " (sensor text PRIMARY KEY, temp integer NOT NULL CHECK (temp >= 0), first_seen bigint)")
            .then().block(WAIT);
    }

    @AfterEach
    void dropTable() {
        db.sql("DROP TABLE IF EXISTS public." + name).then().block(WAIT);
    }

    private List<Map<String,Object>> execute(String sql, Map<String,Object> data) {
        return target.execute(VisualSql.compile("db", sql), data).collectList().block(WAIT);
    }

    @Test
    void onConflictReturningConditionalColumnsAndRollbackLimit() {
        String insert = "INSERT INTO this(sensor,temp) VALUES (:deviceId,CAST(:value AS INTEGER)) " +
            "ON CONFLICT (sensor) DO UPDATE SET temp = EXCLUDED.temp RETURNING temp AS value, sensor";
        var first = Map.<String, Object>of("deviceId", "a", "value", "12");
        assertEquals(12, execute(insert, first).get(0).get("value"));
        assertEquals(21, execute(insert, Map.of("deviceId", "a", "value", "21")).get(0).get("value"));
        var row = execute("SELECT CASE WHEN temp > 20 THEN 'hot' ELSE 'cold' END AS state, sensor FROM this", first).get(0);
        assertEquals(Map.of("state", "hot", "sensor", "a"), row.get("payload"));
        assertEquals(22, execute("UPDATE this SET temp=temp+1 WHERE sensor=:deviceId RETURNING temp AS value", first)
            .get(0).get("value"));
        assertEquals(22, execute("DELETE FROM this WHERE sensor=:deviceId RETURNING temp AS value", first)
            .get(0).get("value"));
        db.sql("insert into public." + name + " select 'm' || n, n, 0 from generate_series(1,101) n").then().block(WAIT);
        assertThrows(IllegalArgumentException.class, () -> execute("delete from this where temp>0 returning temp", first));
        assertEquals(101L, execute("select count(*) as value from this", first).get(0).get("value"));
    }

    @Test
    void namedBindingsQueryFanOutUpdatesDeletesAndEmptySelection() {
        var input = Map.<String,Object>of("deviceId", "dev' OR 1=1 --", "value", 12, "timestamp", 2L, "_request", "kept");
        String insert = "INSERT INTO this(sensor, temp, first_seen) VALUES (:deviceId, #{value}, ${timestamp})";
        assertEquals(1L, execute(insert, input).get(0).get("value"));
        execute(insert, Map.of("deviceId","second","value",21,"timestamp",3L));
        var rows = execute("SELECT temp AS value FROM this ORDER BY temp DESC", input);
        assertEquals(List.of(21,12), rows.stream().map(row -> row.get("value")).toList());
        assertEquals("kept", rows.get(0).get("_request"));
        assertEquals(1L, execute("update this set temp = temp + 1 where sensor = :deviceId", input).get(0).get("value"));
        assertEquals(13, execute("select temp as value from this where sensor = :deviceId", input).get(0).get("value"));
        assertEquals(1L, execute("delete from this where sensor = :deviceId", input).get(0).get("value"));
        assertTrue(execute("select * from this where sensor = :deviceId", input).isEmpty());
        assertEquals(1L, execute("select count(*) as value from this", input).get(0).get("value"));
    }

    private static Map<String,Object> data(String sensor, int temp, long firstSeen) {
        return Map.of("fields", Map.of("sensor", sensor, "temp", temp, "first_seen", firstSeen));
    }

    @Test
    void batchDetectsPrimaryKeyPreservesIgnoredColumnsAndRollsBackEntireFailedBatch() {
        var schema = target.describe().block(WAIT);
        assertNotNull(schema);
        assertEquals("sensor", schema.columns().stream().filter(VisualPostgres.Column::primary).findFirst().orElseThrow().name());
        assertEquals(3L, target.upsert(List.of(data("A", 20, 1), data("B", 21, 2), data("A", 22, 3)),
            List.of("first_seen")).block(WAIT));
        var before = db.sql("SELECT * FROM " + name + " WHERE sensor='A'").fetch().one().block(WAIT);
        assertEquals(Map.of("sensor","A","temp",22,"first_seen",1L), before);
        assertThrows(RuntimeException.class, () ->
            target.upsert(List.of(data("A", 80, 4), data("C", -1, 5)), List.of()).block(WAIT));
        assertEquals(before, db.sql("SELECT * FROM " + name + " WHERE sensor='A'").fetch().one().block(WAIT));
    }

    @Test
    void oversizedUpdateRollsBackAndReadResultIsBounded() {
        db.sql("INSERT INTO " + name + " SELECT i::text, 7 FROM generate_series(1, 501) AS i").then().block(WAIT);
        assertThrows(RuntimeException.class, () -> execute("UPDATE this SET temp=8 WHERE temp=7", Map.of()));
        assertEquals(501L, execute("select count(*) as value from this where temp=7", Map.of()).get(0).get("value"));
        assertEquals(100, execute("SELECT * FROM this", Map.of()).size());
    }
}
