package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class VisualSqlTest {
    @Test
    void compilesProjectionPredicatesAndAggregatesAndBindsNestedValues() {
        var query = VisualSql.compile("db", """
            select sensor, avg(temp) as average, count(*) as samples from this
            where sensor = :deviceId and temp between #{payload.min} and ${msg.value}
            group by sensor having count(*) > 1 order by average desc limit 12;
            """);
        var input = Map.<String,Object>of("deviceId", "a' OR true --", "payload", Map.of("min", 3), "value", 18);
        assertTrue(query.query());
        assertTrue(query.sql("measurements").contains("public.\"measurements\""));
        assertFalse(query.sql("measurements").contains("a' OR true"));
        assertEquals(Map.of("v0", "a' OR true --","v1",3,"v2",18), query.bind(input));
        assertThrows(VisualFlowException.class, () -> query.bind(Map.of()));
    }

    @Test
    void enforcesConnectionTableAndRejectsUnboundedOrHiddenSideEffects() {
        var update = VisualSql.compile("node", "UPDATE sensors SET temp=:value WHERE sensor=:deviceId");
        assertFalse(update.query());
        assertThrows(VisualFlowException.class, () -> update.sql("other"));
        assertTrue(update.sql("sensors").contains("\"sensors\""));
        for (var sql : new String[]{"delete from this", "update this set temp = 0", "drop table this",
            "select * from this; delete from other", "select * from this where x in (select secret from other)",
            "select clazz() from this", "select * from this join other on true", "select * from private.foo",
            "with x as (delete from this returning *) select * from x", "select * into other from this",
            "select * from this for update", "insert into this (x) select x from other",
            "update this set temp=1 where 1=1", "select pg_sleep(1) from this", "select * from this where k=:_httpRequest"}) {
            assertThrows(VisualFlowException.class, () -> VisualSql.compile("n", sql), sql);
        }
    }

    @Test
    void parsesProBatchOptionsAndRejectsSqlOnImplicitStationDatabase() throws Exception {
        var mapper = new ObjectMapper();
        var config = VisualNodeSpec.compile("db", VisualNode.DATABASE, mapper.readTree("""
            {"datasourceId":"sensor","table":"measures","buffer":4,"bufferTimeout":"150ms","ignoreUpdateColumns":["first_seen"]}
            """));
        assertEquals("batch", config.get("operation"));
        assertEquals("@db:sensor", config.get("resource"));
        assertEquals(150L, config.get("timeoutMs"));
        assertThrows(VisualFlowException.class, () -> VisualNodeSpec.compile("db", VisualNode.DATABASE, mapper.readTree("""
            {"resource":"@db:rule_flow_data","operation":"sql","sql":"SELECT * FROM this"}
            """)));
    }
}
