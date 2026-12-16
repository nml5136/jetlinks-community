package org.jetlinks.community.collector.s7;

import org.jetlinks.community.collector.spi.PointGroup;
import org.jetlinks.community.collector.spi.PointReading;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Run against the loopback-only simulators.py fixture. */
class S7ReadIT {
    @Test
    void readsTypedValuesTwiceFromOneSession() {
        var group = new PointGroup<>("g", "g", null, 1000, List.of(
            new S7Point("i", "i", "DB", 1, 0, null, "INT", null, new BigDecimal("0.1"), 1, null, null, null),
            new S7Point("f", "f", "DB", 1, 2, null, "REAL", null, null, null, null, null, null),
            new S7Point("b", "b", "DB", 1, 6, 3, "BOOL", null, null, null, null, null, null),
            new S7Point("s", "s", "DB", 1, 8, null, "STRING", 20, null, null, null, null, null),
            new S7Point("m", "m", "M", null, 2, null, "UINT", null, null, null, null, null, null)));
        var channel = new S7Channel("c", "c", "127.0.0.1", 11102, "S7_1200", 0, 1, 5000, true, 1, List.of(group));
        var provider = new S7Provider();
        provider.validate(channel);
        try (var connection = provider.open(channel)) {
            var plan = connection.readBlocks(group, group.points()).concatMapIterable(values -> values).collectList();
            for (int i = 0; i < 2; i++) {
                var result = plan.block(Duration.ofSeconds(8));
                assertTrue(result.stream().allMatch(p -> "GOOD".equals(p.quality())), result.toString());
                assertEquals(List.of(new BigDecimal("-12.3"), new BigDecimal("25.25"), 1, "hello", new BigDecimal("65535")),
                             result.stream().map(PointReading::value).toList());
            }
        }
    }
}
