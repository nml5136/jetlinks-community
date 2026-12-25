package org.jetlinks.community.collector.opcua;

import org.jetlinks.community.collector.spi.PointGroup;
import org.jetlinks.community.collector.spi.PointReading;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** The optional encrypted run uses the same fixture with a station profile. */
class OpcUaReadIT {
    @Test
    void readsTwiceAndIsolatesBadNode() {
        String profile = System.getProperty("opcua.test.profile");
        var group = new PointGroup<>("g", "g", null, 1000, List.of(
            new OpcUaPoint("n", "n", "ns=2;s=temp", "NUMBER", BigDecimal.TEN, 1, null, null, null),
            new OpcUaPoint("missing", "missing", "ns=2;s=missing", "NUMBER", null, null, null, null, null),
            new OpcUaPoint("b", "b", "ns=2;s=run", "BOOLEAN", null, null, null, null, null),
            new OpcUaPoint("t", "t", "ns=2;i=42", "STRING", null, null, null, null, null)));
        String endpoint = "opc.tcp://127.0.0.1:" + (profile == null ? 14840 : 14841) + "/collector/";
        var channel = new OpcUaChannel("c", "c", endpoint,
            profile == null ? "None" : "Basic256Sha256", profile, 7000, true, 1, List.of(group));
        var provider = new OpcUaProvider();
        provider.validate(channel);
        try (var connection = provider.open(channel)) {
            var plan = connection.readBlocks(group, group.points()).single();
            for (int i = 0; i < 2; i++) {
                var results = plan.block(Duration.ofSeconds(10));
                assertEquals(List.of("GOOD", "IO_ERROR", "GOOD", "GOOD"),
                             results.stream().map(PointReading::quality).toList(), results.toString());
                assertEquals(new BigDecimal("252.5"), results.get(0).value());
                assertNull(results.get(1).value());
                assertEquals(1, results.get(2).value());
                assertEquals("line A", results.get(3).value());
            }
        }
    }
}
