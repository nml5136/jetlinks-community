package org.jetlinks.community.collector.opcua;

import org.eclipse.milo.opcua.stack.core.types.builtin.DataValue;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.ULong;
import org.jetlinks.community.collector.spi.CollectorProvider;
import org.jetlinks.community.collector.spi.PointGroup;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static org.junit.jupiter.api.Assertions.*;

class OpcUaProviderTest {
    private static final String URL = "opc.tcp://localhost:4840/test/";
    private final OpcUaProvider provider = new OpcUaProvider();

    private OpcUaPoint point(String node, String type) {
        return new OpcUaPoint("p", "point", node, type, null, null, null, null, null);
    }

    private OpcUaChannel channel(String url, String policy, String profile, OpcUaPoint... points) {
        return new OpcUaChannel("ua", "ua", url, policy, profile, 2000, false, 0,
                                List.of(new PointGroup<>("g", "g", null, 0, List.of(points))));
    }

    @Test
    void bindsCredentialsToOneEncryptedEndpoint() {
        assertTrue(ServiceLoader.load(CollectorProvider.class).stream().anyMatch(p -> p.type() == OpcUaProvider.class));
        for (String invalid : List.of("http://localhost:4840", "opc.tcp://u:p@localhost:4840",
                                      "opc.tcp://host:4840/?password=x", "opc.tcp://host")) {
            assertThrows(IllegalArgumentException.class, () -> provider.validate(channel(invalid, "None", null)));
        }
        assertThrows(IllegalArgumentException.class, () -> provider.validate(channel(URL, "None", "SITE")));
        assertThrows(IllegalArgumentException.class, () -> provider.validate(channel(URL, "Basic256Sha256", "../site")));
        var secure = channel(URL, "Basic256Sha256", "SITE");
        provider.validate(secure);
        assertThrows(IllegalArgumentException.class, () -> new OpcUaIdentity(secure, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new OpcUaIdentity(secure,
            Map.of("JETLINKS_OPCUA_SITE_ENDPOINT", "opc.tcp://wrong:4840")));
    }

    @Test
    void validatesNodeIdsAndRejectsEquivalentDuplicates() {
        provider.validate(channel(URL, "None", null, point("ns=2;s=Line.Temp", "NUMBER"), point("ns=2;i=42", "BOOLEAN")));
        for (String node : List.of("ns=2", "ns=0;i=0", "ns=1;i=-1", "ns=2;s=", "ns=2;g=bad")) {
            assertThrows(IllegalArgumentException.class, () -> point(node, "NUMBER").node());
        }
        assertThrows(IllegalArgumentException.class, () -> provider.validate(channel(URL, "None", null,
            point("i=42", "NUMBER"), point("ns=0;i=42", "NUMBER"))));
    }

    @Test
    void preservesUnsignedRangeAndDoesNotPublishInvalidOrUncertainSamples() {
        var number = point("i=42", "NUMBER");
        var max = number.decode(new DataValue(new Variant(ULong.MAX)), 5);
        assertEquals(new BigDecimal("18446744073709551615"), max.value());
        assertEquals(5L, max.timestamp());
        for (var sample : List.of(new DataValue(StatusCode.BAD), new DataValue(StatusCode.UNCERTAIN),
                                  new DataValue(new Variant("17")), new DataValue(new Variant(new int[]{1, 2})),
                                  new DataValue(new Variant(Double.POSITIVE_INFINITY)))) {
            var result = number.decode(sample, 5);
            assertNotEquals("GOOD", result.quality());
            assertNull(result.value());
        }
    }
}
