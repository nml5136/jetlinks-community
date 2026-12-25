package org.jetlinks.community.collector.s7;

import org.jetlinks.community.collector.spi.CollectorProvider;
import org.jetlinks.community.collector.spi.PointGroup;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.ServiceLoader;

import static org.junit.jupiter.api.Assertions.*;

class S7ProviderTest {
    private final S7Provider provider = new S7Provider();

    private S7Point point(String area, Integer db, int offset, Integer bit, String type, Integer length) {
        return new S7Point("p", "point", area, db, offset, bit, type, length, null, null, null, null, null);
    }

    private S7Channel channel(String host, int slot, S7Point... points) {
        return new S7Channel("rack", "PLC", host, 102, "S7_1200", 0, slot, 2000, false, 0,
                             List.of(new PointGroup<>("g", "g", null, 0, List.of(points))));
    }

    @Test
    void discoversAndValidatesClassicAreasWithoutConnecting() {
        assertTrue(ServiceLoader.load(CollectorProvider.class).stream().anyMatch(p -> p.type() == S7Provider.class));
        var addresses = List.of(point("DB", 1, 0, 0, "BOOL", null), point("DB", 1, 0, 7, "BOOL", null),
                                point("M", null, 2, null, "INT", null), point("I", null, 0, 4, "BOOL", null),
                                point("Q", null, 3, null, "USINT", null), point("DB", 5, 2, null, "STRING", 16));
        var config = channel("plc.local", 1, addresses.toArray(S7Point[]::new));
        provider.validate(config);
        assertEquals("S7", config.withVersion(1).provider());
        assertEquals(1, addresses.get(1).decode(true, 0).value());
        assertEquals(new BigDecimal("-32768"), addresses.get(2).decode((short) -32768, 1).value());
        assertThrows(IllegalArgumentException.class, () -> addresses.get(2).decode(Double.NaN, 1));
    }

    @Test
    void blocksInvalidOffsetsAddressesAndInjectedConnectionParameters() {
        for (var point : List.of(point("DB", 0, 0, 1, "BOOL", null), point("I", 1, 0, 1, "BOOL", null),
                point("M", null, 0, 8, "BOOL", null), point("DB", 1, 0, null, "BOOL", null),
                point("DB", 1, 2097150, null, "REAL", null), point("M", null, 1, null, "STRING", 4),
                point("DB", 1, 0, null, "STRING", 255), point("Q", null, 1, 0, "INT", null))) {
            assertThrows(IllegalArgumentException.class, point::validate);
        }
        var p = point("DB", 1, 0, null, "DINT", null);
        assertThrows(IllegalArgumentException.class, () -> provider.validate(channel("host?remote-slot=2", 1, p)));
        assertThrows(IllegalArgumentException.class, () -> provider.validate(channel("host", 32, p)));
        assertThrows(IllegalArgumentException.class, () -> provider.validate(channel("host", 1, p, p)));
    }
}
