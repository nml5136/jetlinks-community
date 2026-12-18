package org.jetlinks.community.collector.modbus.protocol;

import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ModbusPointCodecTest {
    private static ModbusPoint register(String type, int count, boolean unsigned, Integer offset,
                                        String endian, String inner) {
        return new ModbusPoint("p", "test", "HoldingRegisters", 4, count, type, endian, inner, unsigned,
                               offset, BigDecimal.ONE, null, null, null, null, null, null);
    }

    private static Object decode(ModbusPoint point, String wire) {
        PointReading reading = ModbusPointCodec.of(point).decode(HexFormat.of().parseHex(wire), 4, 42);
        assertEquals("GOOD", reading.quality());
        assertEquals(42, reading.timestamp());
        assertEquals(wire, reading.raw());
        return reading.value();
    }

    @Test
    void wordAndByteOrderApplyToTheSelectedFieldOnly() {
        String[] orders = {"11223344", "22114433", "33441122", "44332211"};
        for (int i = 0; i < orders.length; i++) {
            String endian = i < 2 ? "BIG" : "LITTLE";
            String inner = i % 2 == 0 ? "BIG" : "LITTLE";
            String wire = "abc0" + orders[i] + "1def";
            assertEquals(0x11223344, decode(register("int32", 4, false, 2, endian, inner), wire));
            assertEquals(Float.intBitsToFloat(0x11223344),
                         decode(register("ieee754_float", 4, false, 2, endian, inner), wire));
        }
    }

    @Test
    void preservesIntegerLimitsAndDefaultInt8Offset() {
        assertEquals(-128, decode(register("int8", 1, false, null, "BIG", "BIG"), "ff80"));
        assertEquals(255, decode(register("int8", 1, true, 0, "BIG", "BIG"), "ff80"));
        assertEquals(65535, decode(register("int16", 1, true, null, "BIG", "BIG"), "ffff"));
        assertEquals(0x1122, decode(register("int16", 1, false, null, "LITTLE", "BIG"), "2211"));
        assertEquals(4294967295L, decode(register("int32", 2, true, null, "BIG", "BIG"), "ffffffff"));
        assertEquals(Long.MAX_VALUE,
                     decode(register("int64", 4, false, null, "BIG", "BIG"), "7fffffffffffffff"));
        assertEquals(10.0, decode(register("ieee754_double", 4, false, null, "LITTLE", "BIG"), "0000000000002440"));
    }

    @Test
    void rejectsInvalidAddressWidthAndOptionsBeforeNetworkIo() {
        for (ModbusPoint bad : List.of(
            register("int32", 1, false, 0, "BIG", "BIG"),
            register("int64", 4, true, 0, "BIG", "BIG"),
            register("int16", 1, false, Integer.MAX_VALUE, "BIG", "BIG"),
            register("hex", 126, false, null, "BIG", "BIG"),
            register("hex", 1, false, null, "BAD", "BIG"),
            register("bits", 1, false, null, "BIG", "BIG"),
            new ModbusPoint("p", "p", "InputRegisters", 65535, 2, "int32", "BIG", "BIG", false,
                            null, BigDecimal.ONE, null, null, null, null, null, null),
            new ModbusPoint("p", "p", "Coils", 0, 2001, "bits", "BIG", "BIG", false,
                            null, BigDecimal.ONE, null, null, null, null, null, null),
            new ModbusPoint("p", "p", "InputRegisters", 1, 1, "int16", "BIG", "BIG", false,
                            null, BigDecimal.ZERO, null, null, null, null, null, null),
            new ModbusPoint("p", "p", "InputRegisters", 1, 1, "int16", "BIG", "BIG", false,
                            null, BigDecimal.ONE, null, BigDecimal.TEN, BigDecimal.ONE, null, null, null))) {
            assertThrows(IllegalArgumentException.class, () -> ModbusTcpChannel.validate(bad));
        }
    }
}
