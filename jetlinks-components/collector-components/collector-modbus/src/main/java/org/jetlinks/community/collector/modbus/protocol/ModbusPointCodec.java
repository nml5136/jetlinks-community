package org.jetlinks.community.collector.modbus.protocol;

import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.jetlinks.community.collector.modbus.protocol.ModbusProtocol.Area;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HexFormat;
import java.util.Set;

/** 在配置入口和试读入口共用字段边界检查。偏移针对单点原始字节，不能跨到合批的下一个点。 */
record ModbusPointCodec(ModbusPoint point, Area area, int offset) {
    private static final Set<String> UNSIGNED_TYPES = Set.of("int8", "int16", "int32");
    private static final HexFormat HEX = HexFormat.of();

    static ModbusPointCodec of(ModbusPoint p) {
        if (p.function() == null || p.type() == null) {
            throw new IllegalArgumentException("缺少 Modbus 功能区或数据类型");
        }
        Area area;
        try {
            area = Area.valueOf(p.function());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("不支持的 Modbus 功能区 " + p.function());
        }
        if (p.address() < 0 || p.quantity() < 1 || p.quantity() > area.maxRead()
            || p.address() > 65536 - p.quantity()) {
            throw new IllegalArgumentException("Modbus 零基地址、读取长度或末地址越界");
        }
        int bytes = area.bytes(p.quantity());
        int width = switch (p.type()) {
            case "int8" -> 1;
            case "int16" -> 2;
            case "int32", "ieee754_float" -> 4;
            case "int64", "ieee754_double" -> 8;
            case "bits", "hex" -> bytes;
            default -> throw new IllegalArgumentException("不支持的 Modbus 数据类型 " + p.type());
        };
        if (area.bits != "bits".equals(p.type()) || (p.unsigned() && !UNSIGNED_TYPES.contains(p.type()))) {
            throw new IllegalArgumentException("功能区、数据类型与无符号设置不匹配");
        }
        int offset = p.readIndex() != null ? p.readIndex() : ("int8".equals(p.type()) ? 1 : 0);
        if (offset < 0 || offset > bytes - width || !isOrder(p.endian()) || !isOrder(p.endianIn())) {
            throw new IllegalArgumentException("请检查字段字节偏移、长度和字节序");
        }
        BigDecimal factor = p.scaleFactor();
        if (factor == null || !Double.isFinite(factor.doubleValue()) || factor.doubleValue() == 0
            || (p.scale() != null && (p.scale() < 0 || p.scale() > 16))) {
            throw new IllegalArgumentException("倍率必须为有限非零数，保留小数位应在 0 到 16 之间");
        }
        if ((area.bits || "hex".equals(p.type()))
            && (factor.compareTo(BigDecimal.ONE) != 0 || p.scale() != null || p.min() != null || p.max() != null)) {
            throw new IllegalArgumentException("位与十六进制数据不支持数值换算或量程");
        }
        if (p.min() != null && p.max() != null && p.min().compareTo(p.max()) > 0) {
            throw new IllegalArgumentException("量程下限不能大于上限");
        }
        return new ModbusPointCodec(p, area, offset);
    }

    private static boolean isOrder(String order) {
        return "BIG".equals(order) || "LITTLE".equals(order);
    }

    PointReading decode(byte[] data, int start, long time) {
        int index = point.address() - start;
        if (area.bits) {
            return decodeBits(data, index, time);
        }
        int pos = index * 2;
        String raw = HEX.formatHex(data, pos, pos + area.bytes(point.quantity()));
        if ("hex".equals(point.type())) {
            return new PointReading(point.id(), raw, raw, time, "GOOD", null);
        }
        Number number = decodeNumber(ByteBuffer.wrap(data, pos + offset, area.bytes(point.quantity()) - offset));
        if (!Double.isFinite(number.doubleValue())) {
            return new PointReading(point.id(), raw, null, time, "DECODE_ERROR", "IEEE 754 非有限值");
        }

        boolean rescale = point.scaleFactor().compareTo(BigDecimal.ONE) != 0;
        if (!rescale && point.scale() == null && point.min() == null && point.max() == null) {
            return new PointReading(point.id(), raw, number, time, "GOOD", null);
        }
        BigDecimal scaled = new BigDecimal(number.toString()).multiply(point.scaleFactor());
        // 先按工程量判界，不能让舍入掩盖已经越界的测量值。
        if (!Double.isFinite(scaled.doubleValue())
            || (point.min() != null && scaled.compareTo(point.min()) < 0)
            || (point.max() != null && scaled.compareTo(point.max()) > 0)) {
            return new PointReading(point.id(), raw, null, time, "OUT_OF_RANGE", "换算值超出量程");
        }
        if (point.scale() != null) {
            number = scaled.setScale(point.scale(), RoundingMode.HALF_UP);
        } else if (rescale) {
            number = scaled;
        }
        return new PointReading(point.id(), raw, number, time, "GOOD", null);
    }

    private PointReading decodeBits(byte[] data, int index, long time) {
        byte[] raw = new byte[area.bytes(point.quantity())];
        StringBuilder bits = new StringBuilder(point.quantity());
        // 首地址是最低位。合批后单点可能从任意位开始，需要重新打包原始值。
        for (int i = 0; i < point.quantity(); i++) {
            int bit = (data[(index + i) / 8] >>> ((index + i) % 8)) & 1;
            raw[i / 8] |= (byte) (bit << (i % 8));
            bits.append(bit);
        }
        Object value = point.quantity() == 1 ? Integer.valueOf(raw[0]) : bits.toString();
        return new PointReading(point.id(), HEX.formatHex(raw), value, time, "GOOD", null);
    }

    private Number decodeNumber(ByteBuffer field) {
        boolean little = "LITTLE".equals(point.endian());
        field.order(little ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN);
        return switch (point.type()) {
            case "int8" -> point.unsigned() ? Byte.toUnsignedInt(field.get()) : field.get();
            case "int16" -> point.unsigned() ? Short.toUnsignedInt(field.getShort()) : field.getShort();
            case "int32", "ieee754_float" -> {
                // 兼容 Pro 的 ABCD / BADC / CDAB / DCBA。仅四字节字段有独立的字内顺序。
                boolean inner = "LITTLE".equals(point.endianIn());
                int bits = field.order(inner ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN).getInt();
                if (little != inner) {
                    bits = Integer.rotateLeft(bits, 16);
                }
                if ("ieee754_float".equals(point.type())) {
                    yield Float.intBitsToFloat(bits);
                }
                if (point.unsigned()) {
                    yield Integer.toUnsignedLong(bits);
                }
                yield bits;
            }
            case "int64" -> field.getLong();
            case "ieee754_double" -> field.getDouble();
            default -> throw new IllegalStateException(point.type());
        };
    }
}
