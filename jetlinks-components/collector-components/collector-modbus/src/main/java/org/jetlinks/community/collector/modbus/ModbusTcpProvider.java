package org.jetlinks.community.collector.modbus;

import org.jetlinks.community.collector.spi.CollectorConnection;
import org.jetlinks.community.collector.spi.CollectorProvider;
import org.jetlinks.community.collector.spi.DriverDescriptor.Field;
import org.jetlinks.community.collector.spi.DriverDescriptor.Type;
import org.jetlinks.community.collector.spi.DriverDescriptor;
import org.jetlinks.community.collector.modbus.protocol.ModbusTcpChannel;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class ModbusTcpProvider implements CollectorProvider<ModbusChannel> {
    public static final String ID = "MODBUS_TCP";

    private static final DriverDescriptor DESCRIPTOR = new DriverDescriptor(ID, "Modbus TCP",
        List.of(Field.text("host", "主机名或 IP"),
                Field.integer("port", "端口", 502, 1, 65535),
                Field.integer("maxConcurrency", "最大并发", 1, 1, 8),
                Field.integer("reconnectDelay", "重连退避（ms）", 1000, 0, 60000)),
        List.of(Field.integer("unitId", "从站地址", 1, 0, 255)),
        List.of(Field.select("function", "功能区", "HoldingRegisters", "InputRegisters", "Coils", "DiscreteInputs"),
                Field.integer("address", "零基地址", 0, 0, 65535),
                Field.integer("quantity", "数量", 1, 1, 2000),
                Field.select("type", "类型", "int16", "int8", "int32", "int64", "ieee754_float", "ieee754_double", "hex", "bits"),
                Field.select("endian", "字节序", "BIG", "LITTLE"),
                Field.select("endianIn", "内部字节序", "BIG", "LITTLE"),
                new Field("unsigned", "无符号", Type.BOOLEAN, false, false, null, null, null),
                new Field("readIndex", "字节偏移", Type.INTEGER, false, null, 0, null, null),
                new Field("scaleFactor", "倍率", Type.DECIMAL, true, 1, null, null, null),
                new Field("scale", "小数位数", Type.INTEGER, false, null, 0, 16, null),
                new Field("min", "下限", Type.DECIMAL, false, null, null, null, null),
                new Field("max", "上限", Type.DECIMAL, false, null, null, null, null)));

    @Override
    public DriverDescriptor descriptor() {
        return DESCRIPTOR;
    }

    @Override
    public Class<ModbusChannel> configType() {
        return ModbusChannel.class;
    }

    @Override
    public CollectorConnection open(ModbusChannel config) {
        return new ModbusTcpChannel(config);
    }

    @Override
    public void validate(ModbusChannel channel) {
        String host = channel.host();
        require(host != null && host.length() <= 253 && host.matches("[a-zA-Z0-9._:%-]+"),
                "请填写主机名或 IP 地址，不含协议、端口或路径");
        require(channel.port() > 0 && channel.port() <= 65535, "端口范围为 1–65535");
        require(channel.maxConcurrency() > 0 && channel.maxConcurrency() <= 8, "并发连接数范围为 1–8");
        require(channel.reconnectDelay() >= 0 && channel.reconnectDelay() <= 60000, "重连等待范围为 0–60000 毫秒");
        Set<Integer> units = new HashSet<>();
        for (ModbusCollector collector : channel.collectors()) {
            require(collector.unitId() >= 0 && collector.unitId() <= 255, "从站地址范围为 0–255");
            require(units.add(collector.unitId()), "通道内从站地址重复");
            Set<String> addresses = new HashSet<>();
            for (ModbusPoint point : collector.points()) {
                require(addresses.add(point.function() + "/" + point.address()), "同一区域起始地址重复：" + point.name());
                try {
                    ModbusTcpChannel.validate(point);
                } catch (IllegalArgumentException error) {
                    throw new IllegalArgumentException(point.name() + "：" + error.getMessage(), error);
                }
            }
        }
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalArgumentException(message);
        }
    }
}
