package org.jetlinks.community.collector.s7;

import org.jetlinks.community.collector.spi.CollectorConnection;
import org.jetlinks.community.collector.spi.CollectorProvider;
import org.jetlinks.community.collector.spi.DriverDescriptor;
import org.jetlinks.community.collector.spi.DriverDescriptor.Field;
import org.jetlinks.community.collector.spi.DriverDescriptor.Type;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Classic S7 reads using absolute offsets over ISO-on-TCP. */
public final class S7Provider implements CollectorProvider<S7Channel> {
    public static final String ID = "S7";
    private static final String[] MODELS = {"S7_1200", "S7_1500", "S7_300", "S7_400"};
    private static final String[] NUMBERS = {"INT", "UINT", "SINT", "USINT", "DINT", "UDINT", "REAL", "LREAL"};
    private static final DriverDescriptor INFO = new DriverDescriptor(ID, "西门子 S7",
        List.of(Field.text("host", "PLC 主机名或 IPv4"),
                Field.integer("port", "端口", 102, 1, 65535),
                Field.select("controller", "CPU 型号", MODELS),
                Field.integer("rack", "机架号（Rack）", 0, 0, 7),
                Field.integer("slot", "插槽号（Slot）", 1, 0, 31).hint("以实际 CPU 硬件组态为准")),
        List.of(),
        List.of(Field.select("area", "存储区", "DB", "M", "I", "Q").hint("DB 数据块、M 标志位、I 输入、Q 输出"),
                Field.integer("dbNumber", "数据块编号", 1, 1, 64000).when("area", "DB"),
                Field.select("type", "数据类型", "INT", "UINT", "SINT", "USINT", "DINT", "UDINT",
                             "REAL", "LREAL", "BOOL", "STRING"),
                Field.integer("offset", "字节偏移", 0, 0, 2097151).hint("从 0 开始，如 DB1.DBW4 的偏移是 4"),
                Field.integer("bitOffset", "位偏移", 0, 0, 7).when("type", "BOOL"),
                Field.integer("length", "字符串最大长度", 20, 1, 254).when("type", "STRING")
                     .hint("仅 DB 区，长度不含两个头字节"),
                new Field("scaleFactor", "缩放因子", Type.DECIMAL, false, 1, null, null, null).when("type", NUMBERS),
                new Field("scale", "保留小数位", Type.INTEGER, false, null, 0, 16, null).when("type", NUMBERS)));

    @Override
    public DriverDescriptor descriptor() {
        return INFO;
    }

    @Override
    public Class<S7Channel> configType() {
        return S7Channel.class;
    }

    @Override
    public void validate(S7Channel channel) {
        if (channel.host() == null || !channel.host().matches("[a-zA-Z0-9._-]{1,253}")
            || channel.port() < 1 || channel.port() > 65535) {
            throw new IllegalArgumentException("请检查 PLC 主机名与端口");
        }
        if (channel.controller() == null || !List.of(MODELS).contains(channel.controller())
            || channel.rack() < 0 || channel.rack() > 7 || channel.slot() < 0 || channel.slot() > 31) {
            throw new IllegalArgumentException("请检查 CPU 型号、机架和插槽");
        }
        for (var group : channel.collectors()) {
            Set<String> addresses = new HashSet<>();
            for (var point : group.points()) {
                try {
                    point.validate();
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(point.name() + "：" + e.getMessage(), e);
                }
                if (!addresses.add(point.address())) {
                    throw new IllegalArgumentException("采集器内 S7 起始地址重复：" + point.name());
                }
            }
        }
    }

    @Override
    public CollectorConnection open(S7Channel config) {
        return new S7Connection(config);
    }
}
