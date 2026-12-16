package org.jetlinks.community.collector.opcua;

import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.jetlinks.community.collector.spi.CollectorConnection;
import org.jetlinks.community.collector.spi.CollectorProvider;
import org.jetlinks.community.collector.spi.DriverDescriptor;
import org.jetlinks.community.collector.spi.DriverDescriptor.Field;
import org.jetlinks.community.collector.spi.DriverDescriptor.Type;

import java.net.URI;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** OPC UA binary TCP, read-only scalar values. Profiles resolve only on the station. */
public final class OpcUaProvider implements CollectorProvider<OpcUaChannel> {
    public static final String ID = "OPC_UA";
    private static final DriverDescriptor INFO = new DriverDescriptor(ID, "OPC UA",
        List.of(Field.text("endpointUrl", "服务端点").hint("例如 opc.tcp://192.168.1.10:4840/"),
                Field.select("securityPolicy", "安全策略", "None", "Basic256Sha256")
                    .hint("None 仅支持匿名明文。加密模式使用签名和加密。"),
                Field.text("profile", "站端凭据别名").when("securityPolicy", "Basic256Sha256")
                    .hint("大写字母、数字或下划线，如 LINE_A。请勿输入密码。")),
        List.of(),
        List.of(Field.text("nodeId", "NodeId").hint("如 ns=2;s=Temperature 或 ns=2;i=1001"),
                Field.select("type", "节点值类型", "NUMBER", "BOOLEAN", "STRING", "DATETIME")
                    .hint("数值、布尔、字符串或日期时间，仅支持标量"),
                new Field("scaleFactor", "缩放因子", Type.DECIMAL, false, 1, null, null, null).when("type", "NUMBER"),
                new Field("scale", "保留小数位", Type.INTEGER, false, null, 0, 16, null).when("type", "NUMBER")));

    @Override
    public DriverDescriptor descriptor() {
        return INFO;
    }

    @Override
    public Class<OpcUaChannel> configType() {
        return OpcUaChannel.class;
    }

    @Override
    public void validate(OpcUaChannel channel) {
        URI url;
        try {
            url = URI.create(channel.endpointUrl());
        } catch (IllegalArgumentException | NullPointerException e) {
            throw new IllegalArgumentException("请检查 OPC UA 服务端点");
        }
        if (!"opc.tcp".equals(url.getScheme()) || url.getHost() == null || url.getUserInfo() != null
            || url.getPort() < 1 || url.getPort() > 65535 || url.getQuery() != null || url.getFragment() != null) {
            throw new IllegalArgumentException("请填写 opc.tcp://主机:端口/路径，不可包含凭据、查询参数或片段");
        }
        if ("Basic256Sha256".equals(channel.securityPolicy())) {
            if (channel.profile() == null || !channel.profile().matches("[A-Z][A-Z0-9_]{0,47}")) {
                throw new IllegalArgumentException("请填写有效的站端凭据别名");
            }
        } else if (!"None".equals(channel.securityPolicy()) || channel.profile() != null) {
            throw new IllegalArgumentException("仅支持 None 匿名或 Basic256Sha256 签名加密");
        }
        for (var group : channel.collectors()) {
            Set<NodeId> nodes = new HashSet<>();
            for (var point : group.points()) {
                try {
                    point.validate();
                    if (!nodes.add(point.node())) {
                        throw new IllegalArgumentException("采集器内 NodeId 重复");
                    }
                } catch (IllegalArgumentException error) {
                    throw new IllegalArgumentException(point.name() + "：" + error.getMessage(), error);
                }
            }
        }
    }

    @Override
    public CollectorConnection open(OpcUaChannel config) {
        return new OpcUaConnection(config);
    }
}
