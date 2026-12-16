package org.jetlinks.community.collector.opcua;

import org.eclipse.milo.opcua.sdk.client.DiscoveryClient;
import org.eclipse.milo.opcua.sdk.client.OpcUaClient;
import org.eclipse.milo.opcua.sdk.client.OpcUaClientConfig;
import org.eclipse.milo.opcua.stack.core.security.SecurityPolicy;
import org.eclipse.milo.opcua.stack.core.types.builtin.NodeId;
import org.eclipse.milo.opcua.stack.core.types.enumerated.MessageSecurityMode;
import org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn;
import org.eclipse.milo.opcua.stack.core.types.enumerated.UserTokenType;
import org.eclipse.milo.opcua.stack.core.types.structured.EndpointDescription;
import org.eclipse.milo.opcua.stack.transport.client.tcp.OpcTcpClientTransportConfigBuilder;
import org.jetlinks.community.collector.spi.CollectorConfig;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.spi.SerialCollectorConnection;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.uint;

final class OpcUaConnection extends SerialCollectorConnection<OpcUaClient> {
    private final OpcUaChannel config;

    OpcUaConnection(OpcUaChannel config) {
        super(config);
        this.config = config;
    }

    private void transport(OpcTcpClientTransportConfigBuilder builder) {
        builder.setConnectTimeout(uint(config.requestTimeout())).setAcknowledgeTimeout(uint(config.requestTimeout()));
    }

    @Override
    protected Mono<OpcUaClient> create() {
        return Mono.fromFuture(() -> DiscoveryClient.getEndpoints(config.endpointUrl(), this::transport))
            .flatMap(endpoints -> Mono.fromCallable(() -> client(endpoints)).subscribeOn(Schedulers.boundedElastic()));
    }

    private OpcUaClient client(List<EndpointDescription> endpoints) throws Exception {
        SecurityPolicy policy = SecurityPolicy.valueOf(config.securityPolicy());
        boolean secure = policy != SecurityPolicy.None;
        var mode = secure ? MessageSecurityMode.SignAndEncrypt : MessageSecurityMode.None;
        var identity = secure ? new OpcUaIdentity(config, System.getenv()) : null;
        var token = secure ? identity.token() : UserTokenType.Anonymous;
        var match = endpoints.stream()
            .filter(e -> mode == e.getSecurityMode() && policy.getUri().equals(e.getSecurityPolicyUri()))
            .filter(e -> e.getUserIdentityTokens() != null
                && Arrays.stream(e.getUserIdentityTokens()).anyMatch(t -> token == t.getTokenType()))
            .findFirst().orElseThrow(() -> new IllegalArgumentException("服务端未提供指定安全策略和身份的端点"));
        // Use exactly the configured address, even when discovery advertises another hostname.
        var endpoint = new EndpointDescription(config.endpointUrl(), match.getServer(), match.getServerCertificate(),
            mode, policy.getUri(), match.getUserIdentityTokens(), match.getTransportProfileUri(), match.getSecurityLevel());
        var builder = OpcUaClientConfig.builder().setEndpoint(endpoint).setDiscoveryEndpoints(endpoints)
            .setSessionEndpointValidationEnabled(secure).setRequestTimeout(uint(config.requestTimeout()));
        if (secure) {
            identity.configure(builder);
        }
        return OpcUaClient.create(builder.build(), this::transport);
    }

    @Override
    protected Mono<Void> connect(OpcUaClient client) {
        return Mono.fromFuture(client.connectAsync()).then();
    }

    @Override
    protected Mono<Void> disconnect(OpcUaClient client) {
        return Mono.fromFuture(client.disconnectAsync()).then();
    }

    private record Node(OpcUaPoint point, NodeId id) {
    }

    @Override
    public Flux<List<PointReading>> readBlocks(CollectorConfig collector, List<? extends PointConfig> points) {
        var nodes = points.stream().map(OpcUaPoint.class::cast).map(p -> new Node(p, p.node())).toList();
        return Flux.fromIterable(nodes).buffer(64).concatMap(batch -> exchange(client -> {
            var ids = batch.stream().map(Node::id).toList();
            return Mono.fromFuture(client.readValuesAsync(0, TimestampsToReturn.Neither, ids)).map(values -> {
                if (values.size() != batch.size()) {
                    throw new IllegalStateException("OPC UA 响应数量与节点数不符");
                }
                long received = System.currentTimeMillis();
                return IntStream.range(0, values.size())
                    .mapToObj(i -> batch.get(i).point().decode(values.get(i), received)).toList();
            });
        }), 0);
    }
}
