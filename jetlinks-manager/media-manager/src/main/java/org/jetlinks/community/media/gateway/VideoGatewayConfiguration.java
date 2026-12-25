package org.jetlinks.community.media.gateway;

import org.jetlinks.community.gateway.DeviceGateway;
import org.jetlinks.community.gateway.supports.DeviceGatewayProperties;
import org.jetlinks.community.gateway.supports.DeviceGatewayProvider;
import org.jetlinks.core.defaults.CompositeProtocolSupport;
import org.jetlinks.core.message.codec.Transport;
import org.jetlinks.supports.official.JetLinksDeviceMetadataCodec;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.jetlinks.community.media.gateway.VideoGatewaySettings.*;

/** Expose both native JetLinks protocols and DeviceGatewayProvider entries, without a second gateway database. */
@Configuration(proxyBeanMethods = false)
public class VideoGatewayConfiguration {
    @Bean
    public Provider gbVideoProvider(ObjectProvider<VideoGateways> gateways) {
        return new Provider(GB, "国标 GB/T 28181", "SIP", gateways);
    }

    @Bean
    public Provider onvifVideoProvider(ObjectProvider<VideoGateways> gateways) {
        return new Provider(ONVIF, "ONVIF 视频接入", "ONVIF", gateways);
    }

    // Resolve the factory only when creating an instance. Building the protocol registry itself
    // requires enumerating providers before the device registry and session manager exist.
    public static class Provider extends CompositeProtocolSupport implements DeviceGatewayProvider {
        private final Transport transport;
        private final ObjectProvider<VideoGateways> gateways;

        Provider(String id, String name, String transportId, ObjectProvider<VideoGateways> gateways) {
            setId(id);
            setName(name);
            setDescription("通过视频接入页面配置录像机和摄像头");
            setMetadataCodec(new JetLinksDeviceMetadataCodec());
            this.transport = Transport.of(transportId);
            this.gateways = gateways;
        }

        @Override
        public Transport getTransport() {
            return transport;
        }

        @Override
        public String getChannel() {
            return getId();
        }

        @Override
        public Flux<Transport> getSupportedTransport() {
            return Flux.just(transport);
        }

        @Override
        public Mono<VideoGateway> createDeviceGateway(DeviceGatewayProperties properties) {
            return Mono.defer(() -> gateways.getObject().create(properties, getId(), transport));
        }

        @Override
        public Mono<VideoGateway> reloadDeviceGateway(DeviceGateway previous, DeviceGatewayProperties properties) {
            return createDeviceGateway(properties)
                .flatMap(next -> previous.shutdown().then(Mono.defer(next::startup)).thenReturn(next));
        }
    }
}
