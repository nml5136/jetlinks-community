package org.jetlinks.community.standalone.media;

import org.jetlinks.community.media.VideoBindingService;
import org.jetlinks.community.media.VideoMonitor;
import org.jetlinks.community.media.analytics.AnalysisChannels;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** The standalone host is the only place where the two optional modules meet. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass(name = "org.jetlinks.community.media.analytics.AnalysisChannels")
class AnalyticsChannelConfiguration {
    @Bean
    AnalysisChannels analysisChannels(VideoBindingService bindings, ZlmClient zlm, VideoMonitor monitor) {
        return new AnalysisChannels() {
            @Override
            public Flux<Channel> list() {
                return bindings.list().map(b -> new Channel(b.deviceId(), b.sourceId(), b.version(), b.enabled()));
            }

            @Override
            public Mono<Route> streamRoute(String sourceId) {
                return zlm.streamRoute(sourceId).map(r -> new Route(r.server(), r.app(), r.stream()));
            }

            @Override
            public Mono<Void> retain(String id, long version, boolean waitForStream) {
                return monitor.retainSource(id, version, waitForStream);
            }
        };
    }
}
