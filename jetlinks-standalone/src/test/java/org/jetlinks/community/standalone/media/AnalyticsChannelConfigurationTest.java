package org.jetlinks.community.standalone.media;

import org.jetlinks.community.media.*;
import org.jetlinks.community.media.analytics.AnalysisChannels;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class AnalyticsChannelConfigurationTest {
    private final ApplicationContextRunner host = new ApplicationContextRunner()
        .withBean(VideoBindingService.class, () -> mock(VideoBindingService.class))
        .withBean(VideoMonitor.class, () -> mock(VideoMonitor.class))
        .withBean(ZlmClient.class, () -> mock(ZlmClient.class))
        .withUserConfiguration(AnalyticsChannelConfiguration.class, MissingAnalyticsController.class);

    @Test
    void videoAloneCanRunAndReportMissingModule() {
        host.withClassLoader(new FilteredClassLoader("org.jetlinks.community.media.analytics")).run(ctx -> {
            assertThat(ctx).hasNotFailed().hasSingleBean(VideoBindingService.class)
                .hasSingleBean(MissingAnalyticsController.class);
            assertThat(ctx.getBean(MissingAnalyticsController.class).status().block())
                .containsEntry("state","NOT_INSTALLED");
            assertThat(ctx.containsBean("analysisChannels")).isFalse();
        });
    }

    @Test
    void bridgeProjectsStationBindingWithoutCameraOrRelaySecrets() {
        host.run(ctx -> {
            assertThat(ctx).hasNotFailed().hasSingleBean(AnalysisChannels.class)
                .doesNotHaveBean(MissingAnalyticsController.class);
            var media = ctx.getBean(VideoBindingService.class);
            var monitor = ctx.getBean(VideoMonitor.class);
            var zlm = ctx.getBean(ZlmClient.class);
            var bridge = ctx.getBean(AnalysisChannels.class);
            when(media.list()).thenReturn(Flux.just(new VideoBindingView("cam", "门岗", null, null,
                "gate", true, 9, "idle", null, 0, PullMode.onDemand, false)));
            when(zlm.streamRoute("gate")).thenReturn(Mono.just(new ZlmClient.StreamRoute("http://node", "app","a1")));
            when(monitor.retainSource("cam",9,true)).thenReturn(Mono.empty());
            assertThat(bridge.list().single().block()).isEqualTo(new AnalysisChannels.Channel("cam","gate",9,true));
            assertThat(bridge.streamRoute("gate").block()).isEqualTo(new AnalysisChannels.Route("http://node","app","a1"));
            bridge.retain("cam",9,true).block();
            verify(monitor).retainSource("cam",9,true);
        });
    }
}
