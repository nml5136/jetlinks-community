package org.jetlinks.community.standalone.media;

import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

/** A station with just the video access package can still render the native menu. */
@RestController
@Authorize
@Resource(id = "video-analytics", name = "视频分析")
@ConditionalOnMissingClass("org.jetlinks.community.media.analytics.AnalysisChannels")
public class MissingAnalyticsController {
    @GetMapping("/media/analytics/status")
    @QueryAction
    public Mono<Map<String, String>> status() {
        return Mono.just(Map.of("state", "NOT_INSTALLED"));
    }
}
