package org.jetlinks.community.media;

import com.fasterxml.jackson.databind.JsonNode;
import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.ResourceAction;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/media/analytics/{deviceId}")
@Authorize
@Resource(id = "video-binding", name = "视频接入")
public class VideoAnalyticsController {
    private final VideoAnalytics analytics;

    public VideoAnalyticsController(VideoAnalytics analytics) {
        this.analytics = analytics;
    }

    @PostMapping("/trials")
    @ResourceAction(id = "play", name = "视频预览")
    public Mono<JsonNode> trial(@PathVariable String deviceId, @RequestParam long version,
                                @RequestBody JsonNode config) {
        return analytics.launch(deviceId, version, config, false);
    }

    @PostMapping("/trials/{id}/poll")
    @ResourceAction(id = "play", name = "视频预览")
    public Mono<JsonNode> poll(@PathVariable String deviceId, @RequestParam long version, @PathVariable String id) {
        return analytics.session("poll", deviceId, version, id);
    }

    @DeleteMapping("/trials/{id}")
    @ResourceAction(id = "play", name = "视频预览")
    public Mono<JsonNode> stop(@PathVariable String deviceId, @RequestParam long version, @PathVariable String id) {
        return analytics.session("stop", deviceId, version, id);
    }

    @GetMapping("/plan")
    @ResourceAction(id = "play", name = "视频预览")
    public Mono<JsonNode> plan(@PathVariable String deviceId, @RequestParam long version) {
        return analytics.session("detail", deviceId, version, "");
    }

    private Mono<Authentication> checkPlay() {
        return Authentication.currentReactive()
            .filter(auth -> auth.hasPermission("video-binding", "play"))
            .switchIfEmpty(Mono.error(() -> new BusinessException("需要视频预览权限", 403)));
    }

    @PostMapping("/plan")
    @SaveAction
    public Mono<JsonNode> publish(@PathVariable String deviceId, @RequestParam long version,
                                  @RequestBody JsonNode config) {
        return checkPlay().flatMap(ignore -> analytics.launch(deviceId, version, config, true));
    }

    @DeleteMapping("/plan/{id}")
    @SaveAction
    public Mono<JsonNode> disable(@PathVariable String deviceId, @RequestParam long version, @PathVariable String id) {
        return checkPlay().flatMap(ignore -> analytics.session("disable", deviceId, version, id));
    }
}
