package org.jetlinks.community.media.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.DeleteAction;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.logging.AccessLogger;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Profile;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/** Gateway administration shares the platform's existing device-gateway permission. */
@RestController
@RequestMapping("/media/gateways")
@Authorize
@Resource(id = "device-gateway", name = "设备接入网关")
@RequiredArgsConstructor
public class VideoGatewayController {
    private final VideoGateways gateways;
    private final VideoGatewayProfiles profiles;

    @GetMapping
    @QueryAction
    public Flux<VideoGateways.View> list() {
        return gateways.list();
    }

    @GetMapping("/{id}/config")
    @SaveAction
    public Mono<JsonNode> config(@PathVariable String id) {
        return profiles.read(id).map(VideoGatewayProfiles::view);
    }

    @PostMapping
    @SaveAction
    @AccessLogger(ignoreParameter = "*")
    public Mono<JsonNode> create(@RequestBody Mono<Profile> body) {
        return input(body).flatMap(profiles::create);
    }

    @PutMapping("/{id}")
    @SaveAction
    @AccessLogger(ignoreParameter = "*")
    public Mono<JsonNode> update(@PathVariable String id, @RequestBody Mono<Profile> body) {
        return input(body).flatMap(profile -> profiles.update(id, profile));
    }

    private static Mono<Profile> input(Mono<Profile> body) {
        return body.switchIfEmpty(Mono.error(IllegalArgumentException::new))
            .onErrorMap(error -> new BusinessException("请检查视频网关表单字段及类型", 400));
    }

    @DeleteMapping("/{id}")
    @DeleteAction
    public Mono<Void> delete(@PathVariable String id) {
        return profiles.delete(id);
    }

    @PostMapping("/{id}/_sync")
    @SaveAction
    public Mono<Void> sync(@PathVariable String id) {
        return gateways.sync(id);
    }

    @PostMapping("/{id}/_discover")
    @SaveAction
    public Mono<List<String>> discover(@PathVariable String id) {
        return gateways.discover(id);
    }
}
