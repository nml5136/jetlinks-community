package org.jetlinks.community.media.gateway;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.gateway.supports.DeviceGatewayProperties;
import org.jetlinks.community.media.onvif.OnvifClient;
import org.jetlinks.core.message.codec.Transport;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static org.jetlinks.community.media.gateway.VideoGatewaySettings.*;

@Component
@RequiredArgsConstructor
@Slf4j
public class VideoGateways implements SmartLifecycle {
    final Map<String, VideoGateway> running = new ConcurrentHashMap<>();
    final VideoDirectory directory;
    final OnvifClient onvif;
    private final VideoGatewayProfiles profiles;
    private volatile boolean active;

    public record View(String id, String name, String provider, boolean registered, boolean running,
                       boolean enabled, boolean configured, List<VideoGateway.DeviceView> devices) {
        static View of(VideoGatewayStore.Row row, boolean running, List<VideoGateway.DeviceView> devices) {
            return new View(row.id(), row.name(), row.provider(), true, running, row.enabled(),
                            StringUtils.hasText(row.sealed()), devices);
        }
    }

    Mono<VideoGateway> create(DeviceGatewayProperties properties, String provider, Transport transport) {
        return profiles.runtime(properties, provider)
            .map(profile -> new VideoGateway(this, properties.getId(), profile, transport));
    }

    Flux<View> list() {
        return profiles.list().flatMapSequential(row -> {
            VideoGateway gateway = running.get(row.id());
            if (gateway != null) {
                return Mono.just(View.of(row, gateway.isStarted(), gateway.devices()));
            }
            return profiles.read(row)
                .map(profile -> View.of(row, false, profile.getDevices()
                    .stream().map(device -> new VideoGateway.DeviceView(device.getDeviceId(), device.nvr(),
                        "未启动", 0, List.of())).toList()))
                // A missing station key on one row must not hide other gateways or their controls.
                .onErrorReturn(View.of(row, false, List.of()));
        }, 4);
    }

    Mono<Void> sync(String id) {
        return Mono.justOrEmpty(running.get(id)).filter(VideoGateway::isStarted)
            .switchIfEmpty(Mono.error(() -> new BusinessException("请先启动视频网关", 409)))
            .flatMap(VideoGateway::sync);
    }

    Mono<List<String>> discover(String id) {
        return profiles.read(id).flatMap(profile -> {
            if (!ONVIF.equals(profile.getProvider()) || !StringUtils.hasText(profile.getBindIp())) {
                return Mono.error(new BusinessException("请先在 ONVIF 网关中保存发现网卡的 IPv4 地址", 400));
            }
            return onvif.discover(profile.getBindIp())
                .onErrorMap(error -> new BusinessException("ONVIF 发现失败，请检查本站网卡和组播配置", 400));
        });
    }

    public void start() { active = true; }
    public boolean isRunning() { return active; }
    public void stop() { stop(() -> {}); }

    public void stop(Runnable callback) {
        active = false;
        Flux.fromIterable(List.copyOf(running.values())).flatMapDelayError(VideoGateway::shutdown, 4, 1)
            .then().timeout(Duration.ofSeconds(20)).doFinally(signal -> callback.run())
            .subscribe(ignore -> {}, error -> log.warn("未能在关站前释放全部视频网关"));
    }
}
