package org.jetlinks.community.media.gateway;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.VideoBinding;
import org.jetlinks.community.media.VideoBindingService;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Endpoint;
import org.jetlinks.community.media.provision.VideoProvisioner;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.*;

/** Reconcile a single authenticated, complete catalog. Missing channels never delete platform records. */
@Slf4j
@Component
@RequiredArgsConstructor
public class VideoDirectory {
    private final VideoProvisioner platform;
    private final VideoBindingService bindings;
    private final VideoSessions sessions;
    private final ZlmClient media;

    record Channel(String id, String name, boolean online, String rtsp) {
        @Override public String toString() { return id; }
    }

    public record Result(String channelId, String name, String deviceId, boolean online, String status) {}

    Mono<Void> connect(VideoGateway gateway, Endpoint endpoint) {
        return platform.verifyDevice(gateway.getId(), endpoint.getDeviceId(), endpoint.nvr())
            .then(Mono.defer(() -> sessions.online(gateway, endpoint.getDeviceId())));
    }

    Mono<List<Result>> apply(VideoGateway gateway, Endpoint endpoint, List<Channel> channels,
                             Map<String, String> active) {
        String parent = endpoint.getDeviceId();
        if ((!endpoint.nvr() && channels.size() != 1)
            || channels.stream().map(Channel::id).distinct().count() != channels.size()) {
            return Mono.error(new BusinessException("直连摄像头必须只有一路，NVR 通道号不能重复", 409));
        }
        if (!endpoint.nvr() && !channels.get(0).online()) {
            return Mono.error(new BusinessException("直连摄像头取流地址查询失败", 409));
        }
        Mono<Map<String, VideoBinding>> current = endpoint.nvr()
            ? platform.verifyChildProduct(endpoint.getChildProductId())
                .then(Mono.defer(() -> bindings.children(parent).collectMap(VideoBinding::channelId)))
            : Mono.just(Map.of());
        Map<String, String> previous = new HashMap<>(active);
        return connect(gateway, endpoint).then(current)
            .flatMapMany(existing -> Flux.fromIterable(channels)
                .concatMap(channel -> reconcile(gateway, endpoint, channel, existing.get(channel.id()), active, previous)))
            .collectList()
            .flatMap(results -> retire(gateway, endpoint, active, previous)
                .then(Mono.defer(() -> {
                    if (!endpoint.nvr()) {
                        return Mono.empty();
                    }
                    // ONVIF Media profiles confirm the mapping, not the actual status of an NVR input.
                    Integer online = gateway.gb == null ? null : (int) channels.stream().filter(Channel::online).count();
                    return sessions.count(gateway, parent, channels.size(), online);
                })).thenReturn(results));
    }

    private Mono<Result> reconcile(VideoGateway gateway, Endpoint endpoint, Channel channel, VideoBinding existing,
                                   Map<String, String> active, Map<String, String> previous) {
        boolean nvr = endpoint.nvr();
        String parent = endpoint.getDeviceId();
        String key = parent + "\0" + (nvr ? channel.id() : "");
        String configured = endpoint.getChildren().get(channel.id());
        if (existing != null && configured != null && !configured.equals(existing.deviceId())) {
            return Mono.just(result(channel, existing.deviceId(), "指定子设备与现有通道绑定冲突"));
        }
        String id = !nvr ? parent : existing != null ? existing.deviceId() : configured;
        if (id == null && !endpoint.isAutoCreate()) {
            return Mono.just(result(channel, null, "未指定子设备，已跳过"));
        }
        if (id == null && !channel.online()) {
            return Mono.just(result(channel, null, gateway.gb == null
                ? "未取得取流地址，暂不建档" : "等待通道上线，避免为空槽位创建设备"));
        }
        String child = id == null ? "cam-" + hash(key) : id;
        String source = "gw-" + hash(gateway.getId() + "\0" + key);
        var desired = new VideoBinding(child, nvr ? parent : null, nvr ? channel.id() : null, source, true, 0);
        return Mono.defer(() -> bindings.link(desired, () -> nvr
                ? platform.ensureChild(parent, endpoint.getChildProductId(), child, channel.name(),
                                       existing == null && endpoint.isAutoCreate())
                : Mono.empty()))
            .flatMap(binding -> {
                boolean managed = source.equals(binding.sourceId());
                String alias = managed && channel.online() ? source : "";
                // Do not repeatedly INVITE a port the recorder has explicitly reported offline.
                String old = previous.get(child);
                Mono<Void> release = old != null && !old.isEmpty() && !old.equals(alias)
                    ? media.detach(old) : Mono.empty();
                Mono<Void> stream = alias.isEmpty() ? Mono.empty() : media.attach(source, channel.rtsp(),
                    gateway.gb == null ? null : gateway.rtp(endpoint, channel.id()), gateway.mediaServer);
                Mono<Void> session = nvr ? sessions.child(gateway, parent, child, channel.online()) : Mono.empty();
                return release.then(session).then(Mono.defer(() -> {
                        active.put(child, alias);
                        previous.remove(child);
                        return stream;
                    }))
                    .thenReturn(result(channel, child, !managed ? "保留手动视频源"
                        : !binding.enabled() ? "已绑定，监测已停用" : "已绑定"));
            })
            .onErrorResume(error -> {
                log.warn("网关 {} 设备 {} 通道绑定失败 ({})", gateway.getId(), parent, error.getClass().getSimpleName());
                String reason = error instanceof BusinessException ? error.getMessage() : "同步失败，请检查设备与通道映射";
                return Mono.just(result(channel, child, reason));
            });
    }

    private static Result result(Channel channel, String id, String status) {
        return new Result(channel.id(), channel.name(), id, channel.online(), status);
    }

    private static UUID hash(String key) {
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
    }

    Mono<Void> disconnect(VideoGateway gateway, Endpoint endpoint, Map<String, String> active) {
        return retire(gateway, endpoint, active, new HashMap<>(active))
            .then(Mono.defer(() -> sessions.offline(gateway, endpoint.getDeviceId())));
    }

    private Mono<Void> retire(VideoGateway gateway, Endpoint endpoint, Map<String, String> active,
                              Map<String, String> previous) {
        return Flux.fromIterable(previous.entrySet()).flatMap(entry -> {
            String child = entry.getKey();
            String alias = entry.getValue();
            Mono<Void> release = alias.isEmpty() ? Mono.empty() : media.detach(alias);
            return release.onErrorResume(error -> {
                    log.warn("释放视频源失败 {}", alias);
                    return Mono.empty();
                }).then(Mono.defer(() -> endpoint.nvr() ? sessions.offline(gateway, child) : Mono.empty()))
                .doOnSuccess(ignore -> active.remove(child, alias));
        }, 4).then();
    }
}
