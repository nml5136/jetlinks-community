package org.jetlinks.community.media.gateway;

import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.gateway.DeviceGatewayHelper;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.device.session.DeviceSessionManager;
import org.jetlinks.core.message.ChildDeviceMessage;
import org.jetlinks.core.message.DeviceMessage;
import org.jetlinks.core.message.DeviceOnlineMessage;
import org.jetlinks.core.message.codec.EncodedMessage;
import org.jetlinks.core.message.codec.Transport;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.core.server.session.ChildrenDeviceSession;
import org.jetlinks.core.server.session.DeviceSession;
import org.jetlinks.supports.server.DecodedClientMessageHandler;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.UUID;

/** Native sessions drive device state. Registering an NVR is separate from detecting a healthy media stream. */
@Component
public class VideoSessions {
    private final DeviceGatewayHelper helper;
    private final DeviceSessionManager sessions;

    public VideoSessions(DeviceRegistry registry, DeviceSessionManager sessions, DecodedClientMessageHandler handler) {
        this.sessions = sessions;
        this.helper = new DeviceGatewayHelper(registry, sessions, handler);
    }

    Mono<Void> online(VideoGateway gateway, String device) {
        return accept(gateway, online(device));
    }

    Mono<Void> child(VideoGateway gateway, String parent, String device, boolean online) {
        if (!online) {
            return offline(gateway, device);
        }
        // The generic helper can move a child session between parents. Do not take over a live session.
        return Mono.defer(() -> sessions.getSession(device))
            .flatMap(current -> {
                if (!owned(current, gateway) || !current.isWrapFrom(ChildrenDeviceSession.class)
                    || !parent.equals(current.unwrap(ChildrenDeviceSession.class).getParent().getDeviceId())) {
                    return Mono.error(new BusinessException("子设备正在使用其他接入会话", 409));
                }
                return Mono.empty();
            })
            .then(Mono.defer(() -> accept(gateway, ChildDeviceMessage.create(parent, online(device))
                .timestamp(System.currentTimeMillis()))));
    }

    private DeviceOnlineMessage online(String id) {
        return new DeviceOnlineMessage().deviceId(id).timestamp(System.currentTimeMillis())
                                        .messageId(UUID.randomUUID().toString());
    }

    Mono<Void> count(VideoGateway gateway, String parent, int total, Integer online) {
        Map<String, Object> values = online == null ? Map.of("channelCount", total)
            : Map.of("channelCount", total, "onlineChannelCount", online);
        return accept(gateway, ReportPropertyMessage.create().deviceId(parent).properties(values)
            .messageId(UUID.randomUUID().toString()).timestamp(System.currentTimeMillis()));
    }

    private Mono<Void> accept(VideoGateway gateway, DeviceMessage message) {
        return Mono.defer(() -> helper.handleDeviceMessage(message, operator -> new Session(gateway, operator),
                session -> {
                    if (!owned(session, gateway)) {
                        throw new BusinessException("设备正在使用其他接入会话", 409);
                    }
                    session.ping();
                }, () -> { throw new BusinessException("视频设备尚未激活", 409); }))
            .switchIfEmpty(Mono.error(() -> new BusinessException("设备会话不可用", 409)))
            .doOnNext(operator -> gateway.publish(message)).then();
    }

    // A late disconnect from a previous configuration must not evict a replacement session.
    Mono<Void> offline(VideoGateway gateway, String device) {
        return Mono.defer(() -> sessions.remove(device, current -> owned(current, gateway))).then();
    }

    private static boolean owned(DeviceSession current, VideoGateway gateway) {
        if (current.isWrapFrom(ChildrenDeviceSession.class)) {
            current = current.unwrap(ChildrenDeviceSession.class).getParent();
        }
        return current != null && current.isWrapFrom(Session.class)
            && current.unwrap(Session.class).gateway == gateway;
    }

    private static final class Session implements DeviceSession {
        final VideoGateway gateway;
        final DeviceOperator operator;
        final long connected = System.currentTimeMillis();
        final Disposable.Composite close = Disposables.composite();
        volatile long lastPing = connected;

        Session(VideoGateway gateway, DeviceOperator operator) {
            this.gateway = gateway;
            this.operator = operator;
        }

        public String getId() { return gateway.getId() + ":" + getDeviceId(); }
        public String getDeviceId() { return operator.getDeviceId(); }
        public DeviceOperator getOperator() { return operator; }
        public long lastPingTime() { return lastPing; }
        public long connectTime() { return connected; }
        public Mono<Boolean> send(EncodedMessage message) { return Mono.just(false); }
        public Transport getTransport() { return gateway.transport; }
        public void close() { close.dispose(); }
        public void onClose(Runnable runnable) { close.add(runnable::run); }
        public void ping() { lastPing = System.currentTimeMillis(); }
        public boolean isAlive() { return !close.isDisposed() && gateway.isStarted(); }
    }
}
