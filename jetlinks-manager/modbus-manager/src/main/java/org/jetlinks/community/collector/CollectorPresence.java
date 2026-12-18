package org.jetlinks.community.collector;

import io.netty.util.ReferenceCountUtil;
import lombok.RequiredArgsConstructor;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.device.session.DeviceSessionManager;
import org.jetlinks.core.enums.ErrorCode;
import org.jetlinks.core.exception.DeviceOperationException;
import org.jetlinks.core.message.codec.DefaultTransport;
import org.jetlinks.core.message.codec.EncodedMessage;
import org.jetlinks.core.message.codec.Transport;
import org.jetlinks.core.server.session.DeviceSession;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.function.Supplier;

/** Represents polling reachability using the platform's normal device-session lifecycle. */
@Component
@RequiredArgsConstructor
class CollectorPresence {
    private final DeviceSessionManager sessions;
    private final DeviceRegistry devices;

    Mono<Void> synchronize(String deviceId, Supplier<Boolean> reachable) {
        return ReactiveLockHolder.getLock("collector:presence:" + deviceId).lock(Mono.defer(() -> {
            if (!reachable.get()) {
                return sessions.remove(deviceId, session -> session.isWrapFrom(PollingSession.class)).then();
            }
            Mono<DeviceSession> creator = Mono.defer(() -> devices.getDevice(deviceId)
                .map(device -> new PollingSession(device, reachable)));
            return sessions.compute(deviceId, creator, existing -> {
                if (existing.isWrapFrom(PollingSession.class)) {
                    existing.unwrap(PollingSession.class).ping();
                }
                return Mono.just(existing);
            }).then();
        }));
    }

    private static final class PollingSession implements DeviceSession {
        private final DeviceOperator device;
        private final Supplier<Boolean> reachable;
        private final long connected = System.currentTimeMillis();
        private volatile long last = connected;
        private volatile boolean closed;

        private PollingSession(DeviceOperator device, Supplier<Boolean> reachable) {
            this.device = device;
            this.reachable = reachable;
        }

        @Override public String getId() { return "collector:" + device.getDeviceId(); }
        @Override public String getDeviceId() { return device.getDeviceId(); }
        @Override public DeviceOperator getOperator() { return device; }
        @Override public long lastPingTime() { return last; }
        @Override public long connectTime() { return connected; }
        @Override public Mono<Boolean> send(EncodedMessage message) {
            ReferenceCountUtil.safeRelease(message.getPayload());
            return Mono.error(new DeviceOperationException.NoStackTrace(ErrorCode.UNSUPPORTED_MESSAGE));
        }
        @Override public Transport getTransport() { return DefaultTransport.TCP; }
        @Override public void close() { closed = true; }
        @Override public void ping() { last = System.currentTimeMillis(); }
        @Override public boolean isAlive() { return !closed && reachable.get(); }
    }
}
