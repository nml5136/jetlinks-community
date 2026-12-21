package org.jetlinks.community.standalone.visual;

import org.jetlinks.community.gateway.AbstractDeviceGateway;
import org.jetlinks.core.message.Message;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.supports.server.DecodedClientMessageHandler;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class VisualGatewayTest {
    private static final class Gateway extends AbstractDeviceGateway {
        private final DecodedClientMessageHandler handler;

        Gateway(String id, DecodedClientMessageHandler delegate) {
            super(id);
            handler = observeDecoded(delegate);
        }

        protected Mono<Void> doStartup() { return Mono.empty(); }

        protected Mono<Void> doShutdown() { return Mono.empty(); }

        Mono<Boolean> handle(Message message) {
            return handler.handleMessage(null, message);
        }
    }

    @Test
    void onlyAcceptedMessagesAreObservedWhileTheGatewayIsRunningAndAConsumerIsPresent() {
        AtomicInteger accepted = new AtomicInteger();
        var original = new ReportPropertyMessage();
        var unexpected = new ReportPropertyMessage();
        var a = new Gateway("a", (device, message) -> Mono.fromSupplier(() -> {
            accepted.incrementAndGet();
            return message == original;
        }));
        var b = new Gateway("b", (device, message) -> Mono.just(true));
        a.startup().block();
        b.startup().block();
        assertEquals(true, a.handle(original).block());
        List<Message> events = new ArrayList<>();
        var listener = a.onMessage().subscribe(events::add);
        assertEquals(true, b.handle(original).block());
        assertEquals(false, a.handle(unexpected).block());
        assertTrue(events.isEmpty());
        assertEquals(true, a.handle(original).block());
        assertEquals(List.of(original), events);
        a.pause().block();
        assertEquals(true, a.handle(original).block());
        a.startup().block();
        assertEquals(true, a.handle(original).block());
        listener.dispose();
        assertEquals(true, a.handle(original).block());
        assertEquals(List.of(original, original), events);
        assertEquals(6, accepted.get());
        a.shutdown().block();
        b.shutdown().block();
    }
}
