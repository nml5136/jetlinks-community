package org.jetlinks.community.collector.spi;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CollectorSerialConnectionTest {
    private final List<Integer> opened = new ArrayList<>();
    private final List<Integer> closed = new ArrayList<>();
    private final AtomicInteger next = new AtomicInteger();

    private SerialCollectorConnection<Integer> connection() {
        var channel = mock(ChannelConfig.class);
        when(channel.requestTimeout()).thenReturn(5000);
        when(channel.collectors()).thenReturn(List.of());
        return new SerialCollectorConnection<>(channel) {
            protected Mono<Integer> create() {
                return Mono.fromSupplier(next::incrementAndGet);
            }

            protected Mono<Void> connect(Integer client) {
                return Mono.fromRunnable(() -> opened.add(client));
            }

            protected Mono<Void> disconnect(Integer client) {
                return Mono.fromRunnable(() -> closed.add(client));
            }

            public Flux<List<PointReading>> readBlocks(CollectorConfig group, List<? extends PointConfig> points) {
                return Flux.empty();
            }
        };
    }

    @Test
    void serializesOverlappingGroupsAndReusesOnlyHealthySessions() {
        var first = Sinks.<List<PointReading>>one();
        var order = new ArrayList<Integer>();
        try (var connection = connection()) {
            var slow = connection.exchange(client -> {
                order.add(client);
                return first.asMono();
            });
            var other = connection.exchange(client -> {
                order.add(client);
                return Mono.just(List.of());
            });
            StepVerifier.create(Flux.merge(slow, other))
                .then(() -> assertEquals(List.of(1), order))
                .then(() -> first.tryEmitValue(List.of()))
                .expectNextCount(2).verifyComplete();
            assertEquals(List.of(1, 1), order);
            assertEquals(List.of(1), opened);
            StepVerifier.create(connection.exchange(client -> Mono.error(new IllegalStateException())))
                .expectError(IllegalStateException.class).verify();
            assertEquals(List.of(1), closed);
            StepVerifier.create(other).expectNextCount(1).verifyComplete();
            assertEquals(List.of(1, 2), opened);
        }
        assertEquals(List.of(1, 2), closed);
    }

    @Test
    void cancelsAndInvalidatesAnInFlightTrial() {
        var reading = Sinks.<List<PointReading>>one();
        try (var connection = connection()) {
            StepVerifier.create(connection.exchange(client -> reading.asMono()))
                .then(() -> assertEquals(1, reading.currentSubscriberCount()))
                .thenCancel().verify();
            assertEquals(0, reading.currentSubscriberCount());
            assertEquals(List.of(1), closed);
        }
    }
}
