package org.jetlinks.community.collector;

import org.jetlinks.community.collector.spi.PointReading;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class CollectorReadPlanTest {
    private final List<CollectorPluginTest.Tag> points = List.of(
        new CollectorPluginTest.Tag("a", "A", "one", null, null, null),
        new CollectorPluginTest.Tag("b", "B", "two", null, null, null));

    private PointReading good(String id) {
        return new PointReading(id, null, "ok", 100, "GOOD", null);
    }

    @Test
    void timeoutPreservesDeliveredSamplesAndCancelsTheStalledDriver() {
        AtomicInteger cancellations = new AtomicInteger();
        StepVerifier.withVirtualTime(() -> CollectorReadPlan.guard(
            Flux.just(List.of(good("a"))).concatWith(Flux.never()).doOnCancel(cancellations::incrementAndGet), points, 500))
            .expectNext(List.of(good("a")))
            .thenAwait(Duration.ofSeconds(1))
            .assertNext(block -> {
                assertEquals(1, block.size());
                assertEquals("b", block.get(0).pointId());
                assertEquals("TIMEOUT", block.get(0).quality());
                assertNull(block.get(0).value());
            }).verifyComplete();
        assertEquals(1, cancellations.get());
    }

    @Test
    void retriesFailedOpenThenReusesThePlanAndReadsFreshSamples() {
        AtomicInteger opens = new AtomicInteger();
        AtomicInteger reads = new AtomicInteger();
        var plan = CollectorReadPlan.compile(() -> {
            if (opens.incrementAndGet() == 1) {
                throw new IllegalStateException("first open failed");
            }
            return Flux.defer(() -> {
                reads.incrementAndGet();
                return Flux.just(List.of(good("a"), good("b")));
            });
        }, points, 1000);
        assertEquals(List.of("IO_ERROR", "IO_ERROR"), plan.single().block().stream().map(PointReading::quality).toList());
        for (int i = 0; i < 2; i++) {
            assertEquals(List.of(good("a"), good("b")), plan.single().block());
        }
        assertEquals(2, opens.get());
        assertEquals(2, reads.get());
    }

    @Test
    void rejectsForeignOrDuplicateIdsBeforeReportingAndMarksMissingPoints() {
        for (var block : List.of(List.of(good("c")), List.of(good("a"), good("a")))) {
            var results = CollectorReadPlan.guard(Flux.just(block), points, 500).single().block();
            assertEquals(List.of("a", "b"), results.stream().map(PointReading::pointId).toList());
            assertTrue(results.stream().allMatch(r -> r.quality().equals("IO_ERROR") && r.value() == null));
        }
        var partial = CollectorReadPlan.guard(Flux.just(List.of(good("b"))), points, 500).collectList().block();
        assertEquals("GOOD", partial.get(0).get(0).quality());
        assertEquals("IO_ERROR", partial.get(1).get(0).quality());
    }
}
