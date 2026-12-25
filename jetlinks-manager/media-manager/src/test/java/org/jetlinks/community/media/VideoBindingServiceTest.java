package org.jetlinks.community.media;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.EasyormConfiguration;
import org.hswebframework.web.crud.configuration.EntityFactoryConfiguration;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.entity.VideoBindingEntity;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;
import reactor.test.publisher.TestPublisher;

import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class VideoBindingServiceTest {
    @Configuration
    @EnableEasyormRepository("org.jetlinks.community.media.entity")
    @Import({EntityFactoryConfiguration.class, EasyormConfiguration.class, VideoBindingService.class})
    public static class Database {
        @Bean
        ConnectionFactory connectionFactory() {
            return ConnectionFactories.get("r2dbc:h2:mem:///" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        }

        @Bean
        R2dbcTransactionManager transactionManager(ConnectionFactory factory) {
            return new R2dbcTransactionManager(factory);
        }

        @Bean
        TransactionalOperator transactions(R2dbcTransactionManager manager) {
            return TransactionalOperator.create(manager);
        }

        @Bean
        VideoDeviceAdapter devices() {
            return mock(VideoDeviceAdapter.class);
        }

        @Bean
        ZlmClient zlm() {
            return mock(ZlmClient.class);
        }

        final AtomicLong clock = new AtomicLong();

        @Bean
        VideoMonitor monitor(VideoDeviceAdapter devices, ZlmClient zlm,
                             ReactiveRepository<VideoBindingEntity, String> repository) {
            return new VideoMonitor(devices, zlm, repository, true, Duration.ofHours(1), 2) {
                @Override
                long monotonicTime() {
                    return clock.get();
                }
            };
        }
    }

    private AnnotationConfigApplicationContext context;
    private VideoBindingService service;
    private VideoMonitor monitor;
    private VideoDeviceAdapter devices;
    private ZlmClient media;

    @BeforeEach
    void setup() {
        context = new AnnotationConfigApplicationContext(Database.class, R2dbcSqlExecutorConfiguration.class);
        service = context.getBean(VideoBindingService.class);
        monitor = context.getBean(VideoMonitor.class);
        devices = context.getBean(VideoDeviceAdapter.class);
        media = context.getBean(ZlmClient.class);
        when(devices.validate(any())).thenReturn(Mono.empty());
        when(devices.report(any(), anyString(), nullable(String.class), anyLong())).thenReturn(Mono.empty());
        when(devices.isParentOnline(any())).thenReturn(Mono.just(true));
        when(media.sources()).thenReturn(Set.of("one", "two", "three"));
        when(media.stop(anyString())).thenReturn(Mono.empty());
        when(media.ensure(anyString())).thenReturn(Mono.just(true));
    }

    @AfterEach
    void close() {
        context.close();
    }

    private VideoBindingView add(String id, String channel, String alias) {
        return service.save(null, new VideoBinding(id, channel == null ? null : "nvr",
            channel, alias, true, 0), PullMode.continuous).block();
    }

    private static VideoBinding disabled(VideoBindingView row) {
        return new VideoBinding(row.deviceId(), row.parentId(), row.channelId(), row.sourceId(), false, row.version());
    }

    @Test
    void defaultIsColdAndTwoViewersAndAManualSnapshotShareOnePull() {
        var row = service.save(null, new VideoBinding("cam", null, null, "one", true, 0)).block();
        assertEquals(PullMode.onDemand, row.pullMode());
        assertEquals(PullMode.onDemand, new VideoBindingEntity().mode());
        monitor.scan().block();
        assertEquals("idle", service.list().single().block().state());
        StepVerifier.create(monitor.thumbnail("cam")).expectError(BusinessException.class).verify();
        verify(media, never()).ensure(anyString());
        verify(media, never()).snapshot(anyString());
        var readers = TestPublisher.<DataBuffer>create();
        when(media.live("one")).thenReturn(readers.flux());
        when(media.snapshot("one")).thenReturn(Mono.just(new byte[]{1}));
        var first = monitor.live("cam").subscribe();
        var second = monitor.live("cam").subscribe();
        readers.assertSubscribers(2);
        assertArrayEquals(new byte[]{1}, monitor.snapshot("cam").block());
        verify(media, times(1)).ensure("one");
        first.dispose();
        monitor.scan().block();
        verify(media, never()).stop("one");
        second.dispose();
        monitor.scan().block();
        monitor.scan().block();
        verify(media, times(1)).stop("one");
        assertEquals("idle", service.list().single().block().state());
        verify(devices, never()).report(any(), anyString(), anyString(), anyLong());
    }

    @Test
    void externalReaderSharesOneColdPullRenewsAndExpiresWithoutChangingPolicy() {
        var row = service.save(null, new VideoBinding("cam", null, null, "one", true, 0)).block();
        var clock = context.getBean(Database.class).clock;
        StepVerifier.create(monitor.retainSource("cam", row.version() + 1, true))
            .expectError(BusinessException.class).verify();
        verify(media, never()).ensure(anyString());
        monitor.retainSource("cam", row.version(), true).block();
        when(media.snapshot("one")).thenReturn(Mono.just(new byte[]{3}));
        assertArrayEquals(new byte[]{3}, monitor.thumbnail("cam").block());
        verify(media, times(1)).ensure("one");
        clock.addAndGet(Duration.ofSeconds(60).toNanos());
        monitor.retainSource("cam", row.version(), false).block();
        clock.addAndGet(Duration.ofSeconds(60).toNanos());
        monitor.scan().block();
        var warm = service.list().single().block();
        assertTrue(warm.keepAlive());
        assertEquals(PullMode.onDemand, warm.pullMode());
        verify(media, never()).stop("one");
        clock.addAndGet(Duration.ofSeconds(6).toNanos());
        monitor.scan().block();
        assertFalse(service.list().single().block().keepAlive());
        assertEquals("idle", service.list().single().block().state());
        verify(media).stop("one");
        monitor.retainSource("cam", row.version(), false).block();
        service.save("cam", disabled(row)).block();
        StepVerifier.create(monitor.retainSource("cam", row.version(), false))
            .expectError(BusinessException.class).verify();
        assertFalse(service.list().single().block().keepAlive());
    }

    @Test
    void cancelledAndFailedExternalStartsReleaseTheReader() {
        var row = service.save(null, new VideoBinding("cam", null, null, "one", true, 0)).block();
        var pending = TestPublisher.<Boolean>create();
        when(media.ensure("one")).thenReturn(Mono.error(new IllegalStateException()), pending.mono());
        StepVerifier.create(monitor.retainSource("cam", row.version(), true))
            .expectError(BusinessException.class).verify();
        monitor.scan().block();
        var connection = monitor.retainSource("cam", row.version(), true).subscribe();
        pending.assertSubscribers(1);
        connection.dispose();
        pending.assertCancelled();
        monitor.scan().block();
        verify(media, times(2)).stop("one");
        assertFalse(service.list().single().block().keepAlive());
    }

    @Test
    void policyChangeKeepsTheBindingVersionAndControlsStreamLifetime() {
        var row = add("cam", "01", "one");
        monitor.scan().block();
        assertTrue(service.list().single().block().keepAlive());
        assertEquals("healthy", service.list().single().block().state());
        when(media.snapshot("one")).thenReturn(Mono.just(new byte[]{2}));
        assertArrayEquals(new byte[]{2}, monitor.thumbnail("cam").block());
        var next = service.setPullMode("cam", row.version(), PullMode.onDemand).block();
        assertEquals(PullMode.onDemand, next.pullMode());
        assertEquals(row.version(), next.version());
        monitor.scan().block();
        assertEquals("idle", service.list().single().block().state());
        assertFalse(service.list().single().block().keepAlive());
        verify(media).stop("one");
        StepVerifier.create(service.setPullMode("cam", row.version() - 1, PullMode.continuous))
            .expectError(BusinessException.class).verify();
        var off = service.save("cam", disabled(row)).block();
        assertEquals(PullMode.onDemand, off.pullMode());
    }

    @Test
    void failedOrCancelledColdStartDoesNotKeepAStreamOrRaiseALossAlarm() {
        service.save(null, new VideoBinding("cam", null, null, "one", true, 0)).block();
        var pending = TestPublisher.<Boolean>create();
        when(media.ensure("one")).thenReturn(Mono.error(new IllegalStateException()), pending.mono());
        StepVerifier.create(monitor.snapshot("cam")).expectError(BusinessException.class).verify();
        monitor.scan().block();
        var viewer = monitor.live("cam").subscribe();
        pending.assertSubscribers(1);
        viewer.dispose();
        pending.assertCancelled();
        monitor.scan().block();
        verify(media, times(2)).stop("one");
        verify(devices, never()).report(any(), anyString(), anyString(), anyLong());
    }

    @Test
    void snapshotStartsFromIdleAndWaitsForRegistrationWithoutRepeatedStarts() {
        service.save(null, new VideoBinding("cam", null, null, "one", true, 0)).block();
        when(media.ensure("one")).thenReturn(Mono.just(false));
        when(media.registered("one")).thenReturn(Mono.just(false), Mono.just(true));
        when(media.snapshot("one")).thenReturn(Mono.just(new byte[]{1}));
        StepVerifier.withVirtualTime(() -> monitor.snapshot("cam"))
            .expectSubscription().expectNoEvent(Duration.ofMillis(950))
            .thenAwait(Duration.ofMillis(50)).expectNextMatches(bytes -> java.util.Arrays.equals(bytes, new byte[]{1})).verifyComplete();
        verify(media).ensure("one");
        verify(media, times(2)).registered("one");
        monitor.scan().block();
        verify(media).stop("one");
    }

    @Test
    void goingIdleDoesNotClearAConfirmedLoss() {
        var row = add("cam", null, "one");
        when(media.ensure("one")).thenReturn(Mono.just(false));
        monitor.scan().block();
        monitor.scan().block();
        service.setPullMode("cam", row.version(), PullMode.onDemand).block();
        monitor.scan().block();
        verify(devices).report(any(), eq("lost"), eq("videoLost"), anyLong());
        verify(devices, never()).report(any(), anyString(), eq("videoRestored"), anyLong());
        service.setPullMode("cam", row.version(), PullMode.continuous).block();
        when(media.ensure("one")).thenReturn(Mono.just(true));
        monitor.scan().block();
        verify(devices).report(any(), eq("healthy"), eq("videoRestored"), anyLong());
    }

    @Test
    void enforcesChannelAndSourceUniquenessAndKeepsOriginalBindingOnConflict() {
        var row = add("cam-03", "03", "one");
        assertEquals(409, assertThrows(BusinessException.class, () -> add("cam-04", "03", "two")).getStatus());
        assertEquals(409, assertThrows(BusinessException.class, () -> add("cam-04", "04", "one")).getStatus());
        assertEquals(400, assertThrows(BusinessException.class, () -> add("bad", null, "rtsp://ip")).getStatus());
        assertEquals(400, assertThrows(BusinessException.class, () -> add("nvr", "04", "three")).getStatus());
        assertEquals(row, service.list().single().block());
        var second = add("cam-04", null, "two");
        var third = add("cam-05", null, "three");
        assertEquals(3L, service.list().count().block());
        assertEquals(409, assertThrows(BusinessException.class, () -> service.save("cam-04",
            new VideoBinding("cam-04", "nvr", "03", "two", true, second.version())).block()).getStatus());
        assertEquals(409, assertThrows(BusinessException.class, () -> service.save("cam-04",
            new VideoBinding("cam-04", null, null, "three", true, second.version())).block()).getStatus());
        var direct = service.save("cam-03",
            new VideoBinding("cam-03", null, null, "one", true, row.version())).block();
        assertNull(direct.channelId());
        assertNull(service.list().filter(item -> item.deviceId().equals("cam-03")).single().block().parentId());
        assertEquals(409, assertThrows(BusinessException.class, () -> service.delete("cam-03", row.version()).block()).getStatus());
        assertEquals(409, assertThrows(BusinessException.class, () -> service.save("cam-03", disabled(row)).block()).getStatus());
        service.delete("cam-05", third.version()).block();
        assertEquals(2L, service.list().count().block());
    }

    @Test
    void remembersOriginalCameraSourceAtTheExactRevisionBoundaryAndAfterDeletion() {
        var first = add("cam", "03", "one");
        var second = service.save("cam", new VideoBinding("cam", "nvr", "04", "two", true, first.version())).block();
        assertNull(service.at("cam", first.version() - 1).block());
        assertEquals("one", service.at("cam", second.version() - 1).block().sourceId());
        assertEquals("two", service.at("cam", second.version()).block().sourceId());
        var off = service.save("cam", disabled(second)).block();
        service.delete("cam", off.version()).block();
        var replacement = add("cam", "03", "three");
        assertEquals("03", service.at("cam", first.version()).block().channelId());
        assertEquals("04", service.at("cam", second.version()).block().channelId());
        assertFalse(service.at("cam", off.version()).block().enabled());
        assertTrue(replacement.version() > off.version());
        assertEquals("three", service.at("cam", replacement.version()).block().sourceId());
    }

    @Test
    void ignoresNodeFailureAndParentOutageAndRestoresOnlyTheConfirmedLostChannel() {
        add("cam-03", "03", "one");
        add("cam-04", "04", "two");
        monitor.scan().block();
        verify(devices, times(2)).report(any(), eq("healthy"), isNull(), anyLong());
        when(media.ensure(anyString())).thenReturn(Mono.error(new IllegalStateException("ZLM unavailable")));
        monitor.scan().block();
        assertTrue(service.list().all(row -> row.state().equals("unknown")).block());
        when(media.ensure(anyString())).thenReturn(Mono.just(false));
        when(devices.isParentOnline(any())).thenReturn(Mono.just(false));
        monitor.scan().then(Mono.defer(monitor::scan)).block();
        verify(devices, never()).report(any(), eq("lost"), anyString(), anyLong());
        when(devices.isParentOnline(any())).thenReturn(Mono.just(true));
        monitor.scan().block();
        verify(devices, never()).report(any(), eq("lost"), anyString(), anyLong());
        monitor.scan().block();
        assertTrue(service.list().all(row -> row.state().equals("lost")).block());
        // Recreate the running entries from their durable last confirmed state.
        monitor.remove("cam-03");
        monitor.remove("cam-04");
        service.restore();
        monitor.scan().block();
        monitor.scan().block();
        verify(devices, times(2)).report(any(), eq("lost"), eq("videoLost"), anyLong());
        when(media.ensure("one")).thenReturn(Mono.just(true));
        monitor.scan().block();
        monitor.scan().block();
        verify(devices, times(1)).report(argThat(b -> b.deviceId().equals("cam-03")),
            eq("healthy"), eq("videoRestored"), anyLong());
        verify(devices, never()).report(argThat(b -> b.deviceId().equals("cam-04")),
            eq("healthy"), eq("videoRestored"), anyLong());
        assertEquals("lost", service.list().filter(row -> row.deviceId().equals("cam-04")).single().block().state());
    }

    @Test
    void oneViewerLeavingDoesNotStopTheOtherAndDisablingCancelsBothTheStreamAndLateResults() {
        var row = add("cam", null, "one");
        monitor.scan().block();
        var readers = TestPublisher.<DataBuffer>create();
        when(media.live("one")).thenReturn(readers.flux());
        var first = monitor.live("cam").subscribe();
        StepVerifier.create(monitor.live("cam"))
            .then(() -> {
                readers.assertSubscribers(2);
                first.dispose();
                readers.assertSubscribers(1);
                verify(media, never()).stop("one");
                when(devices.validate(any())).thenReturn(Mono.error(new BusinessException("设备已停用", 400)));
                service.save("cam", disabled(row)).block();
            })
            .verifyComplete();
        readers.assertNoSubscribers();
        monitor.scan().block();
        verify(media).stop("one");
        assertEquals("idle", service.list().single().block().state());
        StepVerifier.create(monitor.live("cam")).expectError(BusinessException.class).verify();
    }

    @Test
    void disabledBindingDoesNotClearALossAndReactivationRestoresOnlyAfterAHealthyProbe() {
        var camera = add("cam", null, "one");
        when(media.ensure("one")).thenReturn(Mono.just(false));
        monitor.scan().block();
        monitor.scan().block();
        var stopped = service.save("cam", disabled(camera)).block();
        verify(devices).report(any(), eq("lost"), eq("videoLost"), anyLong());
        verify(devices).report(any(), eq("idle"), isNull(), anyLong());
        verify(devices, never()).report(any(), anyString(), eq("videoRestored"), anyLong());
        service.save("cam", new VideoBinding("cam", null, null, "one", true, stopped.version())).block();
        when(media.ensure("one")).thenReturn(Mono.just(true));
        monitor.scan().block();
        verify(devices).report(any(), eq("healthy"), eq("videoRestored"), anyLong());
    }

    @Test
    void doesNotPublishAnInFlightSampleAfterUnbindOrPersistAFailedReport() {
        var row = add("cam", null, "one");
        when(devices.report(any(), anyString(), isNull(), anyLong()))
            .thenReturn(Mono.error(new IllegalStateException("not accepted"))).thenReturn(Mono.empty());
        monitor.scan().block();
        assertEquals("unknown", service.list().single().block().state());
        Sinks.One<Boolean> result = Sinks.one();
        when(media.ensure("one")).thenReturn(result.asMono());
        StepVerifier.create(monitor.scan())
            .then(() -> {
                service.delete("cam", row.version()).block();
                result.tryEmitValue(true);
            })
            .verifyComplete();
        verify(devices, times(1)).report(any(), eq("healthy"), isNull(), anyLong());
        verify(devices, times(1)).report(any(), eq("idle"), isNull(), anyLong());
        assertEquals(0L, service.list().count().block());
    }
}
