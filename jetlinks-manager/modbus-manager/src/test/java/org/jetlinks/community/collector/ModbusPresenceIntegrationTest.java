package org.jetlinks.community.collector;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.Unpooled;
import org.jetlinks.community.collector.device.CollectorDeviceAdapter;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusChannel;
import org.jetlinks.community.collector.modbus.ModbusCollector;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.server.session.DeviceSession;
import org.jetlinks.core.message.codec.EncodedMessage;
import org.jetlinks.supports.device.session.LocalDeviceSessionManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ModbusPresenceIntegrationTest {
    enum Reply { GOOD, EXCEPTION, DISCONNECT }

    @Test
    @Timeout(20)
    void realTcpResponsesDriveSessionExceptionDisconnectAndRecovery() throws Exception {
        var manager = LocalDeviceSessionManager.create();
        var registry = mock(DeviceRegistry.class);
        var operator = mock(DeviceOperator.class);
        when(operator.getDeviceId()).thenReturn("meter");
        when(operator.online(anyString(), nullable(String.class), anyLong())).thenReturn(Mono.just(true));
        when(operator.offline()).thenReturn(Mono.just(true));
        when(registry.getDevice("meter")).thenReturn(Mono.just(operator));
        var adapter = mock(CollectorDeviceAdapter.class);
        when(adapter.report(any(), any(), anyMap(), anyList())).thenAnswer(call -> Mono.just(call.<List<PointReading>>getArgument(3)));
        var runtime = new CollectorRuntime(adapter, new CollectorRegistry(new ObjectMapper(), List.of()),
                                           new CollectorPresence(manager, registry), true);
        AtomicReference<Reply> reply = new AtomicReference<>(Reply.GOOD);
        try (ServerSocket server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress())) {
            Thread simulator = new Thread(() -> serve(server, reply), "modbus-test-simulator");
            simulator.setDaemon(true);
            simulator.start();
            var point = new ModbusPoint("p", "p", "HoldingRegisters", 0, 1, "int16", "BIG", "BIG",
                false, null, BigDecimal.ONE, null, null, null, null, null, null);
            var unit = new ModbusCollector("unit", "unit", 1, "meter", 100, List.of(point));
            var channel = new ModbusChannel("test", "test", "127.0.0.1", server.getLocalPort(), 300, 1, 0,
                                            true, 1, List.of(unit));
            runtime.install(channel);
            await(runtime, "online");
            awaitSession(manager, true);
            var payload = Unpooled.buffer().writeByte(1);
            var session = manager.getSession("meter").block(Duration.ofSeconds(3));
            assertThrows(RuntimeException.class, () -> session.send(EncodedMessage.simple(payload)).block());
            assertEquals(0, payload.refCnt());

            reply.set(Reply.EXCEPTION);
            var abnormal = await(runtime, "communicationError");
            assertTrue(abnormal.error().contains("exception=2"));
            assertTrue(manager.isAlive("meter").block(Duration.ofSeconds(3)));

            reply.set(Reply.DISCONNECT);
            await(runtime, "offline");
            awaitSession(manager, false);
            // Session membership is updated before the asynchronous device-state callback completes.
            verify(operator, timeout(3000).atLeastOnce()).offline();

            reply.set(Reply.GOOD);
            await(runtime, "online");
            awaitSession(manager, true);
            verify(operator, timeout(3000).atLeast(2)).online(anyString(), nullable(String.class), anyLong());
            runtime.remove("test");
            awaitSession(manager, false);
            assertTrue(runtime.health("meter").isEmpty());
        } finally {
            runtime.shutdown();
        }
    }

    @Test
    void neverReplacesOrRemovesAnExistingNonCollectorSession() {
        var manager = LocalDeviceSessionManager.create();
        var operator = mock(DeviceOperator.class);
        var foreign = mock(DeviceSession.class);
        var registry = mock(DeviceRegistry.class);
        when(operator.online(anyString(), nullable(String.class), anyLong())).thenReturn(Mono.just(true));
        when(operator.offline()).thenReturn(Mono.just(true));
        when(foreign.getOperator()).thenReturn(operator);
        when(foreign.getDeviceId()).thenReturn("meter");
        when(foreign.getId()).thenReturn("foreign");
        when(foreign.isAlive()).thenReturn(true);
        when(foreign.isAliveAsync()).thenReturn(Mono.just(true));
        manager.compute("meter", Mono.just(foreign), null).block(Duration.ofSeconds(3));
        var presence = new CollectorPresence(manager, registry);
        presence.synchronize("meter", () -> true).block(Duration.ofSeconds(3));
        assertSame(foreign, manager.getSession("meter").block(Duration.ofSeconds(3)));
        presence.synchronize("meter", () -> false).block(Duration.ofSeconds(3));
        assertSame(foreign, manager.getSession("meter").block(Duration.ofSeconds(3)));
        manager.remove("meter", true).block(Duration.ofSeconds(3));
    }

    private static CollectorRuntime.DeviceHealth await(CollectorRuntime runtime, String state) {
        return Flux.interval(Duration.ZERO, Duration.ofMillis(20))
            .mapNotNull(tick -> runtime.health("meter").filter(health -> state.equals(health.state())).orElse(null))
            .next().block(Duration.ofSeconds(5));
    }

    private static void awaitSession(LocalDeviceSessionManager manager, boolean alive) {
        Boolean result = Flux.interval(Duration.ZERO, Duration.ofMillis(20))
            .concatMap(tick -> manager.isAlive("meter"))
            .filter(value -> value == alive).next().block(Duration.ofSeconds(5));
        assertEquals(alive, result);
    }

    private static void serve(ServerSocket server, AtomicReference<Reply> reply) {
        while (!server.isClosed()) {
            try (Socket socket = server.accept()) {
                var in = new DataInputStream(socket.getInputStream());
                var out = new DataOutputStream(socket.getOutputStream());
                while (!socket.isClosed()) {
                    int transaction = in.readUnsignedShort();
                    byte[] request = in.readNBytes(10);
                    if (request.length != 10 || reply.get() == Reply.DISCONNECT) break;
                    out.writeShort(transaction);
                    if (reply.get() == Reply.EXCEPTION) {
                        out.write(new byte[] {0, 0, 0, 3, 1, (byte) 0x83, 2});
                    } else {
                        out.write(new byte[] {0, 0, 0, 5, 1, 3, 2, 0, 42});
                    }
                    out.flush();
                }
            } catch (Exception ignored) {
                // Closing the client socket is part of the disconnection test.
            }
        }
    }
}
