package org.jetlinks.community.collector;

import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.collector.device.CollectorDeviceAdapter;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusChannel;
import org.jetlinks.community.collector.modbus.ModbusCollector;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Mono;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ModbusRuntimeTest {
    private static final Duration WAIT = Duration.ofSeconds(4);
    private final CollectorDeviceAdapter devices = mock(CollectorDeviceAdapter.class);
    private final CollectorPresence presence = mock(CollectorPresence.class);
    private final CollectorRuntime runtime = new CollectorRuntime(devices,
        new CollectorRegistry(new com.fasterxml.jackson.databind.ObjectMapper(), List.of()), presence, true);

    private ModbusPoint point(String id, int address, Integer period) {
        return new ModbusPoint(id, id, "HoldingRegisters", address, 1, "int16", "BIG", "BIG",
                               false, null, BigDecimal.ONE, null, null, null, null, null, period);
    }

    private ModbusChannel channel(int port, boolean enabled, long version) {
        var unit = new ModbusCollector("c", "unit", 9, null, 100,
                                      List.of(point("first", 0, null), point("manual", 1, 0)));
        return new ModbusChannel("a", "test", "127.0.0.1", port, 3000, 1, 0, enabled, version, List.of(unit));
    }

    private Socket accept(ServerSocket server, String expected) throws Exception {
        Socket socket = server.accept();
        socket.setSoTimeout(3000);
        DataInputStream input = new DataInputStream(socket.getInputStream());
        int id = input.readUnsignedShort();
        assertEquals(expected, HexFormat.of().formatHex(input.readNBytes(10)));
        DataOutputStream out = new DataOutputStream(socket.getOutputStream());
        out.writeShort(id);
        out.write(HexFormat.of().parseHex("0000000509030200fd"));
        out.flush();
        return socket;
    }

    @Test
    @Timeout(10)
    void disabledChannelSupportsManualReadsAndReconfigurationCancelsInFlightPublication() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(3000);
            ModbusChannel manual = channel(server.getLocalPort(), false, 1);
            runtime.install(manual);
            assertThrows(BusinessException.class, () -> runtime.trial(manual, "c", List.of("invalid")).blockFirst());
            var result = runtime.trial(manual, "c", List.of("manual")).single().toFuture();
            try (var socket = accept(server, "00000006090300010001")) {
                assertEquals(253, result.get(WAIT.toMillis(), TimeUnit.MILLISECONDS).value());
                assertEquals(-1, socket.getInputStream().read());
            }
            verifyNoInteractions(devices);
            assertEquals(0L, runtime.diagnostics("a", null).count().block(WAIT));

            CompletableFuture<Void> publishing = new CompletableFuture<>();
            CompletableFuture<Void> cancelled = new CompletableFuture<>();
            when(devices.report(any(), any(), anyMap(), anyList())).thenReturn(Mono.<List<PointReading>>never()
                .doOnSubscribe(subscription -> publishing.complete(null))
                .doOnCancel(() -> cancelled.complete(null)));
            var active = channel(server.getLocalPort(), true, 2);
            runtime.install(active);
            try (var socket = accept(server, "00000006090300000001")) {
                publishing.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                runtime.install(active);
                assertFalse(cancelled.isDone());
                runtime.install(manual.withVersion(3));
                cancelled.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                assertEquals(-1, socket.getInputStream().read());
            }
            verify(devices, times(1)).report(any(), any(), anyMap(), anyList());
            assertThrows(BusinessException.class, () -> runtime.trial(active, "c", List.of()).blockFirst());
        } finally {
            runtime.shutdown();
        }
    }
}
