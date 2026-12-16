package org.jetlinks.community.collector.modbus.protocol;

import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusChannel;
import org.jetlinks.community.collector.modbus.ModbusCollector;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ModbusTcpChannelTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final String HOLDING = "HoldingRegisters";
    private static final ModbusPoint POINT = point(HOLDING, 0, 1, "int16");
    private static final ModbusCollector UNIT = new ModbusCollector("c", "test", 9, null, 1000, List.of(POINT));

    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final List<Future<?>> scripts = new ArrayList<>();
    private ServerSocket server;
    private ModbusTcpChannel channel;

    @BeforeEach
    void setup() throws IOException {
        server = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(4000);
        open(2500, 1, 0);
    }

    private void open(int timeout, int concurrency, int delay) {
        if (channel != null) {
            channel.close();
        }
        channel = new ModbusTcpChannel(new ModbusChannel("id", "test", "127.0.0.1", server.getLocalPort(),
            timeout, concurrency, delay, true, 1, List.of(UNIT)));
    }

    @AfterEach
    void close() throws Exception {
        channel.close();
        executor.shutdown();
        try {
            for (Future<?> script : scripts) {
                script.get(5, TimeUnit.SECONDS);
            }
        } finally {
            server.close();
        }
    }

    private static ModbusPoint point(String area, int address, int quantity, String type) {
        return new ModbusPoint(area + address, "p", area, address, quantity, type, "BIG", "BIG",
                               false, null, BigDecimal.ONE, null, null, null, null, null, null);
    }

    private static int request(Socket socket, String expected) throws IOException {
        socket.setSoTimeout(4000);
        DataInputStream in = new DataInputStream(socket.getInputStream());
        int tx = in.readUnsignedShort();
        assertEquals(0, in.readUnsignedShort());
        assertEquals(6, in.readUnsignedShort());
        assertEquals(expected, HEX.formatHex(in.readNBytes(6)));
        return tx;
    }

    private static void respond(Socket socket, int tx, String reply) throws IOException {
        DataOutputStream out = new DataOutputStream(socket.getOutputStream());
        byte[] data = HEX.parseHex(reply);
        out.writeShort(tx);
        out.writeShort(0);
        out.writeShort(data.length);
        out.flush();
        out.write(data);
    }

    // 每个脚本占用一条真实 TCP 连接，成对输入请求和应答（含从站号）。
    private void serve(String... frames) {
        scripts.add(executor.submit(() -> {
            try (Socket socket = server.accept()) {
                int lastId = -1;
                for (int i = 0; i < frames.length; i += 2) {
                    int id = request(socket, frames[i]);
                    assertNotEquals(lastId, id);
                    lastId = id;
                    switch (frames[i + 1]) {
                        case "timeout" -> assertEquals(-1, socket.getInputStream().read());
                        case "bad-id" -> respond(socket, id + 1, "0903020001");
                        default -> respond(socket, id, frames[i + 1]);
                    }
                }
            }
            return null;
        }));
    }

    private List<PointReading> read(ModbusPoint... points) {
        return channel.read(UNIT, List.of(points)).collectList().block(WAIT);
    }

    @Test
    void packedBitsAndMixedAreas() {
        serve("09010003000a", "0901025503", "090200030001", "09020100",
              "090300000001", "09030200fd", "090400000001", "090402ffff");
        ModbusPoint scaled = new ModbusPoint("temperature", "温度", HOLDING, 0, 1, "int16", "BIG", "BIG",
            false, null, new BigDecimal("0.1"), 1, null, null, "℃", null, null);
        List<PointReading> values = read(scaled, point("Coils", 4, 9, "bits"), point("Coils", 3, 1, "bits"),
                                          point("DiscreteInputs", 3, 1, "bits"), point("InputRegisters", 0, 1, "int16"));
        assertEquals(List.of(1, "010101011", 0, new BigDecimal("25.3"), -1),
                     values.stream().map(PointReading::value).toList());
        assertEquals("aa01", values.get(1).raw());
        assertEquals("00fd", values.get(3).raw());
        assertTrue(values.stream().allMatch(r -> r.timestamp() > 0 && r.quality().equals("GOOD")));
    }

    @Test
    void mergesOverlapsButSplitsGapsAndRequestLimit() {
        serve("09030000007d", "0903fa" + "00".repeat(248) + "ff01",
              "0903007d0001", "0903020002", "0903ffff0001", "0903020003");
        List<PointReading> values = read(point(HOLDING, 125, 1, "int16"), point(HOLDING, 0, 125, "hex"),
            point(HOLDING, 124, 1, "int8"), point(HOLDING, 65535, 1, "int16"));
        assertEquals(500, values.get(0).raw().length());
        assertEquals(List.of(1, 2, 3), values.subList(1, 4).stream().map(PointReading::value).toList());
    }

    @Test
    void canStopAtOneBlockAndSubscribeToSamePlanAgain() {
        serve("090300000001", "0903020001", "090300000001", "0903020002", "090300030001", "0903020003");
        Flux<List<PointReading>> plan = channel.readBlocks(UNIT, List.of(POINT, point(HOLDING, 3, 1, "int16")));
        StepVerifier.create(plan.take(1))
                    .assertNext(frame -> assertEquals(1, frame.get(0).value()))
                    .expectComplete().verify(WAIT);
        StepVerifier.create(plan, 0)
                    .thenRequest(1)
                    .assertNext(frame -> assertEquals(2, frame.get(0).value()))
                    .thenRequest(1)
                    .assertNext(frame -> assertEquals(3, frame.get(0).value()))
                    .expectComplete().verify(WAIT);
    }

    @Test
    void decodeOrSlaveFailuresDoNotDiscardOtherReadings() {
        serve("090300000005", "09030a7fc00000006900000007", "090300060001", "098302",
              "090300080001", "0903020002");
        ModbusPoint limited = new ModbusPoint("p", "p", HOLDING, 2, 1, "int16", "BIG", "BIG", false,
            null, new BigDecimal("0.01"), 0, BigDecimal.ZERO, BigDecimal.ONE, null, null, null);
        List<PointReading> values = read(point(HOLDING, 0, 2, "ieee754_float"), limited,
            point(HOLDING, 3, 2, "int32"), point(HOLDING, 6, 1, "int16"), point(HOLDING, 8, 1, "int16"));
        assertEquals(List.of("DECODE_ERROR", "OUT_OF_RANGE", "GOOD", "PROTOCOL_ERROR", "GOOD"),
                     values.stream().map(PointReading::quality).toList());
        assertEquals("7fc00000", values.get(0).raw());
        assertEquals("0069", values.get(1).raw());
        assertNull(values.get(0).value());
        assertNull(values.get(1).value());
        assertEquals(7, values.get(2).value());
        assertTrue(values.get(3).error().contains("exception=2"));
        assertNull(values.get(3).value());
        assertEquals(2, values.get(4).value());
    }

    @Test
    void mismatchedFramesForceNewConnections() {
        for (String bad : List.of("bad-id", "09030200", "0a03020001", "0904020001", "0903010001", "09830201")) {
            serve("090300000001", bad);
            PointReading reading = read(POINT).get(0);
            assertEquals("DECODE_ERROR", reading.quality(), reading::error);
            assertNull(reading.value());
        }
        serve("090300000001", "0903020007");
        assertEquals(7, read(POINT).get(0).value());
    }

    @Test
    void timeoutAndReconnect() {
        open(500, 1, 0);
        serve("090300000001", "timeout");
        serve("090300000001", "0903020008");
        PointReading reading = read(POINT).get(0);
        assertEquals("TIMEOUT", reading.quality());
        assertNull(reading.value());
        assertEquals(8, read(POINT).get(0).value());
    }

    @Test
    void reconnectBackoffSuppressesNewAttempts() {
        open(2500, 1, 60000);
        serve("090300000001", "bad-id");
        assertEquals("DECODE_ERROR", read(POINT).get(0).quality());
        PointReading blocked = read(POINT).get(0);
        assertEquals("IO_ERROR", blocked.quality());
        assertTrue(blocked.error().contains("退避"));
    }

    @Test
    void timedOutSlaveDoesNotBlockOtherUnitsOnTheSameGateway() {
        open(500, 1, 60000);
        serve("090300000001", "timeout");
        serve("0a0300000001", "0a0302000a");
        assertEquals("TIMEOUT", read(POINT).get(0).quality());
        assertTrue(read(POINT).get(0).error().contains("退避"));
        ModbusCollector other = new ModbusCollector("other", "other", 10, null, 1000, List.of(POINT));
        assertEquals(10, channel.read(other, other.points()).single().block(WAIT).value());
    }

    @Test
    void unreachableGatewayBacksOffAllNewConnections() throws IOException {
        open(2500, 1, 60000);
        server.close();
        assertEquals("IO_ERROR", read(POINT).get(0).quality());
        ModbusCollector other = new ModbusCollector("other", "other", 10, null, 1000, List.of(POINT));
        PointReading blocked = channel.read(other, other.points()).single().block(WAIT);
        assertEquals("IO_ERROR", blocked.quality());
        assertTrue(blocked.error().contains("通道重连退避"));
    }

    private CompletableFuture<PointReading> startRead() {
        return channel.read(UNIT, List.of(POINT)).single().toFuture();
    }

    @Test
    void cancellingActiveReadFreesOnlyItsConnectionAndQueuedReadContinues() throws Exception {
        CompletableFuture<PointReading> first = startRead();
        try (Socket socket = server.accept()) {
            request(socket, "090300000001");
            CompletableFuture<PointReading> queued = startRead();
            CompletableFuture<PointReading> cancelled = startRead();
            assertEquals("IO_ERROR", startRead().get(1, TimeUnit.SECONDS).quality());
            assertTrue(cancelled.cancel(true));
            assertTrue(first.cancel(true));
            assertEquals(-1, socket.getInputStream().read());
            serve("090300000001", "0903020005");
            assertEquals(5, queued.get(3, TimeUnit.SECONDS).value());
        }
    }

    @Test
    void independentRequestsCanUseTwoConnectionsAndCloseInterruptsActiveRead() throws Exception {
        open(2500, 2, 0);
        CompletableFuture<PointReading> first = startRead();
        try (Socket slow = server.accept()) {
            request(slow, "090300000001");
            serve("090300000001", "0903020009");
            assertEquals(9, read(POINT).get(0).value());
            assertFalse(first.isDone());
            channel.close();
            assertEquals(-1, slow.getInputStream().read());
            assertEquals("IO_ERROR", first.get(1, TimeUnit.SECONDS).quality());
            assertEquals("IO_ERROR", read(POINT).get(0).quality());
        }
    }
}
