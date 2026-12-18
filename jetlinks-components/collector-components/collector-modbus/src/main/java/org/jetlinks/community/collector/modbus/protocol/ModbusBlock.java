package org.jetlinks.community.collector.modbus.protocol;

import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.modbus.ModbusPoint;
import org.jetlinks.community.collector.modbus.protocol.ModbusProtocol.Area;

import java.io.EOFException;
import java.net.ProtocolException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeoutException;

/** 同一采集器的一帧读取。相邻或重叠的区域可合并，不能跨越未映射的地址。 */
record ModbusBlock(Area area, int start, int count, List<ModbusPointCodec> fields) {

    static List<ModbusBlock> plan(List<ModbusPoint> points) {
        List<ModbusPointCodec> sorted = points
            .stream()
            .map(ModbusPointCodec::of)
            .sorted(Comparator.comparing(ModbusPointCodec::area)
                              .thenComparingInt(codec -> codec.point().address()))
            .toList();
        List<ModbusBlock> blocks = new ArrayList<>();
        for (int i = 0; i < sorted.size();) {
            ModbusPointCodec first = sorted.get(i);
            int start = first.point().address();
            int end = start + first.point().quantity();
            int j = i + 1;
            while (j < sorted.size() && sorted.get(j).area() == first.area()) {
                ModbusPoint next = sorted.get(j).point();
                int limit = Math.max(end, next.address() + next.quantity());
                if (next.address() > end || limit - start > first.area().maxRead()) {
                    break;
                }
                end = limit;
                j++;
            }
            blocks.add(new ModbusBlock(first.area(), start, end - start, sorted.subList(i, j)));
            i = j;
        }
        return blocks;
    }

    List<PointReading> decode(byte[] data) {
        long time = System.currentTimeMillis();
        return fields.stream().map(codec -> codec.decode(data, start, time)).toList();
    }

    List<PointReading> failure(Throwable error) {
        long time = System.currentTimeMillis();
        boolean timeout = error instanceof TimeoutException || error instanceof SocketTimeoutException;
        String quality = timeout ? "TIMEOUT" : error instanceof ModbusProtocol.SlaveException ? "PROTOCOL_ERROR"
            : error instanceof ProtocolException ? "DECODE_ERROR" : "IO_ERROR";
        String message = timeout ? "Modbus 响应超时（含排队）" : error.getMessage();
        if (message == null || message.isBlank()) {
            message = error instanceof EOFException ? "Modbus 从站提前关闭连接" : "Modbus 连接异常";
        }
        List<PointReading> readings = new ArrayList<>(fields.size());
        for (ModbusPointCodec field : fields) {
            readings.add(new PointReading(field.point().id(), null, null, time, quality, message));
        }
        return readings;
    }
}
