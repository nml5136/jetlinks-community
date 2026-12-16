package org.jetlinks.community.collector.modbus.protocol;

import org.jetlinks.community.collector.modbus.ModbusChannel;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ProtocolException;
import java.net.Socket;
import java.nio.ByteBuffer;

/** 一个 TCP 连接同时只允许一笔事务，功能码由只读区域决定。 */
final class ModbusProtocol implements AutoCloseable {
    enum Area {
        Coils(1, true),
        DiscreteInputs(2, true),
        HoldingRegisters(3, false),
        InputRegisters(4, false);

        final int function;
        final boolean bits;

        Area(int function, boolean bits) {
            this.function = function;
            this.bits = bits;
        }

        int maxRead() {
            return bits ? 2000 : 125;
        }

        int bytes(int quantity) {
            return bits ? (quantity + 7) / 8 : quantity * 2;
        }
    }

    static final class SlaveException extends IOException {
        SlaveException(int unit, int function, int code) {
            super("Modbus unit=" + unit + ", function=" + function + ", exception=" + code);
        }
    }

    private final Socket socket = new Socket();
    private DataInputStream input;
    private int transaction;

    byte[] read(ModbusChannel config, int unit, ModbusBlock block) throws IOException {
        if (input == null) {
            socket.connect(new InetSocketAddress(config.host(), config.port()), config.requestTimeout());
            socket.setTcpNoDelay(true);
            socket.setKeepAlive(true);
            socket.setSoTimeout(config.requestTimeout());
            input = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        }
        int id = ++transaction & 0xffff;
        int function = block.area().function;
        byte[] request = ByteBuffer.allocate(12)
                                   .putShort((short) id)
                                   .putShort((short) 0)
                                   .putShort((short) 6)
                                   .put((byte) unit)
                                   .put((byte) function)
                                   .putShort((short) block.start())
                                   .putShort((short) block.count())
                                   .array();
        socket.getOutputStream().write(request);
        if (input.readUnsignedShort() != id || input.readUnsignedShort() != 0) {
            throw new ProtocolException("Modbus 事务号或协议标识不匹配");
        }
        // MBAP length 包含 unit、功能码及字节数（异常回复只包含 unit、功能码和异常码）。
        int size = block.area().bytes(block.count());
        int length = input.readUnsignedShort();
        if ((length != 3 && length != size + 3) || input.readUnsignedByte() != unit) {
            throw new ProtocolException("Modbus 帧长度或从站地址不匹配");
        }
        int reply = input.readUnsignedByte();
        if (reply == (function | 0x80) && length == 3) {
            throw new SlaveException(unit, function, input.readUnsignedByte());
        }
        if (reply != function || length != size + 3 || input.readUnsignedByte() != size) {
            throw new ProtocolException("Modbus 功能码或数据字节数不匹配");
        }
        byte[] data = new byte[size];
        input.readFully(data);
        return data;
    }

    boolean connected() {
        return socket.isConnected();
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // 连接已移出池，永不复用。
        }
    }
}
