package org.jetlinks.community.media.onvif;

import io.netty.util.NetUtil;
import org.w3c.dom.Element;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.jetlinks.community.media.onvif.OnvifXml.*;

/** ONVIF Core §7.3.3. Only a one-shot probe is sent. No listener survives cancellation or timeout. */
final class OnvifDiscovery {
    private static final String DISCOVERY = "http://schemas.xmlsoap.org/ws/2005/04/discovery";
    private static final int LIMIT = 256;

    private OnvifDiscovery() {
    }

    static Mono<List<String>> discover(String localIp) {
        return probe(localIp, new InetSocketAddress("239.255.255.250", 3702), Duration.ofSeconds(3));
    }

    // Package-visible destination lets transport tests use a loopback peer without multicast.
    static Mono<List<String>> probe(String localIp, InetSocketAddress destination, Duration timeout) {
        return Mono.using(() -> open(localIp), socket ->
                Mono.fromCallable(() -> exchange(socket, destination, timeout)), MulticastSocket::close)
            .subscribeOn(Schedulers.boundedElastic())
            .onErrorMap(IOException.class, e -> new IllegalStateException("ONVIF 发现失败，请检查指定网卡和组播设置"));
    }

    private static MulticastSocket open(String ip) throws IOException {
        if (ip == null || !NetUtil.isValidIpV4Address(ip)) {
            throw new IllegalArgumentException("请指定本站 IPv4 网卡地址");
        }
        InetAddress local = InetAddress.getByName(ip);
        NetworkInterface network = NetworkInterface.getByInetAddress(local);
        if (network == null || !network.isUp()) {
            throw new IllegalArgumentException("本站网卡不可用");
        }
        return new MulticastSocket(new InetSocketAddress(local, 0));
    }

    private static List<String> exchange(MulticastSocket socket, InetSocketAddress destination,
                                         Duration timeout) throws IOException {
        InetAddress local = socket.getLocalAddress();
        NetworkInterface network = NetworkInterface.getByInetAddress(local);
        socket.setNetworkInterface(network);
        socket.setTimeToLive(1);
        String id = "urn:uuid:" + UUID.randomUUID();
        byte[] probe = """
            <s:Envelope xmlns:s="%s" xmlns:a="http://schemas.xmlsoap.org/ws/2004/08/addressing"
                        xmlns:d="%s" xmlns:tds="%s">
              <s:Header><a:MessageID>%s</a:MessageID>
                <a:To s:mustUnderstand="true">urn:schemas-xmlsoap-org:ws:2005:04:discovery</a:To>
                <a:Action s:mustUnderstand="true">%s/Probe</a:Action>
              </s:Header>
              <s:Body><d:Probe><d:Types>tds:Device</d:Types></d:Probe></s:Body>
            </s:Envelope>
            """.formatted(SOAP, DISCOVERY, DEVICE, id, DISCOVERY).getBytes(UTF_8);
        socket.send(new DatagramPacket(probe, probe.length, destination));
        long deadline = System.nanoTime() + timeout.toNanos();
        Set<String> addresses = new LinkedHashSet<>();
        byte[] bytes = new byte[65507];
        for (int i = 0; i < LIMIT && addresses.size() < LIMIT; i++) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                break;
            }
            socket.setSoTimeout(1 + (int) TimeUnit.NANOSECONDS.toMillis(remaining));
            DatagramPacket reply = new DatagramPacket(bytes, bytes.length);
            try {
                socket.receive(reply);
            } catch (SocketTimeoutException done) {
                break;
            }
            if (sameSubnet(network, local, reply.getAddress())) {
                collect(addresses, Arrays.copyOf(bytes, reply.getLength()), id, reply.getAddress().getHostAddress());
            }
        }
        return List.copyOf(addresses);
    }

    private static boolean sameSubnet(NetworkInterface network, InetAddress local, InetAddress sender) {
        int prefix = network.getInterfaceAddresses().stream()
            .filter(item -> local.equals(item.getAddress()))
            .mapToInt(item -> item.getNetworkPrefixLength()).findFirst().orElse(-1);
        if (prefix < 0 || prefix > 32 || sender.getAddress().length != 4) {
            return false;
        }
        byte[] a = local.getAddress();
        byte[] b = sender.getAddress();
        for (int bit = 0; bit < prefix; bit++) {
            if (((a[bit / 8] ^ b[bit / 8]) & (128 >> (bit % 8))) != 0) {
                return false;
            }
        }
        return true;
    }

    private static void collect(Set<String> results, byte[] bytes, String id, String sender) {
        Element root;
        try {
            root = envelope(bytes);
        } catch (IllegalStateException malformed) {
            return;
        }
        if (!id.equals(text(child(root, "Header"), "RelatesTo"))) {
            return;
        }
        Element matches = child(child(root, "Body"), "ProbeMatches");
        for (Element match : children(matches, "ProbeMatch")) {
            for (String address : text(match, "XAddrs").split("\\s+")) {
                try {
                    if (sender.equals(OnvifClient.service(address).getHost())) {
                        results.add(address);
                        if (results.size() >= LIMIT) {
                            return;
                        }
                    }
                } catch (IllegalArgumentException ignored) {
                    // An invalid address must not discard other valid replies in the same datagram.
                }
            }
        }
    }
}
