package org.jetlinks.community.media.gb;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class GbSipServerTest {
    private static final String HOST = "127.0.0.1";
    private static final String PLATFORM = "34020000002000000001";
    private static final String DOMAIN = "3402000000";
    private static final String NVR = "34020000001110000001";
    private static final String FIRST = "34020000001320000001";
    private static final String SECOND = "34020000001320000002";
    private static final String SECRET = "only-test";
    private static final String URI = "sip:" + PLATFORM + "@" + DOMAIN;
    private static final Charset GB = Charset.forName("GB2312");

    private final BlockingQueue<String> transitions = new LinkedBlockingQueue<>();
    private final BlockingQueue<List<GbSipServer.Item>> catalogs = new LinkedBlockingQueue<>();
    private GbSipServer server;
    private DatagramSocket device;
    private Mono<Void> catalogWork = Mono.empty();
    private int sequence;

    private void start(int timeout) throws Exception {
        start(timeout, 0);
    }

    private void start(int timeout, int port) throws Exception {
        start(timeout, port, 0);
    }

    private void start(int timeout, int port, int advertisedPort) throws Exception {
        GbSipServer.Config config = new GbSipServer.Config(HOST, port, PLATFORM, DOMAIN, HOST,
                                                            Map.of(NVR, SECRET), timeout, advertisedPort);
        assertFalse(config.toString().contains(SECRET));
        server = new GbSipServer(config, new GbSipServer.Listener() {
            public Mono<Void> online(String id) {
                return Mono.fromRunnable(() -> transitions.add("+" + id));
            }

            public Mono<Void> offline(String id) {
                return Mono.fromRunnable(() -> transitions.add("-" + id));
            }

            public Mono<Void> catalog(String id, List<GbSipServer.Item> items) {
                return Mono.fromRunnable(() -> catalogs.add(items)).then(catalogWork);
            }
        });
        server.start().block(Duration.ofSeconds(4));
        device = new DatagramSocket(new InetSocketAddress(HOST, 0));
        device.setSoTimeout(3000);
        device.connect(new InetSocketAddress(HOST, server.port()));
    }

    @AfterEach
    void close() {
        if (device != null) {
            device.close();
        }
        if (server != null) {
            server.stop().block(Duration.ofSeconds(3));
        }
    }

    @Test
    void pendingCatalogWorkDoesNotBlockAcksOrAStopAndImmediateRebind() throws Exception {
        catalogWork = Mono.never();
        start(30);
        int port = server.port();
        String sn = login();
        catalog(sn, 1, 1, item(FIRST, "前门", "ON", 0), 200);
        assertNotNull(catalogs.poll(1, TimeUnit.SECONDS));
        var play = server.invite(NVR, FIRST, HOST, 38000, "0123456789").toFuture();
        GbSipPacket invite = receive();
        send(response(invite, "200 OK"));
        assertEquals("ACK", receive().method());
        play.get(2, TimeUnit.SECONDS);
        server.stop().block(Duration.ofSeconds(2));
        assertEquals("BYE", receive().method());
        assertEquals("-" + NVR, transitions.poll(1, TimeUnit.SECONDS));
        device.close();
        start(30, port);
        login();
    }

    @Test
    void verifiesDigestRejectsReplayAndRequiresTheRegisteredSource() throws Exception {
        start(30);
        String challenge = challenge(600);
        send(register(600, authorization(challenge, "wrong", false)));
        assertStatus(401);
        challenge = challenge(600);
        byte[] proof = register(600, authorization(challenge, SECRET, true));
        send(proof);
        assertStatus(200);
        assertEquals("+" + NVR, transitions.poll(1, TimeUnit.SECONDS));
        assertEquals("MESSAGE", receive().method());
        send(proof);
        assertStatus(200);
        send(register(0, authorization(challenge, SECRET, true)));
        assertStatus(401);
        try (var stranger = new DatagramSocket(new InetSocketAddress(HOST, 0))) {
            stranger.setSoTimeout(2000);
            stranger.connect(device.getRemoteSocketAddress());
            byte[] bytes = request("MESSAGE", "", heartbeat());
            stranger.send(new DatagramPacket(bytes, bytes.length));
            assertEquals(403, receive(stranger).status());
        }
        send(request("MESSAGE", "", heartbeat()));
        assertStatus(200);
        challenge = challenge(0);
        send(register(0, authorization(challenge, SECRET, false)));
        assertStatus(200);
        assertEquals("-" + NVR, transitions.poll(1, TimeUnit.SECONDS));
        send(request("MESSAGE", "", heartbeat()));
        assertStatus(403);
        assertTrue(transitions.isEmpty());
    }

    @Test
    void catalogAdvertisesTheConfiguredExternalSipPort() throws Exception {
        start(30, 0, 65123);
        String nonce = challenge(600);
        send(register(600, authorization(nonce, SECRET, true)));
        assertStatus(200);
        GbSipPacket query = receive();
        serial(query);
        assertTrue(query.header("via").contains(HOST + ":65123;"));
        assertTrue(query.header("contact").contains("@" + HOST + ":65123>"));
    }

    @Test
    void mergesOnlyACompleteCatalogForTheQueriedDeviceAndSequence() throws Exception {
        start(30);
        String sn = login();
        String primary = item(FIRST, "一号机", "ON", 0);
        String secondary = item(SECOND, "二号机", "OFF", 0);
        String group = item("34020000002150000001", "一区", "ON", 1);
        catalog("99999999", 1, 1, primary, 200);
        catalog(sn, 3, 2, primary + group, 200);
        catalog(sn, 3, 2, primary + group, 200);
        assertTrue(catalogs.isEmpty());
        catalog(sn, 3, 1, secondary, 200);
        assertEquals(List.of(new GbSipServer.Item(FIRST, "一号机", true),
                             new GbSipServer.Item(SECOND, "二号机", false)), catalogs.poll(1, TimeUnit.SECONDS));
        catalog(sn, 3, 1, secondary, 200);
        server.query(NVR).block();
        String next = serial(receive());
        assertNotEquals(sn, next);
        catalog(next, 2, 1, primary, 200);
        catalog(next, 1, 1, secondary, 400);
        assertTrue(catalogs.isEmpty());
        server.query(NVR).block();
        catalog(serial(receive()), 1, 2, primary, 400);
        server.query(NVR).block();
        catalog(serial(receive()), 0, 0, "", 200);
        assertEquals(List.of(), catalogs.poll(1, TimeUnit.SECONDS));
        assertTrue(catalogs.isEmpty());
    }

    @Test
    void rejectsDoctypeAndMismatchedDeviceThenExpiresTheSilentDevice() throws Exception {
        start(2);
        login();
        String entity = "<!DOCTYPE Notify [<!ENTITY fake 'Keepalive'>]>";
        send(request("MESSAGE", "", entity + heartbeat().replace("Keepalive", "&fake;")));
        assertStatus(400);
        send(request("MESSAGE", "", heartbeat().replace("OK", "<n>".repeat(40) + "OK" + "</n>".repeat(40))));
        assertStatus(400);
        send(request("MESSAGE", "", heartbeat().replace(NVR, FIRST)));
        assertStatus(403);
        send(request("MESSAGE", "", heartbeat()));
        assertStatus(200);
        assertEquals("-" + NVR, transitions.poll(4, TimeUnit.SECONDS));
        assertThrows(IllegalStateException.class, () -> server.query(NVR).block());
        send(request("MESSAGE", "", heartbeat()));
        assertStatus(403);
    }

    @Test
    void inviteAckAndByeUseOneDialogAndTheAllocatedRtpEndpoint() throws Exception {
        start(30);
        login();
        var play = server.invite(NVR, FIRST, HOST, 38000, "0123456789").toFuture();
        GbSipPacket invite = receive();
        assertEquals("INVITE", invite.method());
        assertEquals(FIRST, GbSipPacket.user(invite.uri()));
        assertEquals(FIRST + ":0123456789," + PLATFORM + ":0", invite.header("subject"));
        String offer = new String(invite.body(), StandardCharsets.US_ASCII);
        assertTrue(offer.contains("m=video 38000 RTP/AVP 96\r\n"));
        assertTrue(offer.contains("a=rtpmap:96 PS/90000\r\ny=0123456789\r\n"));
        send(response(invite, "180 Ringing"));
        send(response(invite, "200 OK"));
        GbSipPacket ack = receive();
        assertEquals("ACK", ack.method());
        assertEquals(invite.header("call-id"), ack.header("call-id"));
        assertEquals("cam", GbSipPacket.tag(ack.header("to")));
        assertEquals(invite.header("cseq").replace("INVITE", "ACK"), ack.header("cseq"));
        play.get(2, TimeUnit.SECONDS);
        server.invite(NVR, FIRST, HOST, 38000, "0123456789").block();
        send(response(invite, "200 OK"));
        assertEquals("ACK", receive().method());
        server.bye(NVR, FIRST).block();
        GbSipPacket bye = receive();
        assertEquals("BYE", bye.method());
        assertEquals(ack.header("call-id"), bye.header("call-id"));
        assertEquals(ack.header("to"), bye.header("to"));
        assertEquals(ack.header("from"), bye.header("from"));
        server.bye(NVR, FIRST).block();
        var refused = server.invite(NVR, FIRST, HOST, 38002, "0123456789").toFuture();
        GbSipPacket second = receive();
        assertNotEquals(invite.header("call-id"), second.header("call-id"));
        send(response(second, "486 Busy Here"));
        assertEquals("ACK", receive().method());
        assertThrows(ExecutionException.class, () -> refused.get(2, TimeUnit.SECONDS));
    }

    private String login() throws Exception {
        String nonce = challenge(600);
        send(register(600, authorization(nonce, SECRET, true)));
        assertStatus(200);
        assertEquals("+" + NVR, transitions.poll(1, TimeUnit.SECONDS));
        return serial(receive());
    }

    private static String serial(GbSipPacket packet) {
        assertEquals("MESSAGE", packet.method());
        String xml = new String(packet.body(), GB);
        assertTrue(xml.contains("<CmdType>Catalog</CmdType>"));
        assertTrue(xml.contains("<DeviceID>" + NVR + "</DeviceID>"));
        var match = Pattern.compile("<SN>(\\d+)</SN>").matcher(xml);
        assertTrue(match.find());
        return match.group(1);
    }

    private String challenge(int expires) throws Exception {
        send(register(expires, ""));
        GbSipPacket response = receive();
        assertEquals(401, response.status());
        var matcher = Pattern.compile("nonce=\"([^\"]+)\"").matcher(response.header("www-authenticate"));
        assertTrue(matcher.find());
        return matcher.group(1);
    }

    private static String md5(String text) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(text.getBytes(StandardCharsets.UTF_8)));
    }

    private static String authorization(String nonce, String password, boolean qop) throws Exception {
        String ha1 = md5(NVR + ":" + DOMAIN + ":" + password);
        String ha2 = md5("REGISTER:" + URI);
        String proof = md5(ha1 + ":" + nonce + (qop ? ":00000001:client:auth:" : ":") + ha2);
        return "Authorization: Digest username=\"" + NVR + "\", realm=\"" + DOMAIN + "\", nonce=\"" + nonce
            + "\", uri=\"" + URI + "\", response=\"" + proof + "\""
            + (qop ? ", qop=auth, nc=00000001, cnonce=\"client\"" : "") + "\r\n";
    }

    private byte[] register(int expires, String auth) {
        return request("REGISTER", "Contact: <sip:" + NVR + "@" + HOST + ":" + device.getLocalPort()
            + ">\r\nExpires: " + expires + "\r\n" + auth, "");
    }

    private static String heartbeat() {
        return "<Notify><CmdType>Keepalive</CmdType><SN>1</SN><DeviceID>" + NVR
            + "</DeviceID><Status>OK</Status></Notify>";
    }

    private static String item(String id, String name, String status, int parental) {
        return "<Item><DeviceID>" + id + "</DeviceID><Name>" + name + "</Name><Parental>" + parental
            + "</Parental><Status>" + status + "</Status></Item>";
    }

    private void catalog(String sn, int total, int num, String items, int status) throws Exception {
        String xml = "<?xml version=\"1.0\" encoding=\"GB2312\"?>\r\n<Response><CmdType>Catalog</CmdType><SN>"
            + sn + "</SN><DeviceID>" + NVR + "</DeviceID><SumNum>" + total + "</SumNum><DeviceList Num=\""
            + num + "\">" + items + "</DeviceList></Response>";
        send(request("MESSAGE", "Content-Type: Application/MANSCDP+xml\r\n", xml));
        assertStatus(status);
    }

    private byte[] request(String method, String extra, String body) {
        String target = method.equals("REGISTER") ? NVR : PLATFORM;
        return (method + " " + URI + " SIP/2.0\r\nVia: SIP/2.0/UDP " + HOST + ":" + device.getLocalPort()
            + ";rport;branch=z9hG4bKtest\r\nFrom: <sip:" + NVR + "@" + DOMAIN + ">;tag=nvr\r\n"
            + "To: <sip:" + target + "@" + DOMAIN + ">\r\nCall-ID: local-test\r\nCSeq: " + (++sequence) + " " + method
            + "\r\n" + extra + "Content-Length: " + body.getBytes(GB).length + "\r\n\r\n" + body).getBytes(GB);
    }

    private static byte[] response(GbSipPacket request, String status) {
        String body = status.startsWith("200") ? "v=0\r\nm=video 50000 RTP/AVP 96\r\na=sendonly\r\n" : "";
        return ("SIP/2.0 " + status + "\r\nVia: " + request.header("via") + "\r\nFrom: " + request.header("from")
            + "\r\nTo: " + request.header("to") + ";tag=cam\r\nCall-ID: " + request.header("call-id")
            + "\r\nCSeq: " + request.header("cseq") + "\r\nContent-Length: " + body.length() + "\r\n\r\n" + body)
            .getBytes(StandardCharsets.US_ASCII);
    }

    private void send(byte[] bytes) throws IOException {
        device.send(new DatagramPacket(bytes, bytes.length));
    }

    private void assertStatus(int status) throws IOException {
        assertEquals(status, receive().status());
    }

    private GbSipPacket receive() throws IOException {
        return receive(device);
    }

    private static GbSipPacket receive(DatagramSocket socket) throws IOException {
        DatagramPacket packet = new DatagramPacket(new byte[65535], 65535);
        socket.receive(packet);
        return GbSipPacket.parse(Arrays.copyOf(packet.getData(), packet.getLength()));
    }
}
