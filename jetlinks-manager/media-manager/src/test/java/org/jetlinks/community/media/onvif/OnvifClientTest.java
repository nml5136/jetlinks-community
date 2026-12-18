package org.jetlinks.community.media.onvif;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.jetlinks.community.media.onvif.OnvifXml.*;
import static org.junit.jupiter.api.Assertions.*;

class OnvifClientTest {

    private static final String UTC = """
        <tds:GetSystemDateAndTimeResponse><tds:SystemDateAndTime><tt:UTCDateTime>
          <tt:Date><tt:Year>2020</tt:Year><tt:Month>6</tt:Month><tt:Day>1</tt:Day></tt:Date>
          <tt:Time><tt:Hour>13</tt:Hour><tt:Minute>24</tt:Minute><tt:Second>55</tt:Second></tt:Time>
        </tt:UTCDateTime></tds:SystemDateAndTime></tds:GetSystemDateAndTimeResponse>
        """;
    private static final String USER = "admin&edge";
    private static final String PASSWORD = "pass+@ /?";
    private final OnvifClient client = new OnvifClient();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final Queue<Reply> replies = new ConcurrentLinkedQueue<>();
    private HttpServer server;
    private String base;
    private String endpoint;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::respond);
        server.start();
        base = "http://127.0.0.1:" + server.getAddress().getPort();
        endpoint = base + "/onvif/device_service";
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void nvrSelectsOneH264ProfilePerSourceAndAdjustsWsSecurityUtc() throws Exception {
        soap(UTC, capabilities(base), profiles(
            profile("cam-1", "h265", "H265", 4096) + profile("cam-1", "sub", "H264", 352)
                + profile("cam-1", "main&amp;1", "H264", 1920) + profile("cam-2", "p2", "H264", 1280)),
             uri("rtsp://127.0.0.1:554/main?a=1&amp;b=2"), uri("rtsp://127.0.0.1/second"));
        var catalog = client.catalog(endpoint, USER, PASSWORD);
        assertTrue(requests.isEmpty());
        var result = catalog.block();
        assertNotNull(result);
        assertEquals(List.of("cam-1", "cam-2"), result.stream().map(OnvifClient.Channel::id).toList());
        assertEquals("大门 cam-1", result.get(0).name());
        assertEquals("rtsp://admin%26edge:pass%2B%40%20%2F%3F@127.0.0.1:554/main?a=1&b=2", result.get(0).rtspUrl());
        assertFalse(result.toString().contains("rtsp"));
        assertFalse(new ObjectMapper().writeValueAsString(result).contains("rtsp"));
        assertEquals(5, requests.size());
        assertTrue(requests.get(0).action.endsWith("/GetSystemDateAndTime\""));
        assertTrue(requests.get(1).action.endsWith("/GetCapabilities\""));
        assertTrue(requests.get(2).action.endsWith("/GetProfiles\""));
        assertEquals("/onvif/media_service", requests.get(2).path);
        assertTrue(requests.get(3).body.contains("<trt:ProfileToken>main&amp;1</trt:ProfileToken>"));
        assertTrue(requests.get(4).body.contains("<trt:ProfileToken>p2</trt:ProfileToken>"));
        assertTrue(requests.get(4).body.contains("<tt:Protocol>RTSP</tt:Protocol>"));

        for (var request : requests.subList(1, 5)) {
            assertNull(request.auth);
            assertFalse(request.body.contains(PASSWORD));
            var root = envelope(request.body.getBytes(UTF_8));
            Element token = child(child(child(root, "Header"), "Security"), "UsernameToken");
            assertEquals(USER, text(token, "Username"));
            String created = text(token, "Created");
            assertTrue(Math.abs(Instant.parse(created).getEpochSecond() - Instant.parse("2020-06-01T13:24:55Z").getEpochSecond()) < 20);
            MessageDigest digest = MessageDigest.getInstance("SHA-1");
            digest.update(Base64.getDecoder().decode(text(token, "Nonce")));
            digest.update(created.getBytes(UTF_8));
            assertEquals(Base64.getEncoder().encodeToString(digest.digest(PASSWORD.getBytes(UTF_8))), text(token, "Password"));
        }
    }

    @Test
    void directCameraCanOmitOptionalClockAndUsesNoUserInfoWhenAnonymous() {
        replies.add(new Reply(404, "", null));
        soap(capabilities(base), profiles(profile("0", "p", "H264", 1280)), uri("rtsp://old:hidden@127.0.0.1/live"));
        StepVerifier.create(client.catalog(endpoint, null, null))
            .expectNext(List.of(new OnvifClient.Channel("0", "大门 0", "rtsp://127.0.0.1/live")))
            .verifyComplete();
        assertTrue(requests.stream().noneMatch(item -> item.body.contains("UsernameToken")));
    }

    @Test
    void httpDigestUsesTheActualSoapPathAndAdvancesTheNonceCount() throws Exception {
        soap(UTC);
        replies.add(new Reply(401, "", "Digest realm=\"camera\", nonce=\"server\", qop=\"auth,auth-int\", algorithm=SHA-256, opaque=\"abc\""));
        soap(capabilities(base), profiles(profile("source", "main", "H264", 1280)), uri("rtsp://127.0.0.1/live"));
        StepVerifier.create(client.catalog(endpoint, USER, PASSWORD)).expectNextCount(1).verifyComplete();
        assertEquals(5, requests.size());
        for (int i = 2; i < 5; i++) {
            Request request = requests.get(i);
            String header = request.auth;
            assertFalse(request.body.contains("UsernameToken"));
            assertTrue(header.startsWith("Digest "));
            assertTrue(header.contains("opaque=\"abc\""));
            assertTrue(header.contains("uri=\"" + request.path + "\""));
            String count = "0000000" + (i - 1);
            assertTrue(header.contains("nc=" + count));
            var cnonce = Pattern.compile("cnonce=\"([a-f0-9]+)\"").matcher(header);
            assertTrue(cnonce.find());
            String expected = hash(hash(USER + ":camera:" + PASSWORD) + ":server:" + count + ":"
                                       + cnonce.group(1) + ":auth:" + hash("POST:" + request.path));
            assertTrue(header.contains("response=\"" + expected + "\""));
        }
    }

    @Test
    void refusesRedirectsForeignMediaAndCredentialBearingDeviceUrls() {
        StepVerifier.create(client.catalog("http://admin:secret@127.0.0.1", USER, PASSWORD))
            .expectErrorMatches(e -> e.getCause() == null && !e.getMessage().contains("secret")).verify();
        assertTrue(requests.isEmpty());
        soap(UTC);
        replies.add(new Reply(302, "", null));
        StepVerifier.create(client.catalog(endpoint, USER, PASSWORD)).expectError().verify();
        assertEquals(2, requests.size());
        soap(UTC, capabilities("http://127.0.0.1:1"));
        StepVerifier.create(client.catalog(endpoint, USER, PASSWORD)).expectError().verify();
        assertEquals(4, requests.size());
    }

    @Test
    void faultsUnsafeXmlAndEmptyProfilesNeverBecomeAnEmptyCatalog() {
        for (String invalid : List.of(profiles(""), "<s:Fault/>", profiles("<trt:Profiles token=\"missing\"><tt:VideoSourceConfiguration/></trt:Profiles>"))) {
            soap(UTC, capabilities(base), invalid);
            StepVerifier.create(client.catalog(endpoint, USER, PASSWORD)).expectError().verify();
        }
        soap(UTC);
        replies.add(new Reply(200, "<!DOCTYPE s:Envelope [<!ENTITY blocked 'secret'>]>" + wrap(capabilities(base)), null));
        StepVerifier.create(client.catalog(endpoint, USER, PASSWORD))
            .expectErrorMatches(e -> e.getCause() == null && !e.getMessage().contains("secret")).verify();
    }

    @Test
    void unavailableInputRetainsItsIdentityAndDoesNotHideOtherInputs() {
        soap(UTC, capabilities(base), profiles(profile("one", "1", "H264", 640) + profile("two", "2", "H264", 640)),
             "<s:Fault/>", uri("rtsp://127.0.0.1/2"));
        var result = client.catalog(endpoint, USER, PASSWORD).block();
        assertEquals(List.of("one", "two"), result.stream().map(OnvifClient.Channel::id).toList());
        assertNull(result.get(0).rtspUrl());
        assertTrue(result.get(1).rtspUrl().endsWith("/2"));
    }

    @Test
    void aBadSecondChannelDoesNotPublishAPartialCatalogOrExposeItsUri() {
        soap(UTC, capabilities(base), profiles(profile("one", "1", "H264", 640) + profile("two", "2", "H264", 640)),
             uri("rtsp://127.0.0.1/1"), uri("rtsp://u:private@127.0.0.2/2"));
        StepVerifier.create(client.catalog(endpoint, USER, PASSWORD))
            .expectErrorMatches(e -> !e.getMessage().contains("private") && e.getCause() == null).verify();
    }

    private static String hash(String text) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(UTF_8)));
    }

    private static String capabilities(String host) {
        return """
            <tds:GetCapabilitiesResponse><tds:Capabilities><tt:Media>
             <tt:XAddr>%s/onvif/media_service</tt:XAddr>
            </tt:Media></tds:Capabilities></tds:GetCapabilitiesResponse>
            """.formatted(host);
    }

    private static String profiles(String xml) {
        return "<trt:GetProfilesResponse>" + xml + "</trt:GetProfilesResponse>";
    }

    private static String profile(String id, String token, String encoding, int width) {
        return """
            <trt:Profiles token="%s">
              <tt:VideoSourceConfiguration><tt:Name>大门 %s</tt:Name><tt:SourceToken>%s</tt:SourceToken></tt:VideoSourceConfiguration>
              <tt:VideoEncoderConfiguration><tt:Encoding>%s</tt:Encoding>
                <tt:Resolution><tt:Width>%d</tt:Width><tt:Height>720</tt:Height></tt:Resolution>
              </tt:VideoEncoderConfiguration>
            </trt:Profiles>
            """.formatted(token, id, id, encoding, width);
    }

    private static String uri(String url) {
        return "<trt:GetStreamUriResponse><trt:MediaUri><tt:Uri>" + url + "</tt:Uri></trt:MediaUri></trt:GetStreamUriResponse>";
    }

    private void soap(String... body) {
        for (String item : body) {
            replies.add(new Reply(200, wrap(item), null));
        }
    }

    private static String wrap(String body) {
        return """
            <s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:tt="http://www.onvif.org/ver10/schema"
             xmlns:tds="http://www.onvif.org/ver10/device/wsdl" xmlns:trt="http://www.onvif.org/ver10/media/wsdl">
             <s:Body>%s</s:Body></s:Envelope>
            """.formatted(body);
    }

    private void respond(HttpExchange exchange) throws IOException {
        try (exchange) {
            var headers = exchange.getRequestHeaders();
            requests.add(new Request(exchange.getRequestURI().getPath(), headers.getFirst("SOAPAction"),
                                     headers.getFirst("Authorization"), new String(exchange.getRequestBody().readAllBytes(), UTF_8)));
            Reply reply = replies.remove();
            byte[] data = reply.body.getBytes(UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/soap+xml");
            if (reply.auth != null) {
                exchange.getResponseHeaders().set("WWW-Authenticate", reply.auth);
            }
            if (reply.status == 302) {
                exchange.getResponseHeaders().set("Location", base + "/other");
            }
            exchange.sendResponseHeaders(reply.status, data.length);
            exchange.getResponseBody().write(data);
        }
    }

    private record Request(String path, String action, String auth, String body) {
    }

    private record Reply(int status, String body, String auth) {
    }
}
