package org.jetlinks.community.media.onvif;

import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.jetlinks.community.media.onvif.OnvifXml.*;
import static org.junit.jupiter.api.Assertions.*;

class OnvifDiscoveryTest {

    @Test
    void acceptsOnlyCorrelatedSameHostXAddrsWithoutCredentials() throws IOException {
        try (var peer = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            peer.setSoTimeout(3000);
            var destination = new InetSocketAddress("127.0.0.1", peer.getLocalPort());
            var probe = OnvifDiscovery.probe("127.0.0.1", destination, Duration.ofSeconds(1));
            StepVerifier.create(probe)
                .then(() -> {
                    try {
                        var packet = new DatagramPacket(new byte[4096], 4096);
                        peer.receive(packet);
                        var root = envelope(Arrays.copyOf(packet.getData(), packet.getLength()));
                        String id = text(child(root, "Header"), "MessageID");
                        assertTrue(id.startsWith("urn:uuid:"));
                        assertEquals("tds:Device", text(child(child(root, "Body"), "Probe"), "Types"));
                        respond(peer, packet, "wrong", "http://127.0.0.1/unrelated");
                        respond(peer, packet, id, "http://127.0.0.2/other http://user:pwd@127.0.0.1/hidden "
                            + "http://127.0.0.1/path?key=secret http://127.0.0.1:8080/onvif/device_service");
                        respond(peer, packet, id, "http://127.0.0.1:8080/onvif/device_service");
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                })
                .expectNext(List.of("http://127.0.0.1:8080/onvif/device_service"))
                .expectComplete().verify(Duration.ofSeconds(4));
        }
    }

    @Test
    void rejectsNonLocalInputWithoutProbing() {
        var client = new OnvifClient();
        for (String invalid : List.of("localhost", "0.0.0.0", "239.255.255.250", "")) {
            StepVerifier.create(client.discover(invalid)).expectError(IllegalArgumentException.class).verify();
        }
    }

    private static void respond(DatagramSocket socket, DatagramPacket probe, String id, String addresses) throws IOException {
        byte[] body = """
            <s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope"
                xmlns:w="http://schemas.xmlsoap.org/ws/2004/08/addressing"
                xmlns:d="http://schemas.xmlsoap.org/ws/2005/04/discovery">
              <s:Header><w:RelatesTo>%s</w:RelatesTo></s:Header>
              <s:Body><d:ProbeMatches><d:ProbeMatch><d:XAddrs>%s</d:XAddrs>
              </d:ProbeMatch></d:ProbeMatches></s:Body>
            </s:Envelope>
            """.formatted(id, addresses).getBytes(UTF_8);
        socket.send(new DatagramPacket(body, body.length, probe.getSocketAddress()));
    }
}
