package org.jetlinks.community.media.gb;

import org.springframework.util.DigestUtils;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** A short-lived, single-use REGISTER challenge tied to the observed SIP peer. */
record GbDigest(InetSocketAddress peer, String nonce, long issued) {
    private static final Pattern FIELD = Pattern.compile("(?:^|,)\\s*([\\w-]+)\\s*=\\s*(?:\"([^\"]*)\"|([^,\\s]+))");

    GbDigest(InetSocketAddress peer) {
        this(peer, UUID.randomUUID().toString().replace("-", ""), System.nanoTime());
    }

    boolean expired() {
        return System.nanoTime() - issued > Duration.ofSeconds(60).toNanos();
    }

    String challenge(String realm) {
        return "WWW-Authenticate: Digest realm=\"" + realm + "\", nonce=\"" + nonce
            + "\", algorithm=MD5, qop=\"auth\"\r\n";
    }

    boolean accepts(GbSipPacket request, InetSocketAddress source, String realm, String id, String password) {
        String auth = request.header("authorization");
        if (!source.equals(peer) || expired() || !auth.regionMatches(true, 0, "Digest ", 0, 7)) {
            return false;
        }
        Map<String, String> fields = new HashMap<>();
        Matcher matcher = FIELD.matcher(auth.substring(7));
        while (matcher.find()) {
            fields.put(matcher.group(1), matcher.group(2) == null ? matcher.group(3) : matcher.group(2));
        }
        if (!id.equals(fields.get("username")) || !nonce.equals(fields.get("nonce"))
            || !realm.equals(fields.get("realm")) || !request.uri().equals(fields.get("uri"))
            || !"MD5".equalsIgnoreCase(fields.getOrDefault("algorithm", "MD5"))) {
            return false;
        }
        String proof = nonce;
        // Older GB devices answer a Digest challenge without qop.
        if (fields.containsKey("qop")) {
            String nc = fields.getOrDefault("nc", "");
            String cnonce = fields.getOrDefault("cnonce", "");
            if (!"auth".equals(fields.get("qop")) || !nc.matches("[a-fA-F0-9]{8}") || cnonce.isEmpty()) {
                return false;
            }
            proof += ":" + nc + ":" + cnonce + ":auth";
        }
        String ha1 = md5(id + ":" + realm + ":" + password);
        String ha2 = md5("REGISTER:" + request.uri());
        String actual = fields.getOrDefault("response", "");
        return actual.matches("[a-fA-F0-9]{32}") && MessageDigest.isEqual(
            HexFormat.of().parseHex(md5(ha1 + ":" + proof + ":" + ha2)),
            HexFormat.of().parseHex(actual));
    }

    private static String md5(String input) {
        return DigestUtils.md5DigestAsHex(input.getBytes(StandardCharsets.UTF_8));
    }
}
