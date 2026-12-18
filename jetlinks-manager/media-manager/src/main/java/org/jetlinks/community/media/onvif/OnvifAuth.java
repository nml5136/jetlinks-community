package org.jetlinks.community.media.onvif;

import java.net.URI;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;

/** One catalog subscription owns its own challenge, nonce count and device clock offset. */
final class OnvifAuth {

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Pattern PARAM = Pattern.compile(
        "(\\w+)\\s*=\\s*(?:\"((?:[^\"\\\\]++|\\\\.)*)\"|([^,\\s]+))");
    private final String user;
    private final String password;
    private long offset;
    private Map<String, String> challenge;
    private int count;

    OnvifAuth(String user, String password) {
        this.user = user == null ? "" : user;
        this.password = password == null ? "" : password;
        if (this.user.chars().anyMatch(Character::isISOControl) || this.user.contains(":")
            || (this.user.isBlank() && !this.password.isEmpty())) {
            throw new IllegalArgumentException("ONVIF 用户名无效");
        }
    }

    void clockOffset(long offset) {
        this.offset = offset;
    }

    private static byte[] nonce() {
        byte[] bytes = new byte[16];
        RANDOM.nextBytes(bytes);
        return bytes;
    }

    // WS-Security UsernameToken Profile: hash the raw nonce, not its Base64 wire value.
    String security() {
        if (user.isBlank() || challenge != null) {
            return "";
        }
        String created = Instant.now().plusMillis(offset).truncatedTo(ChronoUnit.SECONDS).toString();
        byte[] nonce = nonce();
        MessageDigest digest = digest("SHA-1");
        digest.update(nonce);
        digest.update(created.getBytes(UTF_8));
        return """
            <wsse:Security s:mustUnderstand="true"
              xmlns:wsse="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"
              xmlns:wsu="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd">
              <wsse:UsernameToken><wsse:Username>%s</wsse:Username>
                <wsse:Password Type="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest">%s</wsse:Password>
                <wsse:Nonce EncodingType="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary">%s</wsse:Nonce>
                <wsu:Created>%s</wsu:Created>
              </wsse:UsernameToken>
            </wsse:Security>
            """.formatted(OnvifXml.escape(user), Base64.getEncoder().encodeToString(digest.digest(password.getBytes(UTF_8))),
                          Base64.getEncoder().encodeToString(nonce), created);
    }

    // ONVIF Core §5.9: use HTTP Digest or WS-Security, never both in the same request.
    boolean challenge(List<String> headers) {
        if (user.isBlank()) {
            return false;
        }
        for (String header : headers) {
            if (!header.regionMatches(true, 0, "Digest ", 0, 7)) {
                continue;
            }
            Map<String, String> params = new HashMap<>();
            var matcher = PARAM.matcher(header.substring(7));
            while (matcher.find()) {
                params.put(matcher.group(1).toLowerCase(Locale.ROOT), matcher.group(2) == null
                    ? matcher.group(3) : matcher.group(2).replaceAll("\\\\(.)", "$1"));
            }
            String algorithm = params.getOrDefault("algorithm", "MD5").toUpperCase(Locale.ROOT);
            if (!("SHA-256".equals(algorithm) || "MD5".equals(algorithm))
                || !params.containsKey("realm") || !params.containsKey("nonce")) {
                continue;
            }
            if (params.containsKey("qop") && Arrays.stream(params.get("qop").split(","))
                .noneMatch(qop -> "auth".equalsIgnoreCase(qop.trim()))) {
                continue;
            }
            if (challenge != null && challenge.get("nonce").equals(params.get("nonce"))) {
                return false;
            }
            params.put("algorithm", algorithm);
            challenge = params;
            count = 0;
            return true;
        }
        return false;
    }

    String authorization(URI uri) {
        if (challenge == null) {
            return null;
        }
        String algorithm = challenge.get("algorithm");
        String realm = challenge.get("realm");
        String nonce = challenge.get("nonce");
        String path = uri.getRawPath().isEmpty() ? "/" : uri.getRawPath();
        String cnonce = HexFormat.of().formatHex(nonce());
        String nc = String.format(Locale.ROOT, "%08x", ++count);
        boolean qop = challenge.containsKey("qop");
        String auth = qop ? nc + ":" + cnonce + ":auth:" : "";
        String ha1 = hash(algorithm, user + ":" + realm + ":" + password);
        String ha2 = hash(algorithm, "POST:" + path);
        String response = hash(algorithm, ha1 + ":" + nonce + ":" + auth + ha2);
        return "Digest username=" + quote(user) + ", realm=" + quote(realm) + ", nonce=" + quote(nonce)
            + ", uri=" + quote(path) + ", response=" + quote(response) + ", algorithm=" + algorithm
            + (qop ? ", qop=auth, nc=" + nc + ", cnonce=" + quote(cnonce) : "")
            + (challenge.containsKey("opaque") ? ", opaque=" + quote(challenge.get("opaque")) : "");
    }

    private static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String hash(String algorithm, String input) {
        return HexFormat.of().formatHex(digest(algorithm).digest(input.getBytes(UTF_8)));
    }

    private static MessageDigest digest(String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("缺少 ONVIF 摘要算法");
        }
    }
}
