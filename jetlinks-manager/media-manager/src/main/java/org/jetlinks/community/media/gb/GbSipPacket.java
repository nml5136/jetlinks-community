package org.jetlinks.community.media.gb;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** One SIP datagram. Content-Length counts bytes, including for GB2312 XML bodies. */
record GbSipPacket(String method, String uri, int status, Map<String, String> headers, byte[] body) {
    private static final Pattern SIP_ID = Pattern.compile("(?i)\\bsip:(\\d{20})@");
    private static final Pattern RPORT = Pattern.compile("(?i);rport(?=;|$)");
    private static final Pattern TAG = Pattern.compile("(?i);tag=([^;>\\s]+)");

    static GbSipPacket parse(byte[] datagram) {
        String text = new String(datagram, StandardCharsets.ISO_8859_1);
        int end = text.indexOf("\r\n\r\n");
        if (end < 0) {
            throw new IllegalArgumentException("Missing SIP header terminator");
        }
        String[] lines = text.substring(0, end).split("\r\n");
        String[] start = lines[0].split(" +", 3);
        boolean response = start[0].equals("SIP/2.0");
        if (start.length < 3 || (!response && !"SIP/2.0".equals(start[2]))) {
            throw new IllegalArgumentException("Invalid SIP request line");
        }
        Map<String, String> headers = new HashMap<>();
        for (int i = 1; i < lines.length; i++) {
            int split = lines[i].indexOf(':');
            if (split <= 0 || lines[i].contains("\r") || lines[i].contains("\n")) {
                throw new IllegalArgumentException("Invalid SIP header");
            }
            String name = lines[i].substring(0, split).trim().toLowerCase(Locale.ROOT);
            String value = lines[i].substring(split + 1).trim();
            headers.putIfAbsent(name, value);
        }
        for (String key : new String[]{"via", "from", "to", "call-id", "cseq"}) {
            if (headers.getOrDefault(key, "").isBlank()) {
                throw new IllegalArgumentException("Missing SIP header");
            }
        }
        int length = datagram.length - end - 4;
        if (Integer.parseInt(headers.getOrDefault("content-length", Integer.toString(length))) != length) {
            throw new IllegalArgumentException("Incorrect SIP body length");
        }
        String[] cseq = headers.get("cseq").split("\\s+");
        if (cseq.length != 2 || !cseq[0].matches("[0-9]{1,10}") || !response && !start[0].equals(cseq[1])) {
            throw new IllegalArgumentException("Invalid SIP sequence");
        }
        return new GbSipPacket(cseq[1], response ? "" : start[1], response ? Integer.parseInt(start[1]) : 0,
                               headers, Arrays.copyOfRange(datagram, end + 4, datagram.length));
    }

    String header(String name) {
        return headers.getOrDefault(name, "");
    }

    static String user(String address) {
        Matcher match = SIP_ID.matcher(address);
        return match.find() ? match.group(1) : "";
    }

    static String tag(String address) {
        Matcher match = TAG.matcher(address);
        return match.find() ? match.group(1) : "";
    }

    String reply(InetSocketAddress peer, String statusLine, String extra, String localTag) {
        String via = RPORT.matcher(header("via"))
                          .replaceFirst(";rport=" + peer.getPort() + ";received=" + peer.getAddress().getHostAddress());
        String to = header("to");
        return "SIP/2.0 " + statusLine + "\r\nVia: " + via
            + "\r\nFrom: " + header("from") + "\r\nTo: " + to + (tag(to).isEmpty() ? ";tag=" + localTag : "")
            + "\r\nCall-ID: " + header("call-id") + "\r\nCSeq: " + header("cseq")
            + "\r\n" + extra + "Content-Length: 0\r\n\r\n";
    }
}
