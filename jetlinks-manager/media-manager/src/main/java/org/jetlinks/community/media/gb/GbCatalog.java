package org.jetlinks.community.media.gb;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.helpers.DefaultHandler;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** One Catalog query per registered device. Only complete, consistent responses reach the listener. */
final class GbCatalog {
    private final String sn;
    private final long started = System.nanoTime();
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private int total = -1;

    GbCatalog(String sn) {
        this.sn = sn;
    }

    String sn() {
        return sn;
    }

    boolean expired() {
        return System.nanoTime() - started >= Duration.ofSeconds(30).toNanos();
    }

    static Element parse(byte[] xml) {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newDefaultInstance();
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            factory.setAttribute("jdk.xml.maxElementDepth", "32");
            factory.setExpandEntityReferences(false);
            var parser = factory.newDocumentBuilder();
            parser.setErrorHandler(new DefaultHandler());
            return parser.parse(new ByteArrayInputStream(xml)).getDocumentElement();
        } catch (Exception invalid) {
            throw new IllegalArgumentException("Invalid GB28181 XML");
        }
    }

    static String text(Element element, String name) {
        Element field = child(element, name);
        return field == null ? "" : field.getTextContent().trim();
    }

    private static Element child(Element parent, String name) {
        for (Node node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element element && name.equals(element.getTagName())) {
                return element;
            }
        }
        return null;
    }

    boolean append(Element response) {
        int sum = Integer.parseInt(text(response, "SumNum"));
        if (sum < 0 || (total >= 0 && sum != total)) {
            throw new IllegalArgumentException("Inconsistent GB28181 SumNum");
        }
        total = sum;
        Element list = child(response, "DeviceList");
        if (list == null && total == 0) {
            return true;
        }
        if (list == null) {
            throw new IllegalArgumentException("Missing GB28181 DeviceList");
        }
        int count = 0;
        for (Node node = list.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (!(node instanceof Element item) || !"Item".equals(item.getTagName())) {
                continue;
            }
            count++;
            String id = text(item, "DeviceID");
            if (!id.matches("\\d{1,20}")) {
                throw new IllegalArgumentException("Invalid GB28181 channel ID");
            }
            // Groups count towards SumNum too. They are not video channels.
            boolean channel = id.length() == 20 && !"1".equals(text(item, "Parental"))
                && !id.regionMatches(10, "215", 0, 3) && !id.regionMatches(10, "216", 0, 3);
            String name = text(item, "Name");
            String status = text(item, "Status");
            Entry entry = new Entry(channel, new GbSipServer.Item(id, name.isBlank() ? id : name,
                "ON".equalsIgnoreCase(status) || "OK".equalsIgnoreCase(status) || "ONLINE".equalsIgnoreCase(status)));
            Entry previous = entries.putIfAbsent(id, entry);
            if (previous != null && !previous.equals(entry)) {
                throw new IllegalArgumentException("Conflicting GB28181 channel");
            }
        }
        if (entries.size() > total || (list.hasAttribute("Num") && count != Integer.parseInt(list.getAttribute("Num")))) {
            throw new IllegalArgumentException("Incorrect GB28181 DeviceList size");
        }
        return entries.size() == total;
    }

    List<GbSipServer.Item> channels() {
        return entries.values().stream().filter(Entry::channel).map(Entry::item).toList();
    }

    private record Entry(boolean channel, GbSipServer.Item item) {
    }
}
