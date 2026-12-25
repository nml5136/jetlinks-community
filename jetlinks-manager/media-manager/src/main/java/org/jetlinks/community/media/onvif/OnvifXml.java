package org.jetlinks.community.media.onvif;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.helpers.DefaultHandler;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;

/** Shared, namespace-prefix independent SOAP decoding for Device, Media and WS-Discovery. */
final class OnvifXml {

    static final String SOAP = "http://www.w3.org/2003/05/soap-envelope";
    static final String DEVICE = "http://www.onvif.org/ver10/device/wsdl";
    static final String MEDIA = "http://www.onvif.org/ver10/media/wsdl";

    private OnvifXml() {
    }

    static Element envelope(byte[] bytes) {
        try {
            var factory = DocumentBuilderFactory.newDefaultNSInstance();
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            factory.setAttribute("http://www.oracle.com/xml/jaxp/properties/maxElementDepth", 64);
            factory.setExpandEntityReferences(false);
            factory.setXIncludeAware(false);
            var builder = factory.newDocumentBuilder();
            // Do not print parser diagnostics: an invalid device reply may include credentials.
            builder.setErrorHandler(new DefaultHandler());
            Element root = builder.parse(new ByteArrayInputStream(bytes)).getDocumentElement();
            if ("Envelope".equals(root.getLocalName()) && SOAP.equals(root.getNamespaceURI())) {
                return root;
            }
        } catch (Exception ignored) {
            // Never propagate a parser exception containing the source XML.
        }
        throw new IllegalStateException("ONVIF 响应不是有效的 SOAP 1.2 报文");
    }

    static List<Element> children(Element parent, String name) {
        List<Element> matches = new ArrayList<>();
        if (parent != null) {
            for (Node child = parent.getFirstChild(); child != null; child = child.getNextSibling()) {
                if (child instanceof Element element && name.equals(element.getLocalName())) {
                    matches.add(element);
                }
            }
        }
        return matches;
    }

    static Element child(Element parent, String name) {
        return children(parent, name).stream().findFirst().orElse(null);
    }

    static String text(Element parent, String name) {
        Element value = child(parent, name);
        return value == null ? "" : value.getTextContent().trim();
    }

    static String escape(String value) {
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }
}
