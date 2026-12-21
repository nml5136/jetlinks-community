package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Normalize only documented panel fields. Network endpoints and credentials are never imported. */
final class VisualPanelImport {
    private VisualPanelImport() {}

    static void normalize(VisualNode type, ObjectNode node) {
        switch (type) {
            case MQTT_IN, MQTT_OUT -> {
                node.remove("clientId");
                if (node.path("qos").asText("").isBlank()) node.put("qos", "0");
                if (node.has("retain")) node.put("retain", node.path("retain").asBoolean(false));
                if (node.has("datatype")) {
                    String value = node.path("datatype").asText("").toLowerCase(Locale.ROOT);
                    node.put("datatype", switch (value) {
                        case "binary", "buffer" -> "base64";
                        case "string", "utf8" -> "text";
                        default -> value;
                    });
                }
            }
            case KAFKA_IN, KAFKA_OUT -> {
                node.remove("bootstrapServers");
                if (node.has("groupId") && !node.has("group")) node.set("group", node.remove("groupId"));
            }
            case HTTP_IN -> {
                if (node.path("upload").asBoolean(false)) throw invalid(node, "upload", "本站 HTTP 节点不提供文件上传");
                node.remove(List.of("serverId", "upload"));
                if (node.has("url") && !node.has("path")) node.set("path", node.remove("url"));
                if (node.has("method")) node.put("method", node.path("method").asText().toUpperCase(Locale.ROOT));
            }
            case HTTP_REQUEST -> {
                if (node.has("url")) request(node);
            }
            case HTTP_RESPONSE -> {
                if (node.get("headers") instanceof ObjectNode headers) {
                    for (String key : List.of("Content-Type", "content-type")) {
                        if (headers.has(key)) node.set("contentType", headers.remove(key));
                    }
                    node.put("headers", headers.toString());
                }
            }
            case POINT -> {
                if ("pre-node".equals(node.path("sourceMessage").asText())) {
                    throw invalid(node, "sourceMessage", "请在面板选择本站采集目标，不从消息读取设备地址");
                }
                if (node.path("pointIds").isTextual()) {
                    String ids = node.path("pointIds").asText();
                    var points = node.putArray("pointIds");
                    for (String point : ids.split(",")) if (!point.isBlank()) points.add(point.trim());
                }
            }
            default -> { }
        }
    }

    private static void request(ObjectNode node) {
        for (String field : List.of("token", "user", "password", "client_id", "client_secret", "tls")) {
            if (!node.path(field).asText("").isEmpty()) throw invalid(node, field, "请移除源流程的凭据或证书引用并在本站连接中配置");
            node.remove(field);
        }
        String mode = node.path("authType").asText("");
        if (mode.isBlank()) node.put("authType", "none");
        if ("oauth2".equals(mode) && (!"client_credentials".equals(node.path("grantType").asText("client_credentials"))
            || !"header".equals(node.path("authInsertType").asText("header")))) {
            throw invalid(node, "authType", "OAuth2 只支持同源客户端凭据和请求头认证");
        }
        URI url = uri(node, "url");
        node.put("path", url.getPath().isBlank() ? "/" : url.getPath());
        if ("oauth2".equals(mode) && node.hasNonNull("tokenUrl")) {
            URI token = uri(node, "tokenUrl");
            if (token.isAbsolute() && (!java.util.Objects.equals(token.getScheme(), url.getScheme()) ||
                !java.util.Objects.equals(token.getAuthority(), url.getAuthority()))) {
                throw invalid(node, "tokenUrl", "令牌地址与请求地址必须同源");
            }
            node.put("tokenPath", token.getPath());
        }
        if (node.hasNonNull("connectTimeout") && !node.path("connectTimeout").asText().isBlank()) {
            node.put("timeout", node.path("connectTimeout").asText() + "ms");
        }
        if (node.has("paytoqs")) node.put("paytoqs", node.path("paytoqs").asBoolean(false));
        node.remove(List.of("url", "connectTimeout", "trustAll", "usetls", "grantType", "authInsertType", "tokenUrl"));
    }

    private static URI uri(ObjectNode node, String name) {
        try {
            URI value = URI.create(node.path(name).asText());
            if (value.isOpaque() || value.getUserInfo() != null || value.getRawQuery() != null || value.getFragment() != null
                || value.getRawPath().contains("%") || value.isAbsolute() && (!Set.of("http","https").contains(value.getScheme())
                || value.getHost() == null) || !value.isAbsolute() && value.getAuthority() != null) {
                throw new IllegalArgumentException();
            }
            return value;
        } catch (IllegalArgumentException e) {
            throw invalid(node, name, "请使用纯路径，认证信息配置在连接中，查询参数配置在节点中");
        }
    }

    private static VisualFlowException invalid(ObjectNode node, String field, String message) {
        return new VisualFlowException(node.path("id").asText(), field, message);
    }
}
