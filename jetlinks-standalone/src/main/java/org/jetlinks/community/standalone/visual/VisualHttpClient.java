package org.jetlinks.community.standalone.visual;

import lombok.RequiredArgsConstructor;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.*;

@RequiredArgsConstructor
final class VisualHttpClient implements VisualConnector {
    private final VisualConnections connections;
    private final WebClient http = WebClient.builder().codecs(c -> c.defaultCodecs().maxInMemorySize(4096)).build();

    public Set<VisualNode> nodes() {
        return Set.of(VisualNode.HTTP_REQUEST);
    }

    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var config = job.getConfiguration();
        String id = VisualRef.parts((String) config.get("resource"), "httpclient", 2, job.getNodeId(), "resource")[1];
        return connections.target("httpclient", id).flatMap(target -> {
            var row = target.row();
            var method = HttpMethod.valueOf((String) config.get("method"));
            var query = VisualPayload.render(config, "params", data);
            if (Boolean.TRUE.equals(config.get("paytoqs"))) {
                VisualTransforms.publicData(data).forEach((key, value) -> query.putIfAbsent(key, value.toString()));
            }
            var request = http.method(method).uri(uri -> {
                uri.scheme(row.getTls() ? "https" : "http").host(row.getHost()).port(row.getPort())
                    .path((String) config.get("path"));
                // Expand values through URI variables so '&', '=' and braces remain data.
                query.forEach((key, value) -> uri.queryParam(key, "{" + key + "}"));
                return uri.build(query);
            });
            VisualPayload.render(config, "headers", data).forEach(request::header);
            if (!HttpMethod.GET.equals(method) && !HttpMethod.HEAD.equals(method)) {
                String format = (String) config.getOrDefault("bodyType", "jsonBody");
                if ("formBody".equals(format)) {
                    var form = new LinkedMultiValueMap<String, String>();
                    VisualTransforms.publicData(data).forEach((key, value) -> form.add(key, value.toString()));
                    request.body(BodyInserters.fromFormData(form));
                } else if ("text".equals(format)) {
                    request.contentType(MediaType.TEXT_PLAIN).bodyValue(VisualPayload.body(config, data));
                } else if (!config.containsKey("send")) {
                    request.bodyValue(VisualTransforms.publicData(data));
                } else {
                    request.contentType(MediaType.APPLICATION_JSON).bodyValue(VisualPayload.jsonBody(config, data));
                }
            }
            return authorize(target, config, request).then(Mono.defer(() -> request.exchangeToMono(response ->
                response.bodyToMono(byte[].class).defaultIfEmpty(new byte[0]).map(body -> {
                    Map<String, Object> output = new LinkedHashMap<>(data);
                    output.put("statusCode", response.statusCode().value());
                    Object value = body.length == 0 ? "" : VisualPayload.decode((String) config.getOrDefault("ret", "txt"), body);
                    output.put("value", value);
                    if (config.containsKey("ret")) output.put("payload", value);
                    return output;
                }))));
        });
    }

    private Mono<Void> authorize(VisualConnections.Target target, Map<String, Object> config, WebClient.RequestBodySpec request) {
        String mode = (String) config.getOrDefault("authType", "auto");
        if ("none".equals(mode) || "auto".equals(mode) && target.username().isBlank()) return Mono.empty();
        if (target.username().isBlank() || target.password().isEmpty()) {
            return Mono.error(new IllegalArgumentException("所选连接缺少认证信息"));
        }
        if ("oauth2".equals(mode)) {
            var row = target.row();
            var form = new LinkedMultiValueMap<String, String>();
            form.add("grant_type", "client_credentials");
            if (config.containsKey("scope")) form.add("scope", (String) config.get("scope"));
            return http.post().uri(uri -> uri.scheme(row.getTls() ? "https" : "http")
                    .host(row.getHost()).port(row.getPort()).path((String) config.get("tokenPath")).build())
                .headers(headers -> headers.setBasicAuth(target.username(), target.password()))
                .body(BodyInserters.fromFormData(form)).retrieve().bodyToMono(com.fasterxml.jackson.databind.JsonNode.class)
                .map(body -> body.path("access_token").asText("")).filter(token -> !token.isBlank())
                .switchIfEmpty(Mono.error(() -> new IllegalArgumentException("获取访问令牌失败")))
                .doOnNext(token -> request.headers(headers -> headers.setBearerAuth(token))).then();
        }
        if ("bearer".equals(mode)) request.headers(headers -> headers.setBearerAuth(target.password()));
        else request.headers(headers -> headers.setBasicAuth(target.username(), target.password()));
        return Mono.empty();
    }
}
