package org.jetlinks.community.media;

import com.sun.net.httpserver.HttpServer;
import org.hswebframework.web.exception.BusinessException;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.http.server.reactive.MockServerHttpResponse;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.test.StepVerifier;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class VideoWorkbenchTest {
    @Test
    void forwardsOnlyTheAuthenticatedWorkbenchProtocol() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var seen = new AtomicReference<String>();
        server.createContext("/video-ai/", exchange -> {
            seen.set(exchange.getRequestMethod()+" "+exchange.getRequestURI().getPath()+" "
                +exchange.getRequestHeaders().getFirst("X-Access-Token")+" "
                +new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            var response = "{\"status\":200,\"result\":{}}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var controller = new VideoWorkbenchController(server.getAddress().getPort());
            var client = WebTestClient.bindToController(controller).build();
            client.put().uri("/video-ai/presets/标定").contentType(MediaType.APPLICATION_JSON)
                .header("X-Access-Token", "editor").bodyValue("{\"test\":true}").exchange()
                .expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo(200);
            assertEquals("PUT /video-ai/presets/标定 editor {\"test\":true}", seen.get());
            for (String path : new String[]{"/video-ai/plans", "/video-ai/inputs/../plans", "/video-ai/_inference"}) {
                var req = MockServerHttpRequest.get(path).header("X-Access-Token", "viewer").build();
                StepVerifier.create(controller.workbench(req, new MockServerHttpResponse()))
                    .expectError(BusinessException.class).verify();
            }
            StepVerifier.create(controller.workbench(MockServerHttpRequest.get("/video-ai/health").build(),
                new MockServerHttpResponse())).expectError(BusinessException.class).verify();
        } finally {
            server.stop(0);
        }
    }
}
