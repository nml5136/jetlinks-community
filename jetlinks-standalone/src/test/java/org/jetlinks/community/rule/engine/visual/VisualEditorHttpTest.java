package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.basic.configuration.AopAuthorizeAutoConfiguration;
import org.hswebframework.web.authorization.basic.configuration.EnableAopAuthorize;
import org.hswebframework.web.authorization.basic.handler.DefaultAuthorizingHandler;
import org.hswebframework.web.authorization.simple.SimpleAuthentication;
import org.hswebframework.web.authorization.simple.SimplePermission;
import org.hswebframework.web.authorization.simple.SimpleUser;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.crud.web.CommonErrorControllerAdvice;
import org.hswebframework.web.crud.web.CommonWebFluxConfiguration;
import org.hswebframework.web.crud.web.ResponseMessageWrapper;
import org.jetlinks.community.rule.engine.executor.DelayTaskExecutorProvider;
import org.jetlinks.community.rule.engine.executor.ReactorQLTaskExecutorProvider;
import org.jetlinks.core.event.EventBus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.context.annotation.Import;
import org.springframework.core.ReactiveAdapterRegistry;
import org.springframework.core.env.MapPropertySource;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerCodecConfigurer;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.config.EnableWebFlux;
import org.springframework.web.reactive.accept.RequestedContentTypeResolver;
import org.springframework.web.server.WebFilter;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.junit.jupiter.api.Assertions.*;

@Isolated
class VisualEditorHttpTest {
    @TestConfiguration(proxyBeanMethods = false)
    @EnableWebFlux
    @EnableAspectJAutoProxy(proxyTargetClass = true)
    @EnableAopAuthorize
    @Import({VisualFlowIntegrationTest.Database.class, R2dbcSqlExecutorConfiguration.class, VisualEditorWebConfiguration.class,
             AopAuthorizeAutoConfiguration.class, CommonErrorControllerAdvice.class,
             VisualEditorController.class, VisualInstanceController.class, VisualEditorResources.class, VisualErrorHandler.class})
    static class Http {
        @Bean
        DefaultAuthorizingHandler authorizingHandler() {
            return new DefaultAuthorizingHandler();
        }

        @Bean
        ResponseMessageWrapper responseMessageWrapper(ServerCodecConfigurer codecs, RequestedContentTypeResolver resolver,
                                                      ReactiveAdapterRegistry adapters) {
            return new CommonWebFluxConfiguration().responseMessageWrapper(codecs, resolver, adapters);
        }

        @Bean
        DelayTaskExecutorProvider delay() {
            return new DelayTaskExecutorProvider(Schedulers.parallel());
        }

        @Bean
        ReactorQLTaskExecutorProvider query(EventBus bus) {
            return new ReactorQLTaskExecutorProvider(bus);
        }

        @Bean
        WebFilter login() {
            var accounts = Map.of(
                "editor", account("editor", Set.of("query", "save", "validate", "simulate", "submit", "start",
                                                    "stop", "publish", "rollback", "debug", "import", "export", "delete")),
                "viewer", account("viewer", Set.of("query")),
                "reviewer", account("reviewer", Set.of("query", "review")),
                "other", account("other", Set.of()));
            return (exchange, chain) -> {
                String token = exchange.getRequest().getHeaders().getFirst("X-Access-Token");
                if (token == null || !accounts.containsKey(token)) {
                    return chain.filter(exchange);
                }
                // The H2 test driver's ClobCodec uses BlockingIterable while binding LONGVARCHAR.
                // This fixture is not installed in the station's WebFlux filter chain.
                return chain.filter(exchange).contextWrite(ctx -> ctx.put(Authentication.class, accounts.get(token)))
                            .subscribeOn(Schedulers.boundedElastic());
            };
        }

        private Authentication account(String name, Set<String> actions) {
            var auth = new SimpleAuthentication();
            auth.setUser(SimpleUser.builder().id(name).username(name).name(name).build());
            auth.setPermissions(actions.isEmpty() ? List.of() : List.of(
                SimplePermission.builder().id("rule-instance").actions(actions).build()));
            return auth;
        }
    }

    static AnnotationConfigApplicationContext context() {
        var db = new AnnotationConfigApplicationContext();
        db.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
            "rule.engine.visual.enabled", "true", "rule.engine.visual.runtime-enabled", "true")));
        db.register(Http.class);
        db.refresh();
        return db;
    }

    @Test
    void editorGetsRawDataAndRejectsOutdatedOrCrossSheetWrites() {
        try (var db = context()) {
            var http = WebTestClient.bindToApplicationContext(db).build();
            var service = db.getBean(VisualFlowService.class);
            var created = service.create("editor", new Metadata("例子", "", null), null).block();
            String url = "/rule-editor/flows?id=" + created.id();
            http.get().uri("/rule-editor/settings").exchange().expectStatus().isUnauthorized();
            http.get().uri("/rule-editor/settings").header("X-Access-Token", "editor")
                .exchange().expectStatus().isOk().expectBody().jsonPath("$.visualEditable").isEqualTo(true);
            http.get().uri("/rule-editor/locales/editor?lng=zh-CN").header("X-Access-Token", "viewer")
                .exchange().expectStatus().isOk().expectBody().jsonPath("$.result").doesNotExist();
            http.get().uri("/rule-engine/utils/cron/times?cron={cron}&times=2", "0/10 * * * * ?")
                .header("X-Access-Token", "viewer").exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.result.length()").isEqualTo(2)
                .jsonPath("$.result[0]").value(value -> assertTrue(
                    ((Number) value).longValue() > 1_000_000_000_000L));
            http.get().uri("/rule-editor/nodes").header("X-Access-Token", "editor").accept(MediaType.APPLICATION_JSON)
                .exchange().expectStatus().isOk().expectBody().jsonPath("$[0].types").isArray()
                .jsonPath("$.length()").isEqualTo(VisualNode.values().length);
            http.get().uri("/rule-editor/resources/db").header("X-Access-Token", "editor")
                .exchange().expectStatus().isOk().expectBody().jsonPath("$[0].value").isEqualTo("@db:rule_flow_data");
            http.get().uri("/rule-editor/resources/db").header("X-Access-Token", "viewer")
                .exchange().expectStatus().isForbidden();
            http.get().uri("/rule-editor/resources/db?page=-1").header("X-Access-Token", "editor")
                .exchange().expectStatus().isBadRequest();
            http.get().uri("/rule-editor/nodes").header("X-Access-Token", "editor").accept(MediaType.TEXT_HTML)
                .exchange().expectStatus().isOk().expectHeader().contentTypeCompatibleWith(MediaType.TEXT_HTML);
            http.get().uri(url).header("X-Access-Token", "viewer").exchange().expectStatus().isEqualTo(422);
            http.get().uri(url + "&view=draft").header("X-Access-Token", "viewer").exchange().expectStatus().isForbidden();
            http.get().uri(url).header("X-Access-Token", "editor").exchange().expectStatus().isOk()
                .expectBody().jsonPath("$.rev").isEqualTo(created.rev()).jsonPath("$.flows[0].id").isEqualTo(created.id());
            var flow = service.flow(created.id(), true).block();
            http.post().uri(url).header("X-Access-Token", "viewer").bodyValue(flow)
                .exchange().expectStatus().isForbidden();
            http.get().uri("/rule-engine/instance/" + created.id()).header("X-Access-Token", "viewer")
                .exchange().expectStatus().isOk().expectBody().jsonPath("$.result.id").isEqualTo(created.id());
            http.get().uri("/rule-engine/instance/" + created.id() + "/events").header("X-Access-Token", "viewer")
                .exchange().expectStatus().isForbidden();
            http.post().uri("/rule-engine/instance/_query").header("X-Access-Token", "other").bodyValue(Map.of())
                .exchange().expectStatus().isForbidden();
            http.post().uri(url).header("X-Access-Token", "editor").header("Node-RED-Deployment-Type", "full")
                .bodyValue(flow).exchange().expectStatus().isBadRequest();
            var another = service.create("editor", new Metadata("其他实例", "", null), null).block();
            var otherSheet = new Flow(created.rev(), service.flow(another.id(), true).block().flows());
            http.post().uri(url).header("X-Access-Token", "editor").bodyValue(otherSheet)
                .exchange().expectStatus().isEqualTo(422).expectBody().jsonPath("$.field").isEqualTo("id");
            http.put().uri("/rule-engine/instance/" + created.id()).header("X-Access-Token", "editor")
                .bodyValue(Map.of("name", "仅改名称", "controlRev", created.controlRev(), "state", "started",
                                  "modelVersion", 9, "modelMeta", "override", "creatorId", "viewer"))
                .exchange().expectStatus().isOk();
            var row = db.getBean(VisualFlowStore.class).instances.findById(created.id()).block();
            assertEquals("仅改名称", row.getName());
            assertEquals("editor", row.getCreatorId());
            assertEquals("disable", row.getState().name());
            assertEquals(0, row.getModelVersion());
            assertNull(row.getModelMeta());
            http.post().uri(url).header("X-Access-Token", "editor").bodyValue(flow)
                .exchange().expectStatus().isOk().expectBody().jsonPath("$.rev").isNotEmpty();
            http.post().uri(url).header("X-Access-Token", "editor").bodyValue(flow)
                .exchange().expectStatus().isEqualTo(409);
        }
    }
}
