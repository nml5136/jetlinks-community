package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.authorization.simple.SimpleAuthentication;
import org.hswebframework.web.authorization.simple.SimplePermission;
import org.hswebframework.web.authorization.simple.SimpleUser;
import org.jetlinks.community.gateway.external.Message;
import org.jetlinks.community.gateway.external.SubscribeRequest;
import org.jetlinks.community.gateway.external.SubscriptionAuthorization;
import org.jetlinks.community.rule.engine.messaging.RuleEngineSubscriptionProvider;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.rule.engine.api.RuleEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.jetlinks.community.rule.engine.visual.VisualDeploymentService.Action.*;
import static org.junit.jupiter.api.Assertions.*;

@Isolated
class VisualDiagnosticsTest {
    private static final Duration WAIT = Duration.ofSeconds(10);

    @Test
    @Timeout(25)
    void rechecksSessionRejectsWildcardsAndDropsExcessWithoutLeakingRawData() {
        try (var db = VisualFlowIntegrationTest.context()) {
            var store = db.getBean(VisualFlowStore.class);
            var flows = db.getBean(VisualFlowService.class);
            var versions = db.getBean(VisualVersionService.class);
            var deployments = db.getBean(VisualDeploymentService.class);
            var runs = db.getBean(VisualRunRegistry.class);
            var stream = db.getBean(VisualDiagnosticStream.class);
            var provider = new RuleEngineSubscriptionProvider(db.getBean(EventBus.class));
            provider.setVisualDiagnostics(stream);
            String graph = """
                [{"id":"page","type":"tab"},{"id":"tick","type":"timer","z":"page","cron":"0 0 0 * * ?","wires":[["out"]]},
                {"id":"out","type":"visual-trace","z":"page","wires":[]}]
                """;
            var flow = flows.create("author", new Metadata("测试", "", null), store.parser.read(graph)).block(WAIT);
            String id = flow.id();
            versions.submit(id, "author", new Submission(flow.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deployments.execute(id, "op", publish, new Control("one", flow.controlRev(), 0, 1)).block(WAIT);
            var row = flows.describe(id).block(WAIT);
            deployments.execute(id, "op", start, new Control("two", row.controlRev(), 1, 1)).block(WAIT);
            var job = db.getBean(RuleEngine.class).getTasks(id).filter(task -> task.getJob().getNodeId().equals("out"))
                        .single().block(WAIT).getJob();
            var auth = new SimpleAuthentication();
            auth.setUser(SimpleUser.builder().id("viewer").username("viewer").name("查看员").build());
            auth.setPermissions(List.of(SimplePermission.builder().id("rule-instance").actions(Set.of("query", "debug")).build()));
            var allowed = new AtomicBoolean(true);
            SubscriptionAuthorization refresh = () -> allowed.get() ? Mono.just(auth) : Mono.empty();
            String prefix = "/rule-engine/" + id + "/";
            var request = SubscribeRequest.builder().authentication(auth).id("req")
                .topic(prefix + "out/event/result").parameter(Map.of("version", 1, "after", 0)).build();
            for (String path : List.of("*/event/result", "out/event/**", "missing/event/result",
                "out/logger/debug", "out/event/input", "out/../event/result")) {
                var denied = SubscribeRequest.builder().id("req").authentication(auth).topic(prefix + path)
                    .parameter(Map.of("version", 1)).build();
                assertEquals(Message.Type.error, provider.subscribe(denied)
                    .contextWrite(ctx -> ctx.put(SubscriptionAuthorization.class, refresh)).single().block(WAIT).getType());
            }
            assertEquals(Message.Type.error, provider.subscribe(request).single().block(WAIT).getType());
            assertEquals(0, stream.size());
            for (int i = 1; i <= 2200; i++) {
                runs.record(job, "result", Map.of("value", i, "private", "redacted"));
            }
            var live = provider.subscribe(request).contextWrite(ctx -> ctx.put(SubscriptionAuthorization.class, refresh));
            StepVerifier.create(live).assertNext(message -> {
                assertEquals(Message.Type.result, message.getType());
                assertEquals("req", message.getRequestId());
                var page = assertInstanceOf(Map.class, message.getPayload());
                assertEquals(true, page.get("gap"));
                assertEquals(50, ((List<?>) page.get("events")).size());
                assertEquals(1998, page.get("dropped"));
                assertFalse(page.toString().contains("redacted"));
                assertEquals(1, stream.size());
                allowed.set(false);
            }).assertNext(message -> assertEquals(Message.Type.error, message.getType())).expectComplete().verify(WAIT);
            assertEquals(0, stream.size());
            allowed.set(true);
            for (int i = 0; i < 3; i++) {
                StepVerifier.create(live).expectNextCount(1).thenCancel().verify(WAIT);
                assertEquals(0, stream.size());
            }
            // 重连时新进程的序号可能已超过原游标。先核对运行代次，再用本代数据补齐有界窗口。
            var stale = SubscribeRequest.builder().authentication(auth).id("reconnect")
                .topic(prefix + "out/event/result")
                .parameter(Map.of("version", 1, "after", 2199, "runId", "previous")).build();
            var page = assertInstanceOf(Map.class, provider.subscribe(stale)
                .contextWrite(ctx -> ctx.put(SubscriptionAuthorization.class, refresh)).next().block(WAIT).getPayload());
            assertEquals(true, page.get("gap"));
            assertEquals(50, ((List<?>) page.get("events")).size());
            assertEquals(0, stream.size());
            var viewer = new SimpleAuthentication();
            viewer.setUser(auth.getUser());
            viewer.setPermissions(List.of(SimplePermission.builder().id("rule-instance").actions(Set.of("query")).build()));
            request.setAuthentication(viewer);
            assertEquals(Message.Type.error, provider.subscribe(request)
                .contextWrite(ctx -> ctx.put(SubscriptionAuthorization.class, refresh)).single().block(WAIT).getType());
            var latest = flows.describe(id).block(WAIT);
            deployments.execute(id, "op", stop, new Control("stop", latest.controlRev(), 1, 1)).block(WAIT);
            assertEquals(0, stream.size());
        }
    }
}
