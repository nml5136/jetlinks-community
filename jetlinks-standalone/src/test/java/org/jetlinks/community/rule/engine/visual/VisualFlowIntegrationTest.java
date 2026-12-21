package org.jetlinks.community.rule.engine.visual;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.web.api.crud.entity.QueryParamEntity;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.EasyormConfiguration;
import org.hswebframework.web.crud.configuration.EntityFactoryConfiguration;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.dictionary.DictionaryColumnCustomizer;
import org.jetlinks.community.rule.engine.enums.RuleInstanceState;
import org.jetlinks.community.rule.engine.executor.TimerTaskExecutorProvider;
import org.jetlinks.community.rule.engine.io.EventBusRuleIOManager;
import org.jetlinks.community.rule.engine.repository.LocalTaskSnapshotRepository;
import org.jetlinks.community.rule.engine.entity.TaskSnapshotEntity;
import org.jetlinks.community.rule.engine.entity.SceneEntity;
import org.jetlinks.community.rule.engine.configuration.SpringClusterWorker;
import org.jetlinks.community.rule.engine.scene.SceneProviders;
import org.jetlinks.community.rule.engine.scene.SceneRule;
import org.jetlinks.community.rule.engine.scene.SceneTaskExecutorProvider;
import org.jetlinks.community.rule.engine.scene.Trigger;
import org.jetlinks.community.rule.engine.scene.internal.triggers.ManualTriggerProvider;
import org.hswebframework.web.crud.events.EntityPrepareCreateEvent;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.jetlinks.core.cluster.ClusterManager;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.core.event.Subscription;
import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.RuleEngine;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.task.Task;
import org.jetlinks.rule.engine.api.task.TaskSnapshot;
import org.jetlinks.rule.engine.cluster.ClusterRuleEngine;
import org.jetlinks.rule.engine.cluster.SchedulerRegistry;
import org.jetlinks.rule.engine.condition.DefaultConditionEvaluator;
import org.jetlinks.rule.engine.defaults.LocalScheduler;
import org.jetlinks.supports.event.InternalEventBus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.reactive.TransactionCallback;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.jetlinks.community.rule.engine.visual.VisualDeploymentService.Action.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@Isolated
class VisualFlowIntegrationTest {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final String GRAPH = """
        [{"id":"external","type":"tab","label":"测试"},
         {"id":"timer","z":"external","type":"timer","cron":"0/10 * * * * ?","wires":[["out"]]},
         {"id":"out","z":"external","type":"visual-trace","wires":[]}]
        """;

    @TestConfiguration(proxyBeanMethods = false)
    @EnableEasyormRepository("org.jetlinks.community.rule.engine.entity")
    @Import({EntityFactoryConfiguration.class, EasyormConfiguration.class, DictionaryColumnCustomizer.class,
             VisualRuleConfiguration.class, VisualStorageConfiguration.class, VisualFlowStore.class,
             VisualFlowService.class, VisualVersionService.class, VisualDeploymentService.class,
             TimerTaskExecutorProvider.class})
    static class Database {
        @Bean
        ConnectionFactory connectionFactory() {
            return ConnectionFactories.get("r2dbc:h2:mem:///" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        }

        @Bean
        ReactiveTransactionManager transactionManager(ConnectionFactory factory) {
            return new R2dbcTransactionManager(factory);
        }

        @Bean
        TransactionalOperator transactions(ReactiveTransactionManager manager) {
            return TransactionalOperator.create(manager);
        }

        @Bean
        EventBus eventBus() {
            return new InternalEventBus();
        }

        @Bean(destroyMethod = "dispose")
        LocalScheduler scheduler() {
            return new LocalScheduler("station");
        }

        @Bean
        SceneTaskExecutorProvider scenes(EventBus bus) {
            return new SceneTaskExecutorProvider(bus, data -> Mono.just(true));
        }

        @Bean
        SpringClusterWorker worker(EventBus bus, VisualRunRegistry runs, ApplicationContext context) {
            var io = new EventBusRuleIOManager(bus, new DefaultConditionEvaluator(), mock(ClusterManager.class), runs);
            return new SpringClusterWorker("test", "worker", bus, io, context);
        }

        @Bean
        RuleEngine engine(LocalScheduler scheduler, SpringClusterWorker worker,
                          ReactiveRepository<TaskSnapshotEntity, String> snapshots) {
            scheduler.addWorker(worker);
            var registry = mock(SchedulerRegistry.class);
            when(registry.getSchedulers()).thenReturn(Flux.just(scheduler));
            return new ClusterRuleEngine(registry, new LocalTaskSnapshotRepository(snapshots));
        }
    }

    static AnnotationConfigApplicationContext context() {
        var db = new AnnotationConfigApplicationContext();
        db.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
            "rule.engine.visual.enabled", "true", "rule.engine.visual.runtime-enabled", "true")));
        db.register(Database.class, R2dbcSqlExecutorConfiguration.class);
        db.refresh();
        return db;
    }

    @Test
    @Timeout(30)
    void existingManualSceneStillExecutesExactlyOnceWhileAFlowIsStartedAndStopped() {
        try (var db = context()) {
            if (SceneProviders.getTriggerProvider(ManualTriggerProvider.PROVIDER).isEmpty()) {
                SceneProviders.register(new ManualTriggerProvider());
            }
            var scene = new SceneRule();
            scene.setId("legacy-scene");
            scene.setName("原有手动场景");
            scene.setTrigger(Trigger.manual());
            var engine = db.getBean(RuleEngine.class);
            var rule = scene.toModel().block(WAIT);
            var hits = new AtomicInteger();
            var watcher = db.getBean(EventBus.class).subscribe(Subscription.builder().subscriberId("scene-test")
                .topics("/scene/rule/" + scene.getId()).local().build(), payload -> Mono.fromRunnable(hits::incrementAndGet));
            try {
                engine.startRule(scene.getId(), rule).then().block(WAIT);
                var task = engine.getTasks(scene.getId()).single().block(WAIT);
                assertFalse(VisualRunRegistry.isVisual(task.getJob()));
                assertEquals(scene.getId(), VisualRunRegistry.channel(task.getJob()));
                task.execute(RuleData.create(new HashMap<>(Map.of("value", 42)))).block(WAIT);
                assertEquals(1, hits.get());
                var flows = db.getBean(VisualFlowService.class);
                var versions = db.getBean(VisualVersionService.class);
                var deploy = db.getBean(VisualDeploymentService.class);
                var row = flows.create("maker", new Metadata("独立的规则编排", "", null),
                    db.getBean(NodeRedRuleModelParserStrategy.class).read(GRAPH)).block(WAIT);
                String id = row.id();
                versions.submit(id, "maker", new Submission(row.rev(), null, "", 0)).block(WAIT);
                versions.review(id, "checker", new Review(1, true, "")).block(WAIT);
                for (var action : List.of(publish, start, stop)) {
                    var info = flows.describe(id).block(WAIT);
                    var control = new Control(action.name(), info.controlRev(), info.modelVersion(), 1);
                    assertEquals("done", deploy.execute(id, "op", action, control).block(WAIT).getPhase());
                    assertEquals(Task.State.running, task.getState().block(WAIT));
                    task.execute(RuleData.create(new HashMap<>(Map.of("value", 42)))).block(WAIT);
                }
                assertEquals(4, hits.get());
                assertEquals(1, engine.getTasks(scene.getId()).count().block(WAIT));
                assertThrows(BusinessException.class, () -> flows.describe(scene.getId()).block(WAIT));
                assertEquals(1, flows.query(QueryParamEntity.of()).block(WAIT).getTotal());
            } finally {
                watcher.dispose();
                engine.shutdown(scene.getId()).block(WAIT);
            }
        }
    }

    @Test
    @Timeout(30)
    void editingAndControlAreOptimisticAndFailuresKeepThePublishedVersion() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deploy = db.getBean(VisualDeploymentService.class);
            var created = flow.create("author", new Metadata("并发验证", "", null), store.parser.read(GRAPH)).block(WAIT);
            String id = created.id();
            var edit = flow.flow(id, true).block(WAIT);
            var results = Flux.range(0, 2)
                .flatMap(i -> flow.save(id, "author", edit).subscribeOn(Schedulers.boundedElastic()).materialize())
                .collectList().block(WAIT);
            assertEquals(1, results.stream().filter(signal -> signal.isOnNext()).count());
            Throwable conflict = results.stream().filter(signal -> signal.isOnError()).findFirst().orElseThrow().getThrowable();
            assertEquals(409, assertInstanceOf(BusinessException.class, conflict).getStatus());
            var rev = flow.flow(id, true).block(WAIT).rev();
            versions.submit(id, "author", new Submission(rev, null, "", 0)).block(WAIT);
            assertEquals(0, versions.list(id, false).count().block(WAIT));
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            assertThrows(BusinessException.class, () -> deploy.execute(id, "op", publish,
                new Control("missing", created.controlRev(), null, 1)).block(WAIT));
            var published = deploy.execute(id, "op", publish, new Control("first", created.controlRev(), 0, 1)).block(WAIT);
            assertEquals("done", published.getPhase());
            assertEquals(0, deploy.tasks(id).count().block(WAIT));
            var command = new Control("start", flow.describe(id).block(WAIT).controlRev(), 1, 1);
            store.settings.setRuntimeEnabled(false);
            assertThrows(BusinessException.class, () -> deploy.execute(id, "op", start, command).block(WAIT));
            assertEquals(1, store.operations.createQuery().count().block(WAIT));
            store.settings.setRuntimeEnabled(true);
            var broken = mock(RuleEngine.class);
            when(broken.getTasks(id)).thenReturn(Flux.empty());
            when(broken.startRule(eq(id), any())).thenReturn(Flux.error(new IllegalStateException("Test scheduler failure")));
            var failure = new VisualDeploymentService(store, db.getBean(VisualRunRegistry.class), broken);
            var failed = failure.execute(id, "op", start, command).block(WAIT);
            assertEquals("failed", failed.getPhase());
            assertEquals(failed.getId(), failure.execute(id, "op", start, command).block(WAIT).getId());
            verify(broken, times(1)).startRule(eq(id), any());
            assertEquals(RuleInstanceState.disable, flow.describe(id).block(WAIT).state());
            assertEquals(rev, flow.flow(id, false).block(WAIT).rev());
            assertThrows(BusinessException.class, () -> deploy.execute(id, "op", start,
                new Control("stale", command.controlRev(), 1, 1)).block(WAIT));
            var scene = new SceneEntity();
            scene.setId(id);
            var collision = new EntityPrepareCreateEvent<>(List.of(scene), SceneEntity.class);
            store.creatingScenes(collision);
            assertThrows(BusinessException.class, () -> Mono.from(collision.getAsync()).block(WAIT));
        }
    }

    @Test
    @Timeout(30)
    void changingAnApprovedDeviceMappingRequiresAnotherIndependentReview() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deploy = db.getBean(VisualDeploymentService.class);
            var motor = new VisualRuleProperties.Source("pump", "m1", "temperature", "电机温度", "℃");
            var replacement = new VisualRuleProperties.Source("pump", "m2", "temperature", "电机温度", "℃");
            var graph = store.parser.read("""
                [{"id":"page","type":"tab"},
                 {"id":"in","z":"page","type":"device-property","source":"motor","wires":[["out"]]},
                 {"id":"out","z":"page","type":"visual-trace","wires":[]}]
                """);
            assertFalse(flow.preflight(graph).valid());
            store.settings.setSources(Map.of("motor", motor));
            var created = flow.create("author", new Metadata("测点映射", "", null), graph).block(WAIT);
            String id = created.id();
            var submit = new Submission(created.rev(), null, "试点", 0);
            versions.submit(id, "operator", submit).block(WAIT);
            assertEquals(409, assertThrows(BusinessException.class, () ->
                versions.submit(id, "operator", submit).block(WAIT)).getStatus());
            assertThrows(BusinessException.class, () -> versions.review(id, "author", new Review(1, true, "")).block(WAIT));
            versions.review(id, "checker", new Review(1, true, "")).block(WAIT);
            store.settings.setSources(Map.of("motor", replacement));
            var stale = VisualFlowStore.JSON.valueToTree(versions.detail(id, 1, true).block(WAIT));
            assertEquals(false, stale.path("mappingCurrent").booleanValue());
            assertEquals("motor", stale.path("resources").path(0).path("alias").asText());
            assertFalse(stale.toString().contains("m1") || stale.toString().contains("m2"));
            assertEquals(422, assertThrows(BusinessException.class, () -> deploy.execute(id, "operator", publish,
                new Control("mapped", created.controlRev(), 0, 1)).block(WAIT)).getStatus());
            assertEquals(0, deploy.tasks(id).count().block(WAIT));
            assertEquals(2, versions.submit(id, "operator", submit).block(WAIT).version());
            versions.review(id, "checker", new Review(2, false, "待检查")).block(WAIT);
            assertEquals(3, versions.submit(id, "operator", submit).block(WAIT).version());
            versions.review(id, "checker", new Review(3, true, "")).block(WAIT);
            assertEquals("done", deploy.execute(id, "operator", publish,
                new Control("accepted", created.controlRev(), 0, 3)).block(WAIT).getPhase());
            assertFalse(flow.describe(id).block(WAIT).accepting());
            assertFalse(flow.flow(id, false).block(WAIT).flows().toString().contains("m2"));
            store.settings.setSources(Map.of("motor", motor));
            var update = versions.submit(id, "operator", new Submission(created.rev(), null, "恢复原测点", 3)).block(WAIT);
            var detail = VisualFlowStore.JSON.valueToTree(versions.detail(id, update.version(), true).block(WAIT));
            assertTrue(detail.path("mappingCurrent").asBoolean());
            assertEquals("reassigned", detail.path("resources").path(0).path("change").asText());
            var publicView = VisualFlowStore.JSON.valueToTree(versions.detail(id, 3, false).block(WAIT));
            assertTrue(publicView.path("resources").isEmpty());
            assertFalse(publicView.toString().contains("m2"));
        }
    }

    @Test
    @Timeout(30)
    void missingExecutorOnRestartDoesNotRunAPartialGraphOrSilentlyResumeLater() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deploy = db.getBean(VisualDeploymentService.class);
            var created = flow.create("author", new Metadata("执行器缺失", "", null), store.parser.read(GRAPH)).block(WAIT);
            String id = created.id();
            versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deploy.execute(id, "op", publish, new Control("publish", created.controlRev(), 0, 1)).block(WAIT);
            deploy.execute(id, "op", start, new Control("start", flow.describe(id).block(WAIT).controlRev(), 1, 1)).block(WAIT);
            var engine = db.getBean(RuleEngine.class);
            engine.shutdown(id).block(WAIT);

            var reduced = spy(store);
            doReturn(Set.of("timer")).when(reduced).supported();
            new VisualDeploymentService(reduced, db.getBean(VisualRunRegistry.class), engine).recover().block(WAIT);
            var row = flow.describe(id).block(WAIT);
            assertEquals(RuleInstanceState.disable, row.state());
            assertEquals(1, row.modelVersion());
            assertNull(row.pending());
            assertFalse(row.accepting());
            assertEquals("failed", deploy.logs(id, 0, 10).filter(op -> "system-recovery".equals(op.getActorId()))
                .single().block(WAIT).getPhase());
            deploy.recover().block(WAIT);
            assertEquals(0, deploy.tasks(id).count().block(WAIT));
            deploy.execute(id, "op", start, new Control("restart", row.controlRev(), 1, 1)).block(WAIT);
            assertEquals(2, deploy.tasks(id).count().block(WAIT));
        }
    }

    @Test
    @Timeout(30)
    void lostAcknowledgementAfterReservationOrFinalCommitNeverLeavesAPendingOperation() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deploy = db.getBean(VisualDeploymentService.class);
            var created = flow.create("author", new Metadata("提交结果未知", "", null), store.parser.read(GRAPH)).block(WAIT);
            String id = created.id();
            versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deploy.execute(id, "op", publish, new Control("publish", created.controlRev(), 0, 1)).block(WAIT);
            for (int lost : List.of(2, 1)) {
                // Let the real H2 transaction commit. Lose only the completion signal seen by its caller.
                var commits = new AtomicInteger();
                var uncertain = new TransactionalOperator() {
                    @Override
                    public <T> Flux<T> execute(TransactionCallback<T> callback) {
                        return store.transactions.execute(callback).concatWith(Flux.defer(() ->
                            commits.incrementAndGet() == lost ? Flux.error(new IllegalStateException("ack lost")) : Flux.empty()));
                    }
                };
                var wrapped = new VisualFlowStore(store.instances, store.scenes, store.projections, store.actions,
                    store.drafts, store.versions, store.operations, uncertain, store.parser, store.settings, store.executors);
                var control = new VisualDeploymentService(wrapped, db.getBean(VisualRunRegistry.class), db.getBean(RuleEngine.class));
                var command = new Control("start-" + lost, flow.describe(id).block(WAIT).controlRev(), 1, 1);
                var result = control.execute(id, "op", start, command).block(WAIT);
                assertEquals("done", result.getPhase(), "commit " + lost);
                assertEquals(result.getId(), deploy.execute(id, "op", start, command).block(WAIT).getId());
                var actual = flow.describe(id).block(WAIT);
                assertNull(actual.pending());
                assertTrue(actual.accepting());
                assertEquals(2, deploy.tasks(id).count().block(WAIT));
                deploy.execute(id, "op", stop, new Control("stop-" + lost, actual.controlRev(), 1, 1)).block(WAIT);
                assertEquals(0, deploy.tasks(id).count().block(WAIT));
            }
        }
    }

    @Test
    @Timeout(30)
    void aStopDuringPublicationCancelsTheCandidateAndSurvivesProcessLoss() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deploy = db.getBean(VisualDeploymentService.class);
            var engine = db.getBean(RuleEngine.class);
            var created = flow.create("author", new Metadata("停用优先", "", null), store.parser.read(GRAPH)).block(WAIT);
            String id = created.id();
            versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deploy.execute(id, "op", publish, new Control("publish", created.controlRev(), 0, 1)).block(WAIT);
            var draft = flow.flow(id, true).block(WAIT);
            var updated = flow.save(id, "author", draft).block(WAIT);
            versions.submit(id, "author", new Submission(updated.rev(), null, "", 1)).block(WAIT);
            versions.review(id, "reviewer", new Review(2, true, "")).block(WAIT);
            for (boolean crash : List.of(false, true)) {
                deploy.execute(id, "op", start, new Control("start-" + crash,
                    flow.describe(id).block(WAIT).controlRev(), 1, 1)).block(WAIT);
                var rev = flow.describe(id).block(WAIT).controlRev();
                var shutdown = Sinks.empty();
                var resume = Sinks.empty();
                var slow = mock(RuleEngine.class);
                when(slow.getTasks(id)).thenAnswer(ignore -> engine.getTasks(id));
                when(slow.shutdown(id)).thenAnswer(ignore -> engine.shutdown(id)
                    .doOnSuccess(done -> shutdown.tryEmitEmpty()).then(resume.asMono()).then());
                var active = new VisualDeploymentService(store, db.getBean(VisualRunRegistry.class), slow);
                var publishing = active.execute(id, "op", publish, new Control("switch-" + crash, rev, 1, 2)).toFuture();
                shutdown.asMono().block(WAIT);
                var command = new Control("stop-" + crash, rev, 1, 1);
                try {
                    var stopRequest = active.execute(id, "duty", stop, command).block(WAIT);
                    assertEquals("pending", stopRequest.getPhase());
                    assertEquals(stopRequest.getId(), active.execute(id, "duty", stop, command).block(WAIT).getId());
                    assertFalse(flow.describe(id).block(WAIT).accepting());
                    if (crash) {
                        var cold = new VisualDeploymentService(store, new VisualRunRegistry(), engine);
                        cold.recover().block(WAIT);
                        assertEquals("done", cold.operation(id, stopRequest.getId()).block(WAIT).getPhase());
                    }
                } finally {
                    resume.tryEmitEmpty();
                }
                assertEquals("failed", Mono.fromFuture(publishing).block(WAIT).getPhase());
                verify(slow, never()).startRule(eq(id), any());
                assertEquals("done", active.execute(id, "duty", stop, command).block(WAIT).getPhase());
                var row = flow.describe(id).block(WAIT);
                assertEquals(1, row.modelVersion());
                assertEquals(RuleInstanceState.disable, row.state());
                assertNull(row.pending());
                assertEquals(0, engine.getTasks(id).count().block(WAIT));
                assertNull(store.version(id, 2).block(WAIT).getPublishedAt());
                assertThrows(BusinessException.class, () -> active.execute(id, "duty", stop,
                    new Control("stale-" + crash, rev, 1, 1)).block(WAIT));
            }
        }
    }

    @Test
    @Timeout(30)
    void stopWhileCandidateTasksAreReadyPreventsTheFinalCommit() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deploy = db.getBean(VisualDeploymentService.class);
            var engine = db.getBean(RuleEngine.class);
            var created = flow.create("author", new Metadata("确认前停用", "", null), store.parser.read(GRAPH)).block(WAIT);
            String id = created.id();
            versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deploy.execute(id, "op", publish, new Control("publish", created.controlRev(), 0, 1)).block(WAIT);
            for (boolean crash : List.of(true, false)) {
                var rev = flow.describe(id).block(WAIT).controlRev();
                var staged = Sinks.empty();
                var resume = Sinks.empty();
                var slow = mock(RuleEngine.class);
                when(slow.getTasks(id)).thenAnswer(ignore -> engine.getTasks(id));
                when(slow.shutdown(id)).thenAnswer(ignore -> engine.shutdown(id));
                when(slow.startRule(eq(id), any())).thenAnswer(call -> engine.startRule(id, call.getArgument(1))
                    .doOnComplete(staged::tryEmitEmpty).concatWith(resume.asMono().thenMany(Flux.empty())));
                var active = new VisualDeploymentService(store, db.getBean(VisualRunRegistry.class), slow);
                var startRequest = active.execute(id, "op", start, new Control("start-" + crash, rev, 1, 1)).toFuture();
                staged.asMono().block(WAIT);
                var command = new Control("stop-" + crash, rev, 1, 1);
                try {
                    assertEquals(2, active.tasks(id).count().block(WAIT));
                    assertFalse(flow.describe(id).block(WAIT).accepting());
                    var stopRequest = active.execute(id, "duty", stop, command).block(WAIT);
                    assertEquals("pending", stopRequest.getPhase());
                    if (crash) {
                        var cold = new VisualDeploymentService(store, new VisualRunRegistry(), engine);
                        cold.recover().block(WAIT);
                        assertEquals(0, cold.tasks(id).count().block(WAIT));
                        assertEquals("done", cold.operation(id, stopRequest.getId()).block(WAIT).getPhase());
                    }
                } finally {
                    resume.tryEmitEmpty();
                }
                assertEquals("failed", Mono.fromFuture(startRequest).block(WAIT).getPhase());
                assertEquals("done", active.execute(id, "duty", stop, command).block(WAIT).getPhase());
                assertEquals(0, deploy.tasks(id).count().block(WAIT));
                assertFalse(flow.describe(id).block(WAIT).accepting());
                assertEquals(RuleInstanceState.disable, flow.describe(id).block(WAIT).state());
            }
        }
    }

    @Test
    @Timeout(30)
    void startupScanDistinguishesALiveOperationFromAnInterruptedStop() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deploy = db.getBean(VisualDeploymentService.class);
            var engine = db.getBean(RuleEngine.class);
            var created = flow.create("author", new Metadata("启停验证", "", null), store.parser.read(GRAPH)).block(WAIT);
            String id = created.id();
            versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deploy.execute(id, "op", publish, new Control("publish", created.controlRev(), 0, 1)).block(WAIT);
            deploy.execute(id, "op", start, new Control("start", flow.describe(id).block(WAIT).controlRev(), 1, 1)).block(WAIT);
            assertEquals(2, deploy.tasks(id).count().block(WAIT));

            // Hold just the scheduler acknowledgement. The database already contains the stop intent.
            var stopped = Sinks.empty();
            var acknowledge = Sinks.empty();
            var slow = mock(RuleEngine.class);
            when(slow.getTasks(id)).thenAnswer(ignore -> engine.getTasks(id));
            when(slow.shutdown(id)).thenAnswer(ignore -> engine.shutdown(id)
                .doOnSuccess(done -> stopped.tryEmitEmpty()).then(acknowledge.asMono()).then());
            var active = new VisualDeploymentService(store, db.getBean(VisualRunRegistry.class), slow);
            var command = new Control("stop", flow.describe(id).block(WAIT).controlRev(), 1, 1);
            var first = active.execute(id, "op", stop, command).toFuture();
            stopped.asMono().block(WAIT);
            try {
                active.recover().block(WAIT);
                var pending = active.execute(id, "op", stop, command).block(WAIT);
                assertEquals("pending", pending.getPhase());
                assertEquals(pending.getId(), flow.describe(id).block(WAIT).pending());
                assertFalse(flow.describe(id).block(WAIT).accepting());
                assertEquals(409, assertThrows(BusinessException.class, () -> active.execute(id, "op", start,
                    new Control("competing", command.controlRev(), 1, 1)).block(WAIT)).getStatus());
                verify(slow, times(1)).shutdown(id);

                // A fresh process has no local operations. The interrupted stop must never restart v1.
                var cold = new VisualDeploymentService(store, new VisualRunRegistry(), engine);
                cold.recover().block(WAIT);
                assertEquals("failed", cold.operation(id, pending.getId()).block(WAIT).getPhase());
                assertEquals(RuleInstanceState.disable, flow.describe(id).block(WAIT).state());
                assertNull(flow.describe(id).block(WAIT).pending());
                assertEquals(1, flow.describe(id).block(WAIT).modelVersion());
                assertEquals(0, cold.tasks(id).count().block(WAIT));
            } finally {
                acknowledge.tryEmitEmpty();
            }
            assertEquals("failed", Mono.fromFuture(first).block(WAIT).getPhase());
            assertEquals(RuleInstanceState.disable, flow.describe(id).block(WAIT).state());
        }
    }

    @Test
    void coldStartIgnoresOldVisualSnapshotsAndKeepsSceneTasks() {
        try (var db = context()) {
            var repo = db.getBeanProvider(org.springframework.core.ResolvableType.forClassWithGenerics(
                ReactiveRepository.class, TaskSnapshotEntity.class, String.class));
            @SuppressWarnings("unchecked")
            var snapshots = (ReactiveRepository<TaskSnapshotEntity, String>) repo.getObject();
            var repository = new LocalTaskSnapshotRepository(snapshots);
            var scene = snapshot("existing", "scene");
            var visual = snapshot("vf-" + VisualFlowStore.token(), "node-red");
            visual.getJob().setRuleConfiguration(Map.of(VisualRunRegistry.RUN, "old"));
            repository.saveTaskSnapshots(Flux.just(scene, visual)).block(WAIT);
            assertEquals(1, snapshots.createQuery().count().block(WAIT));
            snapshots.insert(TaskSnapshotEntity.of(visual)).block(WAIT);
            assertEquals(List.of("existing"), repository.findBySchedulerId("station")
                .map(TaskSnapshot::getInstanceId).collectList().block(WAIT));
            assertEquals(0, repository.findByInstanceId(visual.getInstanceId()).count().block(WAIT));
            assertEquals(1, repository.findAllTask().count().block(WAIT));
        }
    }

    private static TaskSnapshot snapshot(String id, String type) {
        var snapshot = new TaskSnapshot();
        var job = new ScheduleJob();
        job.setInstanceId(id);
        job.setModelType(type);
        job.setNodeId("timer");
        job.setExecutor("timer");
        snapshot.setJob(job);
        snapshot.setId(id);
        snapshot.setInstanceId(id);
        snapshot.setSchedulerId("station");
        snapshot.setWorkerId("worker");
        snapshot.setState(Task.State.running);
        return snapshot;
    }

    @Test
    @Timeout(30)
    void injectedFlowRunsOnlyOnItsActiveVersionAndStopsAllWatchers() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var versions = db.getBean(VisualVersionService.class);
            var deployments = db.getBean(VisualDeploymentService.class);
            var parser = db.getBean(NodeRedRuleModelParserStrategy.class);
            var created = flow.create("author", new Metadata("手动执行", "", null), parser.read("""
                [{"id":"test","type":"tab","label":"运行"},
                 {"id":"in","type":"inject","z":"test","payload":"30","payloadType":"number","wires":[["calculate","invalid"]]},
                 {"id":"calculate","type":"function","z":"test","func":"value * 2 + 1","wires":[["send"]]},
                 {"id":"send","type":"link out","link":"receive","z":"test","wires":[]},
                 {"id":"receive","type":"link in","z":"test","wires":[["result"]]},
                 {"id":"result","type":"debug","z":"test","wires":[]},
                 {"id":"invalid","type":"function","func":"value / 0","z":"test","wires":[[]]},
                 {"id":"fail","type":"catch","watch":"invalid","z":"test","wires":[["failed"]]},
                 {"id":"failed","type":"debug","z":"test","wires":[]},
                 {"id":"complete","type":"complete","watch":"calculate","z":"test","wires":[["ok"]]},
                 {"id":"ok","type":"debug","z":"test","wires":[]}]
                """)).block(WAIT);
            var id = created.id();
            versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deployments.execute(id, "op", publish, new Control("pub", created.controlRev(), 0, 1)).block(WAIT);
            assertThrows(BusinessException.class, () -> flow.inject(id, "in", 1).block(WAIT));
            deployments.execute(id, "op", start,
                new Control("begin", flow.describe(id).block(WAIT).controlRev(), 1, 1)).block(WAIT);
            assertThrows(BusinessException.class, () -> flow.inject(id, "in", 2).block(WAIT));
            assertThrows(BusinessException.class, () -> flow.inject(id, "calculate", 1).block(WAIT));
            flow.inject(id, "in", 1).block(WAIT);
            var results = Flux.interval(Duration.ZERO, Duration.ofMillis(25))
                .concatMap(tick -> deployments.events(id, 0, 32))
                .filter(events -> events.stream().filter(event -> "result".equals(event.outcome())).count() == 3)
                .next().block(WAIT);
            assertNotNull(results);
            for (String name : List.of("result", "ok", "failed")) {
                var record = results.stream().filter(event -> name.equals(event.nodeId())).findFirst().orElseThrow();
                assertEquals("result", record.outcome());
                assertEquals("failed".equals(name) ? 30 : 61, ((Number) record.summary().get("value")).intValue());
            }
            deployments.execute(id, "op", stop,
                new Control("end", flow.describe(id).block(WAIT).controlRev(), 1, 1)).block(WAIT);
            assertThrows(BusinessException.class, () -> flow.inject(id, "in", 1).block(WAIT));
            assertEquals(0, deployments.tasks(id).count().block(WAIT));
        }
    }

    @Test
    @Timeout(45)
    void jsRoutesOnlySelectedPortsHandlesErrorsAndStartsWithFreshState() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var versions = db.getBean(VisualVersionService.class);
            var deployments = db.getBean(VisualDeploymentService.class);
            var parser = db.getBean(NodeRedRuleModelParserStrategy.class);
            var created = flow.create("author", new Metadata("脚本验收", "", null), parser.read("""
                [{"id":"test","type":"tab","label":"脚本"},
                 {"id":"in","type":"inject","z":"test","payload":"22","payloadType":"number","wires":[["fn","bad"]]},
                 {"id":"fn","type":"function","z":"test","outputs":2,"func":"var count=0; handler.onMessage(function(m){return [null,{value:m.data.value+(++count)}]});","wires":[["wrong"],["right"]]},
                 {"id":"bad","type":"function","z":"test","func":"handler.onMessage(function(m){throw Error('stop')})","wires":[[]]},
                 {"id":"caught","type":"catch","watch":"bad","z":"test","wires":[["error"]]},
                 {"id":"error","type":"debug","z":"test","wires":[]},
                 {"id":"wrong","type":"debug","z":"test","wires":[]},
                 {"id":"right","type":"debug","z":"test","wires":[]}]
                """)).block(WAIT);
            var id = created.id();
            versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            versions.review(id, "reviewer", new Review(1, true, "")).block(WAIT);
            deployments.execute(id, "op", publish, new Control("pub", created.controlRev(), 0, 1)).block(WAIT);
            for (int pass = 1; pass <= 2; pass++) {
                deployments.execute(id, "op", start,
                    new Control("start" + pass, flow.describe(id).block(WAIT).controlRev(), 1, 1)).block(WAIT);
                flow.inject(id, "in", 1).block(WAIT);
                int expected = pass;
                var events = Flux.interval(Duration.ZERO, Duration.ofMillis(30))
                    .concatMap(t -> deployments.events(id, 0, 64))
                    .filter(list -> list.stream().filter(e -> "result".equals(e.outcome())).count() >= expected * 2L)
                    .next().block(WAIT);
                assertNotNull(events);
                assertTrue(events.stream().noneMatch(e -> "wrong".equals(e.nodeId())));
                assertEquals(pass, events.stream().filter(e -> "right".equals(e.nodeId())
                    && ((Number) e.summary().get("value")).intValue() == 23).count());
                assertEquals(pass, events.stream().filter(e -> "error".equals(e.nodeId())).count());
                deployments.execute(id, "op", stop,
                    new Control("stop" + pass, flow.describe(id).block(WAIT).controlRev(), 1, 1)).block(WAIT);
            }
        }
    }

    @Test
    @Timeout(45)
    void draftApprovalPublicationRecoveryAndRollback() {
        try (var db = context()) {
            var flow = db.getBean(VisualFlowService.class);
            var store = db.getBean(VisualFlowStore.class);
            var versions = db.getBean(VisualVersionService.class);
            var deployments = db.getBean(VisualDeploymentService.class);
            var parser = store.parser;
            var created = flow.create("author", new Metadata("测试", "", null), parser.read(GRAPH)).block(WAIT);
            assertNotNull(created);
            String id = created.id();
            var list = flow.query(QueryParamEntity.of()).block(WAIT);
            assertEquals(1, list.getTotal());
            assertEquals(RuleInstanceState.disable, list.getData().get(0).state());
            assertEquals(0, list.getData().get(0).modelVersion());
            assertNull(store.instances.findById(id).block(WAIT).getModelMeta());
            assertThrows(BusinessException.class, () -> flow.flow(id, false).block(WAIT));
            var submitted = versions.submit(id, "author", new Submission(created.rev(), null, "", 0)).block(WAIT);
            assertEquals(1, submitted.version());
            assertThrows(BusinessException.class, () -> versions.review(id, "author", new Review(1, true, "")).block(WAIT));
            assertThrows(BusinessException.class, () -> deployments.execute(id, "op", publish,
                new Control("denied", created.controlRev(), 0, 1)).block(WAIT));
            versions.review(id, "reviewer", new Review(1, true, "通过")).block(WAIT);
            var edit = new Flow(created.rev(), parser.copyTo(id, parser.read(GRAPH.replace("0/10", "0/30"))));
            var newer = flow.save(id, "author", edit).block(WAIT);
            assertThrows(BusinessException.class, () -> flow.save(id, "author", edit).block(WAIT));
            var first = new Control("publish-1", created.controlRev(), 0, 1);
            var published = deployments.execute(id, "op", publish, first).block(WAIT);
            assertEquals("done", published.getPhase());
            assertEquals(published.getId(), deployments.execute(id, "op", publish, first).block(WAIT).getId());
            assertThrows(BusinessException.class, () -> deployments.execute(id, "op", start, first).block(WAIT));
            assertEquals(newer.rev(), flow.flow(id, true).block(WAIT).rev());
            assertEquals(created.rev(), flow.flow(id, false).block(WAIT).rev());
            assertTrue(flow.query(QueryParamEntity.of()).block(WAIT).getData().get(0).dirty());
            var row = store.managed(id).block(WAIT);
            assertEquals("done", deployments.execute(id, "op", start,
                new Control("start-1", row.draft().getControlRev(), 1, 1)).block(WAIT).getPhase());
            assertEquals(2, deployments.tasks(id).count().block(WAIT));
            assertTrue(flow.describe(id).block(WAIT).accepting());
            assertThrows(BusinessException.class, () -> flow.delete(id, store.managed(id).block(WAIT).draft().getControlRev(),
                newer.rev()).block(WAIT));
            // Lose all in-memory tasks, then run the same recovery hook used at cold start.
            db.getBean(RuleEngine.class).shutdown(id).block(WAIT);
            deployments.recover().block(WAIT);
            assertEquals(2, deployments.tasks(id).filter(task -> task.version() == 1).count().block(WAIT));
            assertEquals("0/10 * * * * ?", db.getBean(RuleEngine.class).getTasks(id)
                .filter(task -> "timer".equals(task.getJob().getNodeId())).single().block(WAIT)
                .getJob().getConfiguration().get("cron"));
            versions.submit(id, "author", new Submission(newer.rev(), null, "", 1)).block(WAIT);
            versions.review(id, "reviewer", new Review(2, true, "")).block(WAIT);
            assertEquals("done", deployments.execute(id, "op", publish,
                new Control("publish-2", store.managed(id).block(WAIT).draft().getControlRev(), 1, 2)).block(WAIT).getPhase());
            assertEquals(2, deployments.tasks(id).filter(task -> task.version() == 2).count().block(WAIT));
            versions.submit(id, "author", new Submission(null, 1, "恢复上一次配置", 2)).block(WAIT);
            versions.review(id, "reviewer", new Review(3, true, "")).block(WAIT);
            assertEquals("done", deployments.execute(id, "op", rollback,
                new Control("rollback", store.managed(id).block(WAIT).draft().getControlRev(), 2, 3)).block(WAIT).getPhase());
            assertEquals(3, versions.list(id, false).count().block(WAIT));
            assertEquals(created.rev(), flow.flow(id, false).block(WAIT).rev());
            assertEquals("done", deployments.execute(id, "op", stop,
                new Control("stop", store.managed(id).block(WAIT).draft().getControlRev(), 3, 3)).block(WAIT).getPhase());
            assertEquals(0, deployments.tasks(id).count().block(WAIT));
            assertFalse(flow.query(QueryParamEntity.of()).block(WAIT).getData().get(0).accepting());
            flow.delete(id, store.managed(id).block(WAIT).draft().getControlRev(), newer.rev()).block(WAIT);
            assertEquals(0, flow.query(QueryParamEntity.of()).block(WAIT).getTotal());
            assertEquals(3, store.versions.createQuery().count().block(WAIT));
        }
    }
}
