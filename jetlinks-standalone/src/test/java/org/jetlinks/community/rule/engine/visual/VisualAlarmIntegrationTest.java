package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.authorization.ReactiveAuthenticationManager;
import org.hswebframework.web.authorization.simple.SimpleAuthentication;
import org.hswebframework.web.authorization.simple.SimplePermission;
import org.hswebframework.web.authorization.simple.SimpleUser;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.system.authorization.api.service.reactive.ReactiveUserService;
import org.jetlinks.community.PropertyConstants;
import org.jetlinks.community.notify.manager.configuration.VisualInboxConfiguration;
import org.jetlinks.community.notify.manager.entity.Notification;
import org.jetlinks.community.notify.manager.entity.NotificationEntity;
import org.jetlinks.community.notify.manager.entity.NotifySubscriberEntity;
import org.jetlinks.community.notify.manager.enums.SubscribeState;
import org.jetlinks.community.notify.manager.subscriber.channel.InsideMailChannelProvider;
import org.jetlinks.community.rule.engine.alarm.DefaultAlarmHandler;
import org.jetlinks.community.rule.engine.entity.*;
import org.jetlinks.community.rule.engine.enums.AlarmRecordState;
import org.jetlinks.community.rule.engine.enums.AlarmHandleState;
import org.jetlinks.community.rule.engine.enums.AlarmState;
import org.jetlinks.community.rule.engine.service.AlarmHandleHistoryService;
import org.jetlinks.community.rule.engine.service.AlarmHistoryService;
import org.jetlinks.community.rule.engine.service.AlarmRecordService;
import org.jetlinks.community.rule.engine.service.AlarmRuleBindService;
import org.jetlinks.community.rule.engine.visual.store.VisualReceipt;
import org.jetlinks.core.config.ConfigStorageManager;
import org.jetlinks.core.device.DeviceInfo;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.device.ProductInfo;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.core.event.Subscription;
import org.jetlinks.core.metadata.unit.UnifyUnit;
import org.jetlinks.rule.engine.api.RuleEngine;
import org.jetlinks.supports.config.InMemoryConfigStorageManager;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.ResolvableType;
import org.springframework.core.env.MapPropertySource;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.jetlinks.community.rule.engine.visual.VisualDeploymentService.Action.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Real scheduler, native alarm lifecycle and inbox transport. Only the physical device, account
 * directory and time-series store are test fixtures. A synchronous inbox consumer replaces the file buffer. */
@Isolated
@Timeout(40)
class VisualAlarmIntegrationTest {
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final String ALARM = "A-M01-TEST";
    private static final String RECORD = AlarmRecordEntity.generateId("M01", "device", ALARM);
    private static final String RECEIVER = "test-receiver";

    @TestConfiguration(proxyBeanMethods = false)
    @EnableEasyormRepository("org.jetlinks.community.notify.manager.entity")
    @Import({VisualFlowIntegrationTest.Database.class, R2dbcSqlExecutorConfiguration.class, AlarmRecordService.class,
        AlarmHandleHistoryService.class, AlarmRuleBindService.class, DefaultAlarmHandler.class,
        InsideMailChannelProvider.class, VisualInboxConfiguration.class})
    static class Station {
        @Bean
        DeviceRegistry registry() {
            return InMemoryDeviceRegistry.create();
        }

        @Bean
        ConfigStorageManager storage() {
            return new InMemoryConfigStorageManager();
        }

        @Bean
        AlarmHistoryService history() {
            var history = mock(AlarmHistoryService.class);
            when(history.save(any(AlarmHistoryInfo.class))).thenReturn(Mono.empty());
            return history;
        }

        @Bean
        ReactiveUserService users() {
            var users = mock(ReactiveUserService.class);
            when(users.countUser(any())).thenReturn(Mono.just(1));
            return users;
        }

        @Bean
        ReactiveAuthenticationManager accounts() {
            var accounts = mock(ReactiveAuthenticationManager.class);
            var auth = new SimpleAuthentication();
            auth.setUser(SimpleUser.builder().id(RECEIVER).username(RECEIVER).name("测试接收人").build());
            when(accounts.getByUserId(RECEIVER)).thenReturn(Mono.just(auth));
            return accounts;
        }
    }

    private AnnotationConfigApplicationContext db;
    private VisualFlowStore store;
    private VisualFlowService flows;
    private VisualVersionService versions;
    private VisualDeploymentService deployments;
    private DeviceRegistry registry;
    private EventBus bus;
    private Disposable listener;
    private String graph;
    private String id;

    @SuppressWarnings("unchecked")
    private <E> ReactiveRepository<E, String> repo(Class<E> type) {
        return (ReactiveRepository<E, String>) db.getBeanProvider(
            ResolvableType.forClassWithGenerics(ReactiveRepository.class, type, String.class)).getObject();
    }

    @BeforeEach
    void prepare() throws Exception {
        db = new AnnotationConfigApplicationContext();
        db.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of(
            "rule.engine.visual.enabled", "true", "rule.engine.visual.runtime-enabled", "true",
            "rule.engine.visual.actions-enabled", "true")));
        db.register(Station.class);
        db.refresh();
        store = db.getBean(VisualFlowStore.class);
        flows = db.getBean(VisualFlowService.class);
        versions = db.getBean(VisualVersionService.class);
        deployments = db.getBean(VisualDeploymentService.class);
        registry = db.getBean(DeviceRegistry.class);
        bus = db.getBean(EventBus.class);
        store.settings.setSources(Map.of("motor", new VisualRuleProperties.Source("test-product", "M01",
            "temperature", "测试电机", UnifyUnit.celsiusDegrees.getSymbol())));
        store.settings.setAlarms(Map.of("heat", new VisualRuleProperties.Alarm("motor", ALARM, "温升", true)));
        store.settings.setNotifications(Map.of("shift", new VisualRuleProperties.Channel(
            "heat", "inside-mail", RECEIVER, "temperature-v1", "测试站内信")));
        String metadata = """
            {"properties":[{"id":"temperature","name":"温度","valueType":{"type":"double","unit":"celsiusDegrees"}}]}
            """;
        registry.register(new ProductInfo("test-product", "test", metadata))
                .then(registry.register(DeviceInfo.builder().id("M01").productId("test-product").build()
                    .addConfig(PropertyConstants.deviceName, "测试电机")
                    .addConfig(PropertyConstants.creatorId, "station"))).block(WAIT);
        var config = new AlarmConfigEntity();
        config.setId(ALARM);
        config.setName("温升");
        config.setTargetType("device");
        config.setState(AlarmState.enabled);
        config.setLevel(1);
        config.setCreatorId("station");
        repo(AlarmConfigEntity.class).insert(config).block(WAIT);
        var inbox = repo(NotificationEntity.class);
        listener = bus.subscribe(Subscription.builder().subscriberId("test-inbox")
            .topics("/notifications/user/" + RECEIVER + "/visual-rule/visual-rule").local().build(),
            // H2's ClobCodec uses a blocking iterator. Isolate the test-only inbox adapter.
            payload -> inbox.insert(NotificationEntity.from(payload.decode(Notification.class)))
                .subscribeOn(Schedulers.boundedElastic()).then());
        graph = Files.readString(Path.of("../jetlinks-manager/rule-engine-manager/examples/sample-b-temperature-alarm.json"));
        id = create();
    }

    @Test
    void writableAlarmOptionsFilterSceneBindingsBeforePagingAndKeepReadOnlyInputs() {
        var repository = repo(AlarmConfigEntity.class);
        var resources = new VisualAlarmResources(repository);
        var user = new SimpleAuthentication();
        user.setPermissions(List.of(SimplePermission.builder().id("alarm-config").actions(Set.of("query")).build()));
        for (int i = 0; i < VisualResourceProvider.SIZE; i++) {
            var config = new AlarmConfigEntity();
            config.setId("0-scene-" + i);
            config.setSceneId("scene-" + i);
            config.setName("场景告警" + i);
            config.setTargetType("device");
            config.setState(AlarmState.enabled);
            config.setLevel(1);
            config.setCreatorId("station");
            repository.insert(config).block(WAIT);
        }
        var read = new VisualResourceProvider.Lookup("alarm-inputs", "", "", "", 0);
        var write = new VisualResourceProvider.Lookup("alarms", "", "", "", 0);
        assertEquals(VisualResourceProvider.SIZE, resources.list(user, read).count().block(WAIT));
        assertThrows(BusinessException.class, () -> resources.list(user, write).collectList().block(WAIT));
        user.setPermissions(List.of(SimplePermission.builder().id("alarm-config").actions(Set.of("query", "save")).build()));
        assertEquals("@a:" + ALARM, resources.list(user, write).single().block(WAIT).value());
    }

    private String create() {
        return flows.create("editor", new Metadata("电机", "", null), store.parser.read(graph)).block(WAIT).id();
    }

    @AfterEach
    void close() {
        if (listener != null) {
            listener.dispose();
        }
        if (db != null) {
            db.close();
        }
    }

    private int submit(Integer source) {
        var row = store.managed(id).block(WAIT);
        var frozen = versions.submit(id, "editor", new Submission(row.draft().getRev(), source,
            "测试", row.version())).block(WAIT);
        versions.review(id, "reviewer", new Review(frozen.version(), true, "通过")).block(WAIT);
        return frozen.version();
    }

    private void control(VisualDeploymentService.Action action, int target) {
        var row = store.managed(id).block(WAIT);
        var command = new Control(VisualFlowStore.token(), row.draft().getControlRev(), row.version(), target);
        assertEquals("done", deployments.execute(id, "operator", action, command).block(WAIT).getPhase());
    }

    private void report(int second, String message, double value) {
        report(second, message, value, "GOOD", "M01");
    }

    private void report(int second, String message, double value, String quality, String device) {
        publishSample(second, message, value, quality, device).block(WAIT);
    }

    private Mono<Void> publishSample(int second, String message, double value, String quality, String device) {
        return bus.publish("/device/test-product/M01/message/property/report", Map.of(
            "deviceId", device, "deviceName", "不能信任这个名字", "messageId", message,
            "properties", Map.of("temperature", value, "private", "redacted"),
            "timestamp", 500000L, "propertySourceTimes", Map.of("temperature", 1000L + second * 1000L),
            "propertyStates", Map.of("temperature", quality))).then();
    }

    private void counts(int messages, int actions) {
        await().atMost(WAIT).pollInterval(Duration.ofMillis(15))
            .untilAsserted(() -> assertCounts(messages, actions));
    }

    private void assertCounts(int messages, int actions) {
        var details = deployments.events(id, 0, 30).block(WAIT);
        assertEquals(messages, repo(NotificationEntity.class).createQuery().count().block(WAIT), details::toString);
        var receipts = deployments.receipts(id, 0, 30).collectList().block(WAIT);
        assertEquals(actions, receipts.size(), details::toString);
        assertEquals(messages, receipts.stream().filter(r -> "delivered".equals(r.status())).count());
        assertTrue(receipts.stream().allMatch(r -> Set.of("confirmed", "delivered").contains(r.status())));
        assertFalse(details.toString().contains("redacted"));
        assertFalse(receipts.toString().contains(RECEIVER));
    }

    @Test
    void sampleBThroughNativeAlarmsAndInsideMail() {
        String rev = flows.describe(id).block(WAIT).rev();
        var samples = new ArrayList<VisualSimulation.Sample>();
        int[] readings = {79, 80, 80, 83, 84, 77, 74, 74, 75, 70, 74, 81, 82};
        int[] times = {0, 1, 2, 3, 4, 5, 6, 7, 13, 2, 14, 15, 16};
        int[] messages = {0, 1, 1, 2, 3, 4, 5, -1, 6, -2, 7, 8, 9};
        for (int i = 0; i < times.length; i++) {
            samples.add(new VisualSimulation.Sample("sensor", (times[i] + 1L) * 1000, readings[i], i == 7 ? "BAD" : "GOOD",
                "m" + messages[i], (i == 9 ? 14L : times[i] + 1L) * 1000));
        }
        var preview = flows.simulate(id, new Replay(rev, samples)).block(WAIT);
        assertEquals(5, preview.stream().filter(step -> step.data().containsKey("preview")).count());
        counts(0, 0);
        assertEquals(0, repo(AlarmRecordEntity.class).createQuery().count().block(WAIT));
        assertEquals(0, deployments.tasks(id).count().block(WAIT));
        int version = submit(null);
        var bindings = repo(AlarmRuleBindEntity.class);
        assertEquals(0, bindings.createQuery().count().block(WAIT));
        control(publish, version);
        var actual = bindings.createQuery().fetch().collectList().block(WAIT);
        assertEquals(2, actual.size());
        assertTrue(actual.stream().allMatch(row -> id.equals(row.getRuleId()) && row.getBranchIndex() >= 0));
        assertNotEquals(actual.get(0).getBranchIndex(), actual.get(1).getBranchIndex());
        control(start, version);
        for (int i = 0; i < times.length; i++) {
            report(times[i], "m" + messages[i], readings[i], i == 7 ? "BAD" : "GOOD", "M01");
            if (i == 2) {
                report(2, "other", 99, "GOOD", "CAM-03");
            }
            if (i <= 2) {
                counts(0, 0);
            } else if (i <= 9) {
                counts(1, 2);
            } else if (i <= 11) {
                counts(1, 3);
            } else {
                counts(2, 5);
            }
        }
        var record = repo(AlarmRecordEntity.class).findById(RECORD).block(WAIT);
        assertEquals(AlarmRecordState.warning, record.getState());
        assertEquals("测试电机", record.getTargetName());
        assertEquals(17000L, record.getAlarmTime());
        assertEquals(id, record.getSourceId());
        assertEquals(1, repo(AlarmHandleHistoryEntity.class).createQuery()
            .where(AlarmHandleHistoryEntity::getState, AlarmHandleState.processed).count().block(WAIT));
        verify(db.getBean(AlarmHistoryService.class), times(2)).save(any(AlarmHistoryInfo.class));
        var cycles = deployments.receipts(id, 0, 30).map(Receipt::cycleId).distinct().count().block(WAIT);
        assertEquals(2, cycles);
        control(stop, version);
        assertEquals(2, bindings.createQuery().count().block(WAIT));
        assertEquals(0, deployments.tasks(id).count().block(WAIT));
        var row = flows.describe(id).block(WAIT);
        assertThrows(BusinessException.class, () -> flows.delete(id, row.controlRev(), row.rev()).block(WAIT));
    }

    @Test
    void activeAlarmIsRehydratedAcrossRestartReplacementAndRollback() {
        control(publish, submit(null));
        control(start, 1);
        report(0, "m0", 81);
        report(1, "m1", 81);
        counts(1, 2);
        db.getBean(RuleEngine.class).shutdown(id).block(WAIT);
        deployments.recover().block(WAIT);
        report(0, "old0", 60);
        report(1, "old1", 60);
        report(2, "m2", 85);
        report(3, "m3", 85);
        counts(1, 2);
        var draft = flows.flow(id, true).block(WAIT);
        var copied = store.parser.copyTo(id, store.parser.read(graph.replace("温升告警", "高温告警")
            .replace("\"hot\"", "\"trigger-new\"").replace("\"cool\"", "\"relieve-new\"")));
        flows.save(id, "editor", new Flow(draft.rev(), copied)).block(WAIT);
        control(publish, submit(null));
        report(4, "m4", 81);
        report(5, "m5", 82);
        counts(1, 2);
        assertTrue(flows.describe(id).block(WAIT).accepting());
        control(rollback, submit(1));
        report(6, "m6", 81);
        report(7, "m7", 81);
        counts(1, 2);
        report(8, "m8", 72);
        counts(1, 2);
        report(9, "m9", 73);
        counts(1, 3);
        assertEquals(AlarmRecordState.normal, repo(AlarmRecordEntity.class).findById(RECORD).block(WAIT).getState());
        db.getBean(RuleEngine.class).shutdown(id).block(WAIT);
        deployments.recover().block(WAIT);
        report(6, "m6", 81);
        report(7, "m7", 81);
        counts(1, 3);
        report(10, "m10", 80);
        report(11, "m11", 81);
        counts(2, 5);
        report(12, "m12", 74);
        report(13, "m13", 74);
        counts(2, 6);
        control(stop, 3);
        var row = flows.describe(id).block(WAIT);
        flows.delete(id, row.controlRev(), row.rev()).block(WAIT);
        assertEquals(0, repo(AlarmRuleBindEntity.class).createQuery().count().block(WAIT));
        assertEquals(6, repo(VisualReceipt.class).createQuery().count().block(WAIT));
    }

    @Test
    void slowNotificationDoesNotDelayTheCollectorAndOverloadFencesTheFlow() {
        control(publish, submit(null));
        control(start, 1);
        var accounts = db.getBean(ReactiveAuthenticationManager.class);
        var receiver = accounts.getByUserId(RECEIVER);
        var entered = Sinks.empty();
        var release = Sinks.empty();
        when(accounts.getByUserId(RECEIVER)).thenReturn(Mono.defer(() -> {
            entered.tryEmitEmpty();
            return release.asMono().then(receiver);
        }));
        report(0, "start", 85);
        var published = publishSample(1, "hot", 85, "GOOD", "M01").toFuture();
        try {
            entered.asMono().block(WAIT);
            assertTrue(published.isDone(), "The device publisher is still waiting for notification authorization");
            for (int i = 2; i < 100; i++) {
                report(i, "busy-" + i, i % 4 < 2 ? 90 : 70);
            }
            assertFalse(flows.describe(id).block(WAIT).accepting());
            assertTrue(deployments.events(id, 0, 20).block(WAIT).stream()
                .anyMatch(event -> "input-overflow".equals(event.outcome())));
        } finally {
            release.tryEmitEmpty();
        }
        control(stop, 1);
        assertEquals(0, deployments.tasks(id).count().block(WAIT));
        assertEquals(1, store.actions.list(id, 0, 50).filter(row -> row.action().equals("trigger")).count().block(WAIT));
        assertEquals(0, repo(NotificationEntity.class).createQuery().count().block(WAIT));
    }

    @Test
    void aMissingTargetDuringColdStartRequiresExplicitReactivation() {
        control(publish, submit(null));
        control(start, 1);
        db.getBean(RuleEngine.class).shutdown(id).block(WAIT);
        var alarms = repo(AlarmConfigEntity.class);
        alarms.createUpdate().set(AlarmConfigEntity::getState, AlarmState.disabled)
            .where(AlarmConfigEntity::getId, ALARM).execute().block(WAIT);
        deployments.recover().block(WAIT);
        var row = flows.describe(id).block(WAIT);
        assertFalse(row.accepting());
        assertEquals("disable", row.state().name());
        assertTrue(deployments.logs(id, 0, 20).filter(op -> "system-recovery".equals(op.getActorId())
            && "failed".equals(op.getPhase())).hasElements().block(WAIT));
        alarms.createUpdate().set(AlarmConfigEntity::getState, AlarmState.enabled)
            .where(AlarmConfigEntity::getId, ALARM).execute().block(WAIT);
        deployments.recover().block(WAIT);
        assertEquals(0, deployments.tasks(id).count().block(WAIT));
        control(start, 1);
        assertTrue(flows.describe(id).block(WAIT).accepting());
        control(stop, 1);
    }

    @Test
    void externalBindingChangesAndCompetingOwnersAreRejected() {
        var bindings = db.getBean(AlarmRuleBindService.class);
        AlarmRuleBindEntity wildcard = new AlarmRuleBindEntity();
        wildcard.setRuleId("ordinary-scene");
        wildcard.setAlarmId(ALARM);
        wildcard.setBranchIndex(-1);
        bindings.insert(wildcard).block(WAIT);
        assertThrows(BusinessException.class, () -> submit(null));
        bindings.deleteById(wildcard.getId()).block(WAIT);
        control(publish, submit(null));
        var owned = bindings.createQuery().fetch().collectList().block(WAIT);
        assertEquals(2, owned.size());
        assertThrows(BusinessException.class, () -> bindings.deleteById(owned.get(0).getId()).block(WAIT));
        assertThrows(BusinessException.class, () -> bindings.createDelete().where(AlarmRuleBindEntity::getRuleId, id)
            .execute().block(WAIT));
        assertThrows(BusinessException.class, () -> bindings.save(wildcard).block(WAIT));
        wildcard.setRuleId(id);
        assertThrows(BusinessException.class, () -> bindings.insert(wildcard).block(WAIT));
        assertThrows(BusinessException.class, () -> repo(AlarmConfigEntity.class).deleteById(ALARM).block(WAIT));
        var configs = repo(AlarmConfigEntity.class);
        assertThrows(BusinessException.class, () -> configs.createUpdate().set(AlarmConfigEntity::getSceneId, "ordinary-scene")
            .where(AlarmConfigEntity::getId, ALARM).execute().block(WAIT));
        var ownedConfig = configs.findById(ALARM).block(WAIT);
        ownedConfig.setTargetType("product");
        assertThrows(BusinessException.class, () -> configs.save(ownedConfig).block(WAIT));
        assertEquals(2, bindings.createQuery().count().block(WAIT));
        String other = create();
        var rev = flows.describe(other).block(WAIT).rev();
        assertThrows(BusinessException.class, () -> versions.submit(other, "editor", new Submission(rev, null, "", 0)).block(WAIT));
        assertEquals(2, bindings.createQuery().count().block(WAIT));
    }

    @Test
    void disabledNativeAlarmsAndTheirNotificationRoutesCannotBeSelectedOnImport() {
        var imports = db.getBean(VisualImports.class);
        var data = new VisualContracts.Import("测试", "", store.parser.read(graph), Map.of(), null, null, null, null);
        var available = imports.preview("actor", data).block(WAIT);
        assertTrue(available.valid(), () -> available.errors().toString());
        assertTrue(available.resources().stream().allMatch(ref -> ref.options().size() == 1));
        repo(AlarmConfigEntity.class).createUpdate().set(AlarmConfigEntity::getState, AlarmState.disabled)
            .where(AlarmConfigEntity::getId, ALARM).execute().block(WAIT);
        var missing = imports.preview("actor", data).block(WAIT);
        assertFalse(missing.valid());
        assertEquals(3, missing.resources().stream()
            .filter(ref -> !"source".equals(ref.field()) && ref.options().isEmpty()).count());
    }

    @Test
    void disabledConfigurationAndRemovedDevicesCloseTheInput() {
        int first = submit(null);
        store.settings.setActionsEnabled(false);
        assertThrows(BusinessException.class, () -> control(publish, first));
        store.settings.setActionsEnabled(true);
        control(publish, first);
        control(start, first);
        var alarms = repo(AlarmConfigEntity.class);
        alarms.createUpdate().set(AlarmConfigEntity::getState, AlarmState.disabled)
            .where(AlarmConfigEntity::getId, ALARM).execute().block(WAIT);
        report(1, "m1", 80);
        report(2, "m2", 85);
        counts(0, 0);
        await().atMost(WAIT).until(() -> !flows.describe(id).block(WAIT).accepting());
        assertTrue(deployments.events(id, 0, 20).block(WAIT).stream()
            .anyMatch(event -> "alarm-unavailable".equals(event.outcome())));
        assertThrows(VisualFlowException.class, () -> control(start, first));
        alarms.createUpdate().set(AlarmConfigEntity::getState, AlarmState.enabled)
            .where(AlarmConfigEntity::getId, ALARM).execute().block(WAIT);
        control(start, first);
        report(3, "m3", 85);
        registry.unregisterDevice("M01").block(WAIT);
        report(4, "m4", 85);
        counts(0, 0);
        await().atMost(WAIT).until(() -> !flows.describe(id).block(WAIT).accepting());
        assertTrue(deployments.events(id, 0, 20).block(WAIT).stream()
            .anyMatch(event -> "unavailable-device".equals(event.outcome())));
        assertThrows(VisualFlowException.class, () -> control(start, first));
        control(stop, first);
    }

    @Test
    void newlyEnabledNativeAlarmSubscriptionPreventsASecondInboxDelivery() {
        var nativeSubscription = new NotifySubscriberEntity();
        nativeSubscription.setId("native");
        nativeSubscription.setSubscriberType("user");
        nativeSubscription.setSubscriber(RECEIVER);
        nativeSubscription.setTopicProvider("alarm-device");
        nativeSubscription.setTopicConfig(Map.of("alarmConfigId", "*"));
        nativeSubscription.setTopicName("设备告警");
        nativeSubscription.setSubscribeName("测试告警订阅");
        nativeSubscription.setNotifyChannels(List.of("inside-mail"));
        nativeSubscription.setState(SubscribeState.disabled);
        var subscriptions = repo(NotifySubscriberEntity.class);
        subscriptions.insert(nativeSubscription).block(WAIT);
        control(publish, submit(null));
        control(start, 1);
        subscriptions.createUpdate().set(NotifySubscriberEntity::getState, SubscribeState.enabled)
            .where(NotifySubscriberEntity::getId, "native").execute().block(WAIT);
        assertEquals(422, assertThrows(BusinessException.class, () -> control(start, 1)).getStatus());
        report(1, "m1", 80);
        report(2, "m2", 85);
        await().atMost(WAIT).until(() -> deployments.receipts(id, 0, 10)
            .any(item -> "notify".equals(item.action()) && "notSubmitted".equals(item.status())).block(WAIT));
        assertEquals(0, repo(NotificationEntity.class).createQuery().count().block(WAIT));
        assertTrue(flows.describe(id).block(WAIT).accepting());
        control(stop, 1);
    }

    @Test
    void disabledRecipientIsNotAuthorizedByAStaleCachedIdentity() {
        control(publish, submit(null));
        control(start, 1);
        when(db.getBean(ReactiveUserService.class).countUser(any())).thenReturn(Mono.just(0));
        assertEquals(422, assertThrows(BusinessException.class, () -> control(start, 1)).getStatus());
        report(1, "m1", 80);
        report(2, "m2", 85);
        await().atMost(WAIT).until(() -> deployments.receipts(id, 0, 10)
            .any(item -> "notify".equals(item.action()) && "notSubmitted".equals(item.status())).block(WAIT));
        assertEquals(0, repo(NotificationEntity.class).createQuery().count().block(WAIT));
        assertTrue(flows.describe(id).block(WAIT).accepting());
        control(stop, 1);
    }

    @Test
    void timedOutRecipientCheckNeverSubmitsAndDoesNotPreventRecovery() {
        control(publish, submit(null));
        control(start, 1);
        when(db.getBean(ReactiveAuthenticationManager.class).getByUserId(RECEIVER)).thenReturn(Mono.never());
        report(1, "m1", 80);
        report(2, "m2", 85);
        report(3, "m3", 72);
        report(4, "m4", 71);
        await().atMost(WAIT).until(() -> deployments.receipts(id, 0, 10)
            .any(item -> "relieve".equals(item.action()) && "confirmed".equals(item.status())).block(WAIT));
        var row = deployments.receipts(id, 0, 10).filter(item -> "notify".equals(item.action())).single().block(WAIT);
        assertEquals("notSubmitted", row.status());
        assertEquals(0, repo(NotificationEntity.class).createQuery().count().block(WAIT));
        assertTrue(flows.describe(id).block(WAIT).accepting());
        control(stop, 1);
    }

    @Test
    void noInboxListenerIsAConfirmedFailureAndDoesNotRepeatTheAlarm() {
        control(publish, submit(null));
        control(start, 1);
        listener.dispose();
        report(1, "m1", 80);
        report(2, "m2", 85);
        report(3, "m3", 86);
        report(4, "m4", 74);
        report(5, "m5", 72);
        await().atMost(WAIT).until(() -> deployments.receipts(id, 0, 10)
            .any(item -> "relieve".equals(item.action()) && "confirmed".equals(item.status())).block(WAIT));
        var receipt = deployments.receipts(id, 0, 10).filter(item -> "notify".equals(item.action())).single().block(WAIT);
        assertEquals("failed", receipt.status());
        assertEquals(0, repo(NotificationEntity.class).createQuery().count().block(WAIT));
        assertTrue(flows.describe(id).block(WAIT).accepting());
        control(stop, 1);
    }

    @Test
    void timeoutAfterDispatchStaysUnknownUntilInboxReconciliation() {
        control(publish, submit(null));
        control(start, 1);
        listener.dispose();
        var queued = Sinks.<Notification>one();
        listener = bus.subscribe(Subscription.builder().subscriberId("stalled-inbox")
            .topics("/notifications/user/" + RECEIVER + "/visual-rule/visual-rule").local().build(), payload -> {
                queued.tryEmitValue(payload.decode(Notification.class));
                return Mono.never();
            });
        report(1, "m1", 80);
        report(2, "m2", 85);
        var message = queued.asMono().block(WAIT);
        report(3, "m3", 72);
        report(4, "m4", 71);
        await().atMost(WAIT).until(() -> deployments.receipts(id, 0, 10)
            .any(row -> row.action().equals("relieve") && row.status().equals("confirmed")).block(WAIT));
        var receipt = deployments.receipts(id, 0, 10).filter(row -> row.action().equals("notify")).single();
        assertEquals("unknown", receipt.block(WAIT).status());
        repo(NotificationEntity.class).insert(NotificationEntity.from(message)).block(WAIT);
        assertEquals("delivered", receipt.block(WAIT).status());
        assertEquals(message.getId(), receipt.block(WAIT).id());
        control(stop, 1);
    }

    @Test
    void lostDeliveryConfirmationNeverResubmitsTheSameCycle() {
        control(publish, submit(null));
        control(start, 1);
        listener.dispose();
        // A subscriber accepted the event but no inbox record was confirmed.
        listener = bus.subscribe(Subscription.builder().subscriberId("lost-ack")
            .topics("/notifications/user/" + RECEIVER + "/visual-rule/visual-rule").local().build(),
            payload -> Mono.empty());
        report(1, "m1", 80);
        report(2, "m2", 85);
        await().atMost(WAIT).until(() -> deployments.receipts(id, 0, 10)
            .any(row -> row.action().equals("notify") && row.status().equals("accepted")).block(WAIT));
        var pending = deployments.receipts(id, 0, 10).filter(r -> r.action().equals("notify")).single().block(WAIT);
        assertEquals("accepted", pending.status());
        db.getBean(RuleEngine.class).shutdown(id).block(WAIT);
        deployments.recover().block(WAIT);
        report(3, "m3", 88);
        report(4, "m4", 85);
        assertEquals(1, deployments.receipts(id, 0, 10).filter(r -> r.action().equals("notify")).count().block(WAIT));
        report(5, "m5", 71);
        report(6, "m6", 70);
        when(db.getBean(ReactiveAuthenticationManager.class).getByUserId(RECEIVER)).thenReturn(Mono.empty());
        report(7, "m7", 80);
        report(8, "m8", 80);
        await().atMost(WAIT).until(() -> deployments.receipts(id, 0, 10)
            .any(row -> row.action().equals("notify") && row.status().equals("notSubmitted")).block(WAIT));
        assertEquals(List.of("notSubmitted", "accepted"), deployments.receipts(id, 0, 10)
            .filter(r -> r.action().equals("notify")).map(Receipt::status).collectList().block(WAIT));
        assertEquals(0, repo(NotificationEntity.class).createQuery().count().block(WAIT));
        control(stop, 1);
    }
}
