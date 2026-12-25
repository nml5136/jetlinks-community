package org.jetlinks.community.standalone.media;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.EasyormConfiguration;
import org.hswebframework.web.crud.configuration.EntityFactoryConfiguration;
import org.hswebframework.web.crud.configuration.R2dbcSqlExecutorConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.device.message.DeviceMessageConnector;
import org.jetlinks.community.dictionary.DictionaryColumnCustomizer;
import org.jetlinks.community.media.VideoBinding;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.rule.engine.alarm.AlarmProperties;
import org.jetlinks.community.rule.engine.alarm.AlarmRuleHandler;
import org.jetlinks.community.rule.engine.alarm.AlarmTarget;
import org.jetlinks.community.rule.engine.alarm.AlarmTargetSupplier;
import org.jetlinks.community.rule.engine.alarm.DefaultAlarmHandler;
import org.jetlinks.community.rule.engine.alarm.DefaultAlarmRuleHandler;
import org.jetlinks.community.rule.engine.alarm.DeviceAlarmTarget;
import org.jetlinks.community.rule.engine.entity.AlarmConfigEntity;
import org.jetlinks.community.rule.engine.entity.AlarmHistoryInfo;
import org.jetlinks.community.rule.engine.entity.AlarmRecordEntity;
import org.jetlinks.community.rule.engine.entity.AlarmRuleBindEntity;
import org.jetlinks.community.rule.engine.enums.AlarmRecordState;
import org.jetlinks.community.rule.engine.enums.AlarmState;
import org.jetlinks.community.rule.engine.scene.DeviceOperation;
import org.jetlinks.community.rule.engine.scene.internal.triggers.DeviceTrigger;
import org.jetlinks.community.rule.engine.service.AlarmConfigService;
import org.jetlinks.community.rule.engine.service.AlarmHandleHistoryService;
import org.jetlinks.community.rule.engine.service.AlarmHistoryService;
import org.jetlinks.community.rule.engine.service.AlarmRecordService;
import org.jetlinks.community.rule.engine.service.AlarmRuleBindService;
import org.jetlinks.community.things.holder.ThingsRegistryHolder;
import org.jetlinks.community.things.holder.ThingsRegistryHolderInitializer;
import org.jetlinks.core.defaults.DeviceThingsRegistrySupport;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceInfo;
import org.jetlinks.core.device.ProductInfo;
import org.jetlinks.core.device.session.DeviceSessionManager;
import org.jetlinks.core.event.Subscription;
import org.jetlinks.core.server.MessageHandler;
import org.jetlinks.core.things.DefaultThingsRegistry;
import org.jetlinks.core.things.ThingsRegistry;
import org.jetlinks.reactor.ql.ReactorQL;
import org.jetlinks.reactor.ql.ReactorQLContext;
import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import org.jetlinks.supports.config.InMemoryConfigStorageManager;
import org.jetlinks.supports.event.InternalEventBus;
import org.jetlinks.supports.test.InMemoryDeviceRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.transaction.ReactiveTransactionManager;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * 真实子设备消息、事件总线、设备触发 SQL 和告警处理器。场景调度由测试驱动，
 * 告警当前记录和解除记录写入 H2，独立的时序历史存储与设备连接不在此测试内。
 */
@Isolated
class VideoAlarmIntegrationTest {
    private static final String ALARM = "A-VIDEO-LOSS";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private final InMemoryDeviceRegistry registry = InMemoryDeviceRegistry.create();
    private final InternalEventBus bus = new InternalEventBus();
    private final List<String> topics = new ArrayList<>();

    @TestConfiguration(proxyBeanMethods = false)
    @EnableEasyormRepository("org.jetlinks.community.rule.engine.entity")
    @Import({EntityFactoryConfiguration.class, EasyormConfiguration.class,
             DictionaryColumnCustomizer.class, AlarmRecordService.class,
             AlarmHandleHistoryService.class, AlarmRuleBindService.class})
    static class Database {
        @Bean
        ConnectionFactory connectionFactory() {
            return ConnectionFactories.get("r2dbc:h2:mem:///" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        }

        @Bean
        ReactiveTransactionManager transactionManager(ConnectionFactory factory) {
            return new R2dbcTransactionManager(factory);
        }
    }

    @Test
    @Timeout(40)
    void sameAlarmConfigurationKeepsIndependentCameraRecords() {
        exercise(false);
    }

    @Test
    @Timeout(40)
    void analyticsKeepsIndependentAlarmsUntilTheLastPersonLeaves() {
        exercise(true);
    }

    private void exercise(boolean analytics) {
        ThingsRegistry previous;
        try {
            previous = ThingsRegistryHolder.registry();
        } catch (IllegalStateException uninitialized) {
            previous = null;
        }
        Map<String, AlarmTarget> targets = AlarmTargetSupplier.get().getAll();
        AlarmTarget previousTarget = targets.put("device", new DeviceAlarmTarget());
        ThingsRegistryHolderInitializer.init(new DefaultThingsRegistry(List.of(new DeviceThingsRegistrySupport(registry))));
        try (var db = new AnnotationConfigApplicationContext(Database.class, R2dbcSqlExecutorConfiguration.class)) {
            var connector = new DeviceMessageConnector(bus, registry, mock(MessageHandler.class), mock(DeviceSessionManager.class));
            var adapter = new VideoDeviceAdapter(registry, connector, new ObjectMapper());
            var cam3 = new VideoBinding("CAM-03", "NVR-01", "03", "stream-03", true, 1);
            var cam4 = new VideoBinding("CAM-04", "NVR-01", "04", "stream-04", true, 1);
            var cameraModel = adapter.template("child");
            if (analytics) {
                var extension = adapter.template("analytics");
                for (String field : List.of("events", "properties")) {
                    ((ArrayNode) cameraModel.get(field)).addAll((ArrayNode) extension.get(field));
                }
            }
            registry.register(new ProductInfo("recorder", "test", adapter.template("nvr").toString())
                        .addConfig(DeviceConfigKey.deviceType, "gateway"))
                    .then(registry.register(new ProductInfo("camera", "test", cameraModel.toString())
                        .addConfig(DeviceConfigKey.deviceType, "childrenDevice")))
                    .then(registry.register(DeviceInfo.builder().id("NVR-01").productId("recorder").build()))
                    .thenMany(Flux.just(cam3, cam4).concatMap(binding -> registry.register(
                        DeviceInfo.builder().id(binding.deviceId()).productId("camera").build()
                                  .addConfig(DeviceConfigKey.parentGatewayId, binding.parentId()))))
                    .then().block(WAIT);

            var records = db.getBean(AlarmRecordService.class);
            var handles = db.getBean(AlarmHandleHistoryService.class);
            var history = mock(AlarmHistoryService.class);
            when(history.save(any(AlarmHistoryInfo.class))).thenReturn(Mono.empty());
            var storage = new InMemoryConfigStorageManager();
            var alarms = new DefaultAlarmHandler(records, history, handles, bus, storage, db, new AlarmProperties());
            // 用实际配置及绑定事件填充运行时缓存，跳过启动期全表加载。
            var bindings = db.getBean(AlarmRuleBindService.class);
            var rules = new DefaultAlarmRuleHandler(records, storage, bus, bindings.getRepository(),
                                                    handles.getRepository(), mock(AlarmConfigService.class), alarms);
            var config = new AlarmConfigEntity();
            config.setId(ALARM);
            config.setName(analytics ? "区域入侵" : "视频信号丢失");
            config.setTargetType("device");
            config.setLevel(1);
            config.setState(AlarmState.enabled);
            config.setCreatorId("station");
            rules.handleAlarmConfig(config).block(WAIT);

            if (analytics) {
                StepVerifier.create(scene(rules, "aiVideoEvent"))
                    .then(() -> reportAi(adapter, cam3, "open", 1, 100))
                    .assertNext(result -> assertTrigger(result, "CAM-03"))
                    .then(() -> reportAi(adapter, cam4, "open", 1, 110))
                    .assertNext(result -> assertTrigger(result, "CAM-04"))
                    .then(() -> reportAi(adapter, cam3, "open", 2, 120))
                    .assertNext(result -> assertFalse(result.isFirstAlarm()))
                    .then(() -> reportAi(adapter, cam3, "recover", 1, 150))
                    .then(() -> assertRecords(records, AlarmRecordState.warning))
                    .then(() -> reportAi(adapter, cam3, "recover", 0, 200))
                    .assertNext(result -> assertEquals("CAM-03", result.getTargetId()))
                    .thenCancel().verify(WAIT);
                assertRecords(records, AlarmRecordState.normal);
                assertSingleRecovery(handles, "CAM-03", 200L);
                assertEquals(5, topics.size());
                assertTrue(topics.stream().allMatch(topic -> topic.endsWith("/message/event/aiVideoEvent")));
                return;
            }
            StepVerifier.create(Flux.merge(scene(rules, "videoLost"), scene(rules, "videoRestored")))
                .then(() -> adapter.report(cam3, "lost", "videoLost", 100).block(WAIT))
                .assertNext(result -> assertTrigger(result, "CAM-03"))
                .then(() -> adapter.report(cam4, "lost", "videoLost", 100).block(WAIT))
                .assertNext(result -> assertTrigger(result, "CAM-04"))
                // 重放同一路丢失事件，确认告警处理器复用正在告警的记录。
                .then(() -> adapter.report(cam3, "lost", "videoLost", 110).block(WAIT))
                .assertNext(result -> {
                    assertEquals("CAM-03", result.getTargetId());
                    assertFalse(result.isFirstAlarm());
                })
                .then(() -> {
                    var wrongParent = new VideoBinding("CAM-03", "NVR-02", "03", "stream-03", true, 1);
                    StepVerifier.create(adapter.report(wrongParent, "healthy", "videoRestored", 150))
                        .expectErrorSatisfies(error ->
                            assertEquals(409, assertInstanceOf(BusinessException.class, error).getStatus()))
                        .verify(WAIT);
                })
                .then(() -> assertRecords(records, AlarmRecordState.warning))
                // 迟到的恢复事件可能有规则执行结果，必须查询告警表确认未解除。
                .then(() -> adapter.report(cam3, "healthy", "videoRestored", 90).block(WAIT))
                .assertNext(result -> assertEquals("CAM-03", result.getTargetId()))
                .then(() -> assertRecords(records, AlarmRecordState.warning))
                .then(() -> adapter.report(cam3, "healthy", "videoRestored", 200).block(WAIT))
                .assertNext(result -> {
                    assertEquals(ALARM, result.getAlarmConfigId());
                    assertEquals("CAM-03", result.getTargetId());
                })
                .thenCancel().verify(WAIT);

            assertRecords(records, AlarmRecordState.normal);
            assertSingleRecovery(handles, "CAM-03", 200L);
            assertEquals(List.of("/device/camera/CAM-03/message/event/videoLost",
                                 "/device/camera/CAM-04/message/event/videoLost",
                                 "/device/camera/CAM-03/message/event/videoLost",
                                 "/device/camera/CAM-03/message/event/videoRestored",
                                 "/device/camera/CAM-03/message/event/videoRestored"), topics);
        } finally {
            bus.shutdown();
            ThingsRegistryHolderInitializer.init(previous);
            targets.compute("device", (type, current) -> previousTarget);
        }
    }

    private void reportAi(VideoDeviceAdapter adapter, VideoBinding camera, String phase, int count, long time) {
        adapter.reportAnalysis(camera, Map.of("deviceId", camera.deviceId(), "viewVersion", camera.version(),
            "algorithm", "v01-zone-intrusion", "eventId", "ai-" + time, "test", false,
            "phase", phase, "activeCount", count, "occurredAt", time)).block(WAIT);
    }

    private Flux<AlarmRuleHandler.Result> scene(DefaultAlarmRuleHandler rules, String event) {
        var trigger = new DeviceTrigger();
        trigger.setProductId("camera");
        var operation = new DeviceOperation();
        operation.setOperator(DeviceOperation.Operator.reportEvent);
        operation.setEventId(event);
        trigger.setOperation(operation);

        var bind = new AlarmRuleBindEntity();
        bind.setAlarmId(ALARM);
        bind.setRuleId("rule-" + event);
        bind.setBranchIndex(AlarmRuleBindEntity.ANY_BRANCH_INDEX);
        rules.handleBind(bind);
        var context = mock(ExecutionContext.class);
        var job = new ScheduleJob();
        job.setConfiguration(Map.of());
        when(context.getInstanceId()).thenReturn(bind.getRuleId());
        when(context.getJob()).thenReturn(job);

        return ReactorQL.builder().sql(trigger.createSql(List.of()).getSql()).build()
            .start(ReactorQLContext.ofDatasource(topic -> bus
                .subscribe(Subscription.of(bind.getRuleId(), topic, Subscription.Feature.local))
                .doOnNext(payload -> topics.add(payload.getTopic()))
                .map(payload -> payload.bodyToJson(true))))
            .concatMap(row -> {
                RuleData data = RuleData.create(row.asMap());
                if ("aiVideoEvent".equals(event)) {
                    Map<?, ?> fact = (Map<?, ?>) row.asMap().get("data");
                    if (!"v01-zone-intrusion".equals(fact.get("algorithm"))) {
                        return Mono.empty();
                    }
                    if ("open".equals(fact.get("phase"))) {
                        return rules.triggered(context, data);
                    }
                    if ("recover".equals(fact.get("phase")) && ((Number) fact.get("activeCount")).intValue() == 0) {
                        return rules.relieved(context, data);
                    }
                    return Mono.empty();
                }
                return "videoLost".equals(event) ? rules.triggered(context, data) : rules.relieved(context, data);
            });
    }

    private static void assertSingleRecovery(AlarmHandleHistoryService handles, String camera, long time) {
        var handled = handles.createQuery().fetch().single().block(WAIT);
        assertEquals(ALARM, handled.getAlarmId());
        assertEquals(AlarmRecordEntity.generateId(camera, "device", ALARM), handled.getAlarmRecordId());
        assertEquals(time, handled.getHandleTime());
    }

    private static void assertTrigger(AlarmRuleHandler.Result result, String camera) {
        assertEquals(ALARM, result.getAlarmConfigId());
        assertEquals(camera, result.getTargetId());
        assertTrue(result.isFirstAlarm());
    }

    private static void assertRecords(AlarmRecordService records, AlarmRecordState cam3State) {
        var rows = records.createQuery().fetch().collectMap(AlarmRecordEntity::getId).block(WAIT);
        assertEquals(2, rows.size());
        assertEquals(cam3State, rows.get(AlarmRecordEntity.generateId("CAM-03", "device", ALARM)).getState());
        assertEquals(AlarmRecordState.warning, rows.get(AlarmRecordEntity.generateId("CAM-04", "device", ALARM)).getState());
    }
}
