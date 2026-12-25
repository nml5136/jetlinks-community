package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.community.gateway.external.Message;
import org.jetlinks.community.gateway.external.SubscribeRequest;
import org.jetlinks.community.rule.engine.executor.DelayTaskExecutorProvider;
import org.jetlinks.community.rule.engine.executor.ReactorQLTaskExecutorProvider;
import org.jetlinks.community.rule.engine.executor.TimerTaskExecutorProvider;
import org.jetlinks.community.rule.engine.io.EventBusRuleIOManager;
import org.jetlinks.community.rule.engine.messaging.RuleEngineSubscriptionProvider;
import org.jetlinks.core.cluster.ClusterManager;
import org.jetlinks.rule.engine.api.task.Task;
import org.jetlinks.rule.engine.cluster.ClusterRuleEngine;
import org.jetlinks.rule.engine.cluster.SchedulerRegistry;
import org.jetlinks.rule.engine.cluster.TaskSnapshotRepository;
import org.jetlinks.rule.engine.cluster.worker.ClusterWorker;
import org.jetlinks.rule.engine.condition.DefaultConditionEvaluator;
import org.jetlinks.rule.engine.defaults.LocalScheduler;
import org.jetlinks.supports.event.InternalEventBus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VisualRuntimeTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(8);
    private static final String BRANCHES = """
        [{"id":"branches","type":"tab"},
         {"id":"sensor","type":"device-property","source":"motor","z":"branches","wires":[["switch"]]},
         {"id":"switch","type":"switch","z":"branches","property":"value","checkall":false,
          "rules":[{"t":"gte","v":"80","vt":"num"},{"t":"gte","v":"70","vt":"num"},{"t":"else"}],
          "wires":[["filter"],["medium"],["low"]]},
         {"id":"filter","type":"reactor-ql","sql":"select * from this where value >= 80","z":"branches","wires":[["high"]]},
         {"id":"high","type":"visual-trace","z":"branches","wires":[]},
         {"id":"medium","type":"visual-trace","z":"branches","wires":[]},
         {"id":"low","type":"visual-trace","z":"branches","wires":[]}]
        """;
    private static final String DEVICE = """
        [{"id":"flow","type":"tab"},
         {"id":"sensor","type":"device-property","source":"motor","z":"flow","wires":[["window"]]},
         {"id":"window","type":"threshold-window","high":"80","low":"75","count":2,"gap":5,"z":"flow","wires":[["hot"],["cool"]]},
         {"id":"hot","type":"visual-trace","z":"flow","wires":[]},
         {"id":"cool","type":"visual-trace","z":"flow","wires":[]}]
        """;
    private final LocalScheduler scheduler = new LocalScheduler("local");
    private final InternalEventBus bus = new InternalEventBus();
    private final VisualRunRegistry runs = new VisualRunRegistry();
    private final VisualRuleProperties properties = new VisualRuleProperties();
    private final NodeRedRuleModelParserStrategy parser = new NodeRedRuleModelParserStrategy();
    private final ClusterRuleEngine engine;

    VisualRuntimeTest() {
        var io = new EventBusRuleIOManager(bus, new DefaultConditionEvaluator(), mock(ClusterManager.class), runs);
        var worker = new ClusterWorker("worker", "worker", bus, io);
        properties.setRuntimeEnabled(true);
        properties.setSources(Map.of("motor", new VisualRuleProperties.Source("p", "m", "temperature", "电机温度", "℃")));
        worker.addExecutor(new TimerTaskExecutorProvider());
        worker.addExecutor(new DelayTaskExecutorProvider(Schedulers.parallel()));
        worker.addExecutor(new ReactorQLTaskExecutorProvider(bus));
        for (VisualNode node : List.of(VisualNode.TRACE, VisualNode.PROPERTY, VisualNode.WINDOW, VisualNode.SWITCH,
            VisualNode.EVENT, VisualNode.STATE, VisualNode.ALARM_STATE, VisualNode.MAPPING)) {
            worker.addExecutor(new VisualTaskExecutorProvider(node, runs, properties, bus));
        }
        scheduler.addWorker(worker);
        var registry = mock(SchedulerRegistry.class);
        when(registry.getSchedulers()).thenReturn(Flux.just(scheduler));
        var snapshots = mock(TaskSnapshotRepository.class);
        when(snapshots.findByInstanceId(anyString())).thenReturn(Flux.empty());
        when(snapshots.saveTaskSnapshots(any())).thenAnswer(invocation -> Flux.from(invocation.getArgument(0)).then());
        when(snapshots.removeTaskByInstanceId(anyString())).thenReturn(Mono.empty());
        engine = new ClusterRuleEngine(registry, snapshots);
    }

    @AfterEach
    void cleanup() {
        scheduler.dispose();
    }

    private void start(String flow) {
        var model = parser.parse(flow);
        properties.validate(model);
        String run = runs.prepare(model, 1);
        runs.begin(model.getId(), run);
        var tasks = engine.startRule(model.getId(), model).collectList().block(TIMEOUT);
        assertNotNull(tasks);
        assertEquals(model.getNodes().size(), tasks.size());
        for (var task : tasks) {
            assertEquals(Task.State.running, task.getState().block(TIMEOUT));
            assertTrue(VisualRunRegistry.isVisual(task.getJob()), task.getJob()::toString);
        }
        assertEquals(tasks.size(), engine.getTasks(model.getId()).count().block(TIMEOUT));
        runs.activate(model.getId(), run);
    }

    private void report(long time, double value, String quality) {
        bus.publish("/device/p/m/message/property/report", Map.of(
            "deviceId", "m", "timestamp", time, "properties", Map.of("temperature", value, "private", "redacted"),
            "propertyStates", Map.of("temperature", quality))).block(TIMEOUT);
    }

    @Test
    void legacyWildcardReceivesScenesButCannotReadVisualDiagnostics() {
        var request = SubscribeRequest.builder().id("observer").topic("/rule-engine/**").build();
        var topics = new ArrayList<String>();
        var observer = new RuleEngineSubscriptionProvider(bus).subscribe(request)
            .map(Message::getTopic).subscribe(topics::add);
        try {
            String scene = "/rule-engine/scene/step/event/error";
            String ordinary = "/rule-engine/vf-existing/step/logger/info";
            String flow = "/rule-engine/vf-" + "a".repeat(32);
            for (String topic : List.of(scene, flow + "/step/event/error", ordinary, flow + "/step/logger/info")) {
                bus.publish(topic, Map.of("value", 1)).block(TIMEOUT);
            }
            assertEquals(List.of(scene, ordinary), topics);
        } finally {
            observer.dispose();
        }
    }

    @Test
    void localSourcesAreExactAndDoNotExposeUnmappedFieldsOrRepeatedTransitions() {
        properties.setEvents(Map.of("fault", new VisualRuleProperties.Event("motor", "fault", "severity", "故障等级")));
        properties.setAlarms(Map.of("heat", new VisualRuleProperties.Alarm("motor", "A-01", "温升", false)));
        start("""
            [{"id":"inputs","type":"tab"},
             {"id":"event","type":"device-event","source":"fault","z":"inputs","wires":[["copy"]]},
             {"id":"copy","type":"data-mapping","field":"value","target":"field_level","z":"inputs","wires":[["branch"]]},
             {"id":"branch","type":"switch","property":"field_level","rules":[{"t":"gte","v":"2","vt":"num"}],"z":"inputs","wires":[["seen"]]},
             {"id":"off","type":"device-state","state":"offline","source":"motor","z":"inputs","wires":[["seen"]]},
             {"id":"alarm","type":"alarm-state","state":"record","alarm":"heat","z":"inputs","wires":[["seen"]]},
             {"id":"normal","type":"alarm-state","state":"relieve","alarm":"heat","z":"inputs","wires":[["seen"]]},
             {"id":"seen","type":"visual-trace","z":"inputs","wires":[]}]
            """);
        String topic = "/device/p/m/message/event/fault";
        for (String device : List.of("other", "m")) {
            bus.publish(topic, Map.of("deviceId", device, "timestamp", 1000L, "event", "fault",
                "data", Map.of("severity", 3, "token", "redacted"))).block(TIMEOUT);
        }
        bus.publish("/device/p/m/online", Map.of("deviceId", "m", "timestamp", 2000L)).block(TIMEOUT);
        bus.publish("/device/p/m/offline", Map.of("deviceId", "m", "timestamp", 3000L)).block(TIMEOUT);
        var record = Map.of("alarmConfigId", "A-01", "targetType", "device", "targetId", "m", "id", "r1",
                            "alarmTime", 4000L, "secret", "redacted");
        for (String suffix : List.of("record", "record", "r1/log")) {
            bus.publish("/alarm/device/m/A-01/" + suffix, record).block(TIMEOUT);
        }
        assertEquals(List.of("seen", "seen", "seen"), outputs("inputs"));
        for (long time : List.of(0L, 5000L, 5000L, 4900L)) {
            bus.publish("/alarm/device/m/A-01/relieve",
                        Map.of("alarmConfigId", "A-01", "targetType", "device", "targetId", "m",
                               "alarmTime", time, "id", "r" + time)).block(TIMEOUT);
        }
        assertEquals(List.of("seen", "seen", "seen", "seen"), outputs("inputs"));
        assertFalse(runs.results("inputs", 1, 0, 100).toString().contains("redacted"));
        engine.shutdown("inputs").block(TIMEOUT);
        bus.publish("/device/p/m/offline", Map.of("deviceId", "m", "timestamp", 5000L)).block(TIMEOUT);
        assertEquals(4, outputs("inputs").size());
    }

    @Test
    void firstAndAllMatchesKeepTheirPortsThroughReactorQl() {
        start(BRANCHES);
        report(1000, 85, "GOOD");
        assertEquals(List.of("high"), outputs("branches"));
        report(2000, 65, "GOOD");
        assertEquals(List.of("low", "high"), outputs("branches"));
        engine.shutdown("branches").block(TIMEOUT);
        start(BRANCHES.replace("false", "true").replace("branches", "all"));
        report(3000, 85, "GOOD");
        assertEquals(List.of("medium", "high"), outputs("all"));
        report(4000, 70, "GOOD");
        assertEquals(List.of("medium", "medium", "high"), outputs("all"));
        engine.shutdown("all").block(TIMEOUT);
    }

    @Test
    void missingPropertyTimeMustNotUseAnotherSensorsReportTime() {
        start(DEVICE);
        report(1000, 85, "GOOD");
        bus.publish("/device/p/m/message/property/report", Map.of(
            "deviceId", "m", "timestamp", 2000, "properties", Map.of("temperature", 86),
            "propertySourceTimes", Map.of("pressure", 1900), "propertyStates", Map.of("temperature", "GOOD")))
            .block(TIMEOUT);
        assertTrue(outputs("flow").isEmpty());
        report(3000, 86, "GOOD");
        assertEquals(List.of("hot"), outputs("flow"));
    }

    @Test
    void thresholdIgnoresRedeliveryAndLateDataAndKeepsSourcesSeparate() {
        var config = parser.parse(DEVICE).getNode("window").orElseThrow().getConfiguration();
        var window = new ThresholdWindow();
        int[] values = {79, 80, 80, 83, 84, 77, 74, 74, 75, 70, 74, 81, 82};
        int[] seconds = {0, 1, 2, 3, 4, 5, 6, 7, 13, 2, 14, 15, 16};
        for (int i = 0; i < values.length; i++) {
            var result = window.accept(config, Map.of("source", "motor", "messageId", "m" + (i == 2 ? 1 : i),
                "timestamp", (1 + seconds[i]) * 1000L, "value", values[i], "quality", i == 7 ? "BAD" : "GOOD"));
            assertEquals(switch (seconds[i]) {
                case 3, 16 -> List.of(0);
                case 14 -> List.of(1);
                default -> List.of();
            }, result, "sample " + i);
            if (i == 1) {
                assertTrue(window.accept(config, Map.of("source", "other", "timestamp", 3000L,
                    "value", 90, "quality", "GOOD")).isEmpty());
            }
        }
        assertThrows(VisualFlowException.class, () -> parser.parse(DEVICE.replace(
            "\"type\":\"device-property\",\"source\":\"motor\"", "\"type\":\"timer\",\"cron\":\"0/5 * * * * ?\"")));
    }

    @Test
    void lateAcknowledgementCannotReactivateAStoppedRun() {
        start(DEVICE);
        var job = engine.getTasks("flow").next().block(TIMEOUT).getJob();
        String run = (String) job.getRuleConfiguration(VisualRunRegistry.RUN).orElseThrow();
        assertTrue(runs.active(job));
        runs.deactivate("flow");
        runs.activate("flow", run);
        assertFalse(runs.active(job));
        report(1000, 81, "GOOD");
        assertTrue(runs.results("flow", 1, 0, 10).isEmpty());
        engine.shutdown("flow").block(TIMEOUT);
    }

    @Test
    void runsDeviceEventsOnLocalWorkerAndStops() {
        start(DEVICE);
        report(1000, 81, "GOOD");
        report(1000, 81, "GOOD");
        report(2000, 81, "BAD");
        report(3000, 81, "GOOD");
        report(9000, 81, "GOOD");
        assertTrue(outputs("flow").isEmpty());
        report(10000, 82, "GOOD");
        report(11000, 83, "GOOD");
        report(12000, 74, "GOOD");
        report(13000, 74, "GOOD");
        assertEquals(List.of("cool", "hot"), outputs("flow"));
        engine.shutdown("flow").block(TIMEOUT);
        report(14000, 81, "GOOD");
        report(15000, 81, "GOOD");
        assertEquals(List.of("cool", "hot"), outputs("flow"));
        assertEquals(0, engine.getTasks("flow").count().block(TIMEOUT));
    }

    @Test
    void longDelaysDoNotHoldDeviceReportsOrAccumulateUnboundedWork() {
        start("""
            [{"id":"slow","type":"tab"},
             {"id":"sensor","type":"device-property","source":"motor","z":"slow","wires":[["wait"]]},
             {"id":"wait","type":"delay","z":"slow","timeout":1,"timeoutUnits":"hours","wires":[["out"]]},
             {"id":"out","type":"visual-trace","z":"slow","wires":[]}]
            """);
        try {
            // The device publisher must complete independently of the visual delay.
            Flux.range(1, 65).concatMap(i -> bus.publish("/device/p/m/message/property/report", Map.of(
                "deviceId", "m", "timestamp", i * 1000L, "properties", Map.of("temperature", i))))
                .then().block(Duration.ofSeconds(3));
            var events = runs.results("slow", 1, 0, 100);
            assertEquals(65, events.stream().filter(event -> "input".equals(event.outcome())).count());
            assertEquals(1, events.stream().filter(event -> "dropped".equals(event.outcome())).count());
            assertTrue(outputs("slow").isEmpty());
        } finally {
            runs.deactivate("slow");
            engine.shutdown("slow").block(TIMEOUT);
        }
        assertEquals(0, engine.getTasks("slow").count().block(TIMEOUT));
    }

    @Test
    void timerSwitchFilterAndDelayUseExistingExecutors() {
        start(NodeRedRuleModelParserStrategyTest.FLOW.replace("0/10", "0/1").replace("\"timeout\":\"2\"", "\"timeout\":\"1\""));
        Flux.interval(Duration.ofMillis(100))
            .filter(n -> outputs("r1").size() >= 3)
            .next().block(TIMEOUT);
        assertTrue(outputs("r1").stream().allMatch("out"::equals));
        engine.shutdown("r1").block(TIMEOUT);
        assertEquals(0, engine.getTasks("r1").count().block(TIMEOUT));
    }

    private List<String> outputs(String id) {
        return runs.results(id, 1, 0, 100).stream()
                   .filter(result -> "result".equals(result.outcome()))
                   .map(VisualRunRegistry.Result::nodeId)
                   .toList();
    }

    @Test
    void simulationUsesVirtualTimeAndFreshState() {
        var model = parser.parse(NodeRedRuleModelParserStrategyTest.FLOW);
        var steps = VisualSimulation.run(model, List.of(
            new VisualSimulation.Sample("t.1", 1000, 2, null),
            new VisualSimulation.Sample("t.1", 2000, 1, null)
        ));
        assertEquals(List.of(2000L, 3000L), steps.stream().filter(s -> "out".equals(s.nodeId()))
                                                   .map(VisualSimulation.Step::time).toList());
        var sensor = parser.parse(DEVICE);
        var bad = new VisualSimulation.Sample("sensor", 1000, 81, "BAD");
        assertEquals("BAD", VisualSimulation.run(sensor, List.of(bad)).get(0).data().get("quality"));
        var one = List.of(new VisualSimulation.Sample("sensor", 1000, 80, "GOOD"));
        assertEquals(2, VisualSimulation.run(sensor, one).size());
        assertEquals(2, VisualSimulation.run(sensor, one).size());
        assertTrue(outputs("flow").isEmpty());
    }
}
