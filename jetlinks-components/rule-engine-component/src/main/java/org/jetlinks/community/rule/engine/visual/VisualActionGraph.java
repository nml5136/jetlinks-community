package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.model.RuleNodeModel;

import java.util.*;

/** Derive authority from the graph. Only one property and one pair of opposite ports may own an alarm. */
final class VisualActionGraph {
    private VisualActionGraph() {}

    @SuppressWarnings("unchecked")
    static void validate(Map<String, RuleNodeModel> tasks) {
        Set<Object> indexes = new HashSet<>();
        Map<String, Set<String>> pairs = new HashMap<>();
        Map<String, String> owners = new HashMap<>();
        Set<String> notified = new HashSet<>();
        for (var node : tasks.values()) {
            var config = node.getConfiguration();
            switch (VisualNode.ofExecutor(node.getExecutor())) {
                case ALARM -> {
                    if (!indexes.add(config.get("_actionId"))) {
                        throw error(node, "告警动作索引重复，请重新创建这个节点");
                    }
                    RuleNodeModel window = onlyInput(node);
                    if (!VisualNode.WINDOW.type.equals(window.getExecutor())) {
                        throw error(node, "告警必须直接连接持续阈值的对应输出");
                    }
                    RuleNodeModel input = onlyInput(window);
                    while (isMapping(input)) {
                        input = onlyInput(input);
                    }
                    if (!VisualNode.PROPERTY.type.equals(input.getExecutor())) {
                        throw error(node, "告警窗口必须来自唯一的设备属性");
                    }
                    Object source = input.getConfiguration().get("source");
                    String selected = (String) config.get("alarm");
                    if (selected.startsWith("@")) {
                        VisualRef.parts(selected, "a", 2, node.getId(), "alarm");
                    }
                    String alias = selected.startsWith("@") ? selected + ":" + source : selected;
                    node.addConfiguration("alarm", alias);
                    String mode = (String) config.get("mode");
                    List<List<String>> ports = (List<List<String>>) window.getConfiguration().get("ports");
                    int port = "trigger".equals(mode) ? 0 : 1;
                    if (!ports.get(port).contains(node.getId())
                        || !pairs.computeIfAbsent(window.getId(), key -> new HashSet<>()).add(mode)
                        || !window.getConfiguration().computeIfAbsent("alarm", key -> alias).equals(alias)
                        || !owners.computeIfAbsent(alias, key -> window.getId()).equals(window.getId())) {
                        throw error(node, "每个告警只允许同一窗口的第一路触发和第二路解除各一次");
                    }
                    input.addConfiguration("ordered", true);
                    node.addConfiguration("source", source);
                    window.addConfiguration("source", source);
                    node.addConfiguration("window", window.getId());
                }
                case NOTIFY -> {
                    if (VisualRef.template(config.get("channel"))) {
                        break;
                    }
                    var alarm = onlyInput(node);
                    if (!VisualNode.ALARM.executor().equals(alarm.getExecutor())
                        || !"trigger".equals(alarm.getConfiguration().get("mode"))
                        || !notified.add(alarm.getId() + ":" + config.get("channel"))) {
                        throw error(node, "同一通知渠道只能直接连接同一告警的首次触发一次");
                    }
                    node.addConfiguration("alarmNode", alarm.getId());
                    node.addConfiguration("_actionId", alarm.getConfiguration().get("_actionId"));
                }
                case INFO -> {
                    if (Boolean.TRUE.equals(config.get("selected"))) break;
                    var source = onlyInput(node);
                    if (!EnumSet.of(VisualNode.PROPERTY, VisualNode.EVENT, VisualNode.STATE)
                                .contains(VisualNode.ofExecutor(source.getExecutor()))) {
                        throw error(node, "设备信息仅允许直接查询来源设备");
                    }
                    node.addConfiguration("origin", source.getExecutor());
                    node.addConfiguration("source", source.getConfiguration().get("source"));
                    source.addConfiguration("ordered", true);
                }
                default -> { }
            }
        }
        // Alarm references are derived from the upstream property, independent of JSON order.
        tasks.values().stream().filter(node -> node.getConfiguration().containsKey("alarmNode")).forEach(node ->
            node.addConfiguration("alarm", tasks.get(node.getConfiguration().get("alarmNode")).getConfiguration().get("alarm")));
        pairs.forEach((window, modes) -> {
            if (modes.size() != 2) {
                throw error(tasks.get(window), "请同时配置同一告警的触发与解除");
            }
        });
    }

    private static boolean isMapping(RuleNodeModel node) {
        return VisualNode.MAPPING.executor().equals(node.getExecutor())
            || VisualNode.INFO.executor().equals(node.getExecutor()) && !Boolean.TRUE.equals(node.getConfiguration().get("selected"));
    }

    private static RuleNodeModel onlyInput(RuleNodeModel node) {
        if (node.getInputs().size() != 1) {
            throw error(node, "需要唯一的上游输入");
        }
        return node.getInputs().get(0).getSource();
    }

    private static VisualFlowException error(RuleNodeModel node, String message) {
        return new VisualFlowException(node.getId(), "wires", message);
    }
}
