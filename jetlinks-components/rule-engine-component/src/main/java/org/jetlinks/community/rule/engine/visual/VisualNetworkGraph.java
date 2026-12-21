package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.rule.engine.api.model.RuleNodeModel;

import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualNode.*;

/** Preserve request/session ownership across regular wires and link nodes. */
final class VisualNetworkGraph {
    private VisualNetworkGraph() {}

    static void validate(Map<String, RuleNodeModel> tasks) {
        Set<String> replies = new HashSet<>();
        Set<List<Object>> routes = new HashSet<>();
        for (var task : tasks.values()) {
            var cfg = task.getConfiguration();
            var type = ofExecutor(task.getExecutor());
            if (type == HTTP_IN || type == WS_IN && "server".equals(cfg.get("mode")) || type == UDP_IN) {
                if (!routes.add(List.of(type, cfg.get("resource"), cfg.getOrDefault("method", ""), cfg.getOrDefault("path", "")))) {
                    throw new VisualFlowException(task.getId(), "resource", "当前流程已占用该监听地址");
                }
            }
            if (type == HTTP_RESPONSE || type == WS_OUT && "server".equals(cfg.get("mode"))) {
                Deque<RuleNodeModel> pending = new ArrayDeque<>();
                Set<String> visited = new HashSet<>();
                pending.add(task);
                while (!pending.isEmpty()) {
                    var node = pending.remove();
                    if (!visited.add(node.getId())) continue;
                    if (node.getInputs().isEmpty()) {
                        var source = ofExecutor(node.getExecutor());
                        if (type == HTTP_RESPONSE && source == HTTP_IN) {
                            replies.add(node.getId());
                        } else if (type != WS_OUT || source != WS_IN
                            || !Objects.equals(cfg.get("server"), node.getConfiguration().get("server"))) {
                            throw new VisualFlowException(task.getId(), "wires", type == HTTP_RESPONSE
                                ? "响应只能使用 HTTP 监听分支的请求" : "向客户端回复时请连接同一 WebSocket 监听分支");
                        }
                    } else {
                        node.getInputs().forEach(edge -> pending.add(edge.getSource()));
                    }
                }
            }
        }
        for (var node : tasks.values()) {
            if (HTTP_IN.executor().equals(node.getExecutor()) && !replies.contains(node.getId())) {
                throw new VisualFlowException(node.getId(), "wires", "请为 HTTP 请求连接响应节点");
            }
        }
    }
}
