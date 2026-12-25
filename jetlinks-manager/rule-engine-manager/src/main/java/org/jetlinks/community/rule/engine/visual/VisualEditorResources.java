package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.exception.BusinessException;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualFlowStore.JSON;

/** No user file names, uploaded scripts or node packages are resolved on this path. */
@RestController
@RequestMapping("/rule-editor")
@Authorize
@Resource(id = VisualAccess.RESOURCE, name = "规则编排")
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualEditorResources {
    private final VisualFlowStore store;
    private final Map<String, String> resources = new HashMap<>();
    private final Map<VisualNode, String> panels = new EnumMap<>(VisualNode.class);

    public VisualEditorResources(VisualFlowStore store) throws IOException {
        this.store = store;
        for (String json : List.of("settings", "theme", "icons", "messages",
                                   "locales/editor", "locales/node-red", "locales/infotips", "locales/jsonata")) {
            resources.put(json, load(json + ".json"));
        }
        for (VisualNode node : VisualNode.values()) {
            String panel = load("panels/" + node.type.replace(' ', '-') + ".html");
            if (!panel.contains("registerType('" + node.type + "'") || !panel.contains("data-help-name=\"" + node.type + "\"")) {
                throw new IllegalStateException("缺少节点配置或帮助 " + node.type);
            }
            panels.put(node, panel);
        }
    }

    private static String load(String path) throws IOException {
        return new ClassPathResource("rule-engine/visual-api/" + path).getContentAsString(StandardCharsets.UTF_8);
    }

    @GetMapping(value = "/settings", produces = MediaType.APPLICATION_JSON_VALUE)
    @QueryAction
    public Mono<ResponseEntity<String>> settings() {
        return VisualAccess.current().flatMap(auth -> store.actions.options().flatMap(options -> Mono.fromCallable(() -> {
            ObjectNode settings = (ObjectNode) JSON.readTree(resources.get("settings"));
            boolean edit = auth.hasPermission(VisualAccess.RESOURCE, "save");
            settings.put("visualEditable", edit);
            settings.put("visualValidate", edit && auth.hasPermission(VisualAccess.RESOURCE, "validate"));
            settings.set("visualSources", JSON.valueToTree(options.sources()));
            settings.set("visualEvents", JSON.valueToTree(options.events()));
            settings.set("visualAlarmInputs", JSON.valueToTree(options.alarmInputs()));
            settings.set("visualAlarms", JSON.valueToTree(options.alarms()));
            settings.set("visualNotifications", JSON.valueToTree(options.notifications()));
            settings.put("visualActionsEnabled", store.settings.isActionsEnabled());
            settings.put("visualConnections", edit && auth.hasPermission("network-config", "query")
                && auth.hasPermission("network-config", "save"));
            settings.put("visualRemoveConnection", edit && auth.hasPermission("network-config", "delete"));
            settings.putObject("user").put("permissions", edit ? "*" : "read");
            return raw(MediaType.APPLICATION_JSON, settings.toString());
        })));
    }

    @GetMapping(value = "/resources/{kind}", produces = MediaType.APPLICATION_JSON_VALUE)
    @QueryAction
    public Mono<ResponseEntity<List<VisualResourceProvider.Option>>> options(
        @PathVariable String kind, @RequestParam(defaultValue = "") String parent,
        @RequestParam(defaultValue = "") String id, @RequestParam(defaultValue = "") String search,
        @RequestParam(defaultValue = "0") int page) {
        return VisualAccess.current().flatMap(auth -> {
            if (!auth.hasPermission(VisualAccess.RESOURCE, "save") && !auth.hasPermission(VisualAccess.RESOURCE, "import")) {
                return Mono.error(new BusinessException("无权选择流程资源", 403));
            }
            return store.actions.catalog.list(auth, new VisualResourceProvider.Lookup(kind, parent, id, search.trim(), page))
                .collectList().map(rows -> ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(rows));
        });
    }

    @GetMapping(value = "/{asset:theme|icons}", produces = MediaType.APPLICATION_JSON_VALUE)
    @QueryAction
    public Mono<ResponseEntity<String>> metadata(@PathVariable String asset) {
        return Mono.just(raw(MediaType.APPLICATION_JSON, resources.get(asset)));
    }

    @GetMapping(value = "/locales/{ns}", produces = MediaType.APPLICATION_JSON_VALUE)
    @QueryAction
    public Mono<ResponseEntity<String>> locale(@PathVariable String ns) {
        String data = resources.get("locales/" + ("jetlinks".equals(ns) ? "node-red" : ns));
        if (data == null) {
            throw new BusinessException("语言包不存在", 404);
        }
        return Mono.just(raw(MediaType.APPLICATION_JSON, data));
    }

    @GetMapping(value = "/nodes/messages", produces = MediaType.APPLICATION_JSON_VALUE)
    @QueryAction
    public Mono<ResponseEntity<String>> messages() {
        return Mono.just(raw(MediaType.APPLICATION_JSON, resources.get("messages")));
    }

    @GetMapping(value = "/nodes", produces = MediaType.APPLICATION_JSON_VALUE)
    @QueryAction
    public Mono<ResponseEntity<String>> nodes() {
        var list = JSON.createArrayNode();
        for (VisualNode node : panels.keySet()) {
            list.addObject().put("id", "node-red/" + node.type).put("name", node.label).put("enabled", true)
                .put("module", "node-red").put("version", "1.0.0").putArray("types").add(node.type);
        }
        return Mono.just(raw(MediaType.APPLICATION_JSON, list.toString()));
    }

    @GetMapping(value = "/nodes", produces = MediaType.TEXT_HTML_VALUE)
    @QueryAction
    public Mono<ResponseEntity<String>> configuration() {
        StringBuilder html = new StringBuilder();
        for (VisualNode node : panels.keySet()) {
            html.append("<!-- --- [red-module:node-red] --- -->\n").append(panels.get(node)).append('\n');
        }
        return Mono.just(raw(MediaType.TEXT_HTML, html.toString()));
    }

    private static ResponseEntity<String> raw(MediaType type, String data) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).varyBy("Accept", "Accept-Language")
                             .contentType(new MediaType(type, StandardCharsets.UTF_8)).body(data);
    }
}
