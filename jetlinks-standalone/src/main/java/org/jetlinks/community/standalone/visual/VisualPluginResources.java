package org.jetlinks.community.standalone.visual;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.Authentication;
import org.jetlinks.community.plugin.PluginDriverManager;
import org.jetlinks.community.plugin.context.*;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.plugin.core.PluginDriver;
import org.jetlinks.plugin.core.PluginRegistry;
import org.jetlinks.plugin.core.ServiceRegistry;
import org.jetlinks.plugin.internal.InternalPluginType;
import org.jetlinks.plugin.internal.rule.RuleEnginePlugin;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

@RequiredArgsConstructor
final class VisualPluginResources implements VisualResourceProvider, VisualConnector {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ObjectProvider<PluginDriverManager> drivers;
    private final ObjectProvider<PluginRegistry> plugins;
    private final ObjectProvider<ServiceRegistry> services;

    public Set<String> kinds() {
        return Set.of("plugin", "plugin-parameters");
    }

    public Set<VisualNode> nodes() {
        return Set.of(VisualNode.PLUGIN);
    }

    private static boolean supported(PluginDriver driver) {
        return InternalPluginType.ruleEngine.getId().equals(driver.getType().getId());
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        VisualResourceProvider.allow(auth, "plugin-driver", "query");
        VisualResourceProvider.allow(auth, "plugin-driver", "save");
        if ("plugin-parameters".equals(query.kind())) {
            return drivers.getObject().getDriver(query.parents(1)[0]).filter(VisualPluginResources::supported)
                .flatMapMany(driver -> {
                    var extra = driver.getDescription().getOthers();
                    if (extra == null || extra.get("configMetadata") == null) return Flux.empty();
                    var columns = JSON.valueToTree(extra.get("configMetadata")).path("properties");
                    if (!columns.isArray()) return Flux.empty();
                    return query.page(Flux.fromIterable(columns)
                        .filter(field -> !field.path("type").asText("").equalsIgnoreCase("password"))
                        .map(field -> new Option(field.path("property").asText(""), field.path("name").asText(""))));
                });
        }
        return query.page(drivers.getObject().getDrivers().filter(VisualPluginResources::supported)
            .map(PluginDriver::getDescription).map(driver -> new Option(driver.getId(),
                driver.getName() + " · " + driver.getVersion(), "@plugin:" + driver.getId())));
    }

    private static Map<String, Object> options(String id, Map<String, Object> config) {
        try {
            var options = JSON.readValue((String) config.get("options"), new TypeReference<Map<String, Object>>() {});
            if (options == null || options.size() > 32 || options.values().stream()
                .anyMatch(value -> !(value instanceof Number || value instanceof Boolean || value instanceof String))) {
                throw new IllegalArgumentException();
            }
            return options;
        } catch (Exception error) {
            throw new VisualFlowException(id, "options", "请填写 JSON 对象，最多支持 32 个标量参数");
        }
    }

    public Mono<Void> validate(VisualNode type, String id, Map<String, Object> config) {
        options(id, config);
        return Mono.empty();
    }

    public Mono<Void> attach(ExecutionContext context) {
        var job = context.getJob();
        String pluginId = job.getInstanceId() + "_" + job.getNodeId();
        String driverId = VisualRef.parts((String) job.getConfiguration().get("resource"), "plugin", 2, job.getNodeId(), "resource")[1];
        var scheduler = new ClusterPluginScheduler("visual-plugin:" + pluginId, context.monitor());
        var env = new SimplePluginEnvironment(options(job.getNodeId(), job.getConfiguration()));
        return Mono.usingWhen(
            drivers.getObject().getDriver(driverId).filter(VisualPluginResources::supported)
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("规则插件已卸载")))
                .flatMap(driver -> Mono.fromCallable(() -> Files.createDirectories(Path.of("data", "visual-plugins", pluginId)).toFile())
                    .subscribeOn(Schedulers.boundedElastic())
                    .flatMap(directory -> driver.createPlugin(pluginId, DefaultPluginContext.of(plugins.getObject(),
                        new CompositeServiceRegistry(List.of(CommandServiceRegistry.instance(), services.getObject())),
                        env, context.monitor(), scheduler, directory)))),
            plugin -> Mono.<Void>create(sink -> sink.onDispose(plugin.unwrap(RuleEnginePlugin.class).start(context))),
            plugin -> plugin.shutdown()
        ).doFinally(signal -> scheduler.dispose());
    }
}
