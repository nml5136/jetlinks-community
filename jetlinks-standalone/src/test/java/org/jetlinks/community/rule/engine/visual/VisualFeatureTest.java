package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.community.rule.engine.configuration.RuleEngineConfiguration;
import org.jetlinks.community.standalone.rule.VisualMenuInitializer;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;
import org.jetlinks.rule.engine.model.DefaultRuleModelParser;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.core.env.MapPropertySource;
import org.springframework.web.reactive.config.EnableWebFlux;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class VisualFeatureTest {
    @TestConfiguration(proxyBeanMethods = false)
    @EnableWebFlux
    @ComponentScan(basePackageClasses = VisualFlowService.class,
        excludeFilters = @ComponentScan.Filter(type = FilterType.ANNOTATION, classes = TestConfiguration.class))
    static class Disabled {
    }

    @Test
    void absentOrDisabledSwitchDoesNotRequireStorageRegisterExecutorsOrServeAssets() {
        for (boolean configured : new boolean[]{false, true}) {
            try (var context = new AnnotationConfigApplicationContext()) {
                if (configured) {
                    context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("switches",
                        Map.of("rule.engine.visual.enabled", "false", "rule.engine.visual.runtime-enabled", "true")));
                }
                context.register(Disabled.class, VisualMenuInitializer.class);
                context.refresh();
                for (Class<?> type : new Class<?>[] {VisualFlowStore.class, VisualStorageConfiguration.class,
                    VisualMenuInitializer.class, VisualEditorResources.class, VisualInstanceController.class,
                    VisualEditorController.class, VisualRecovery.class, TaskExecutorProvider.class, VisualRunRegistry.class}) {
                    assertTrue(context.getBeansOfType(type).isEmpty(), type.getName());
                }
                var parser = new RuleEngineConfiguration().defaultRuleModelParser(
                    context.getBeanProvider(NodeRedRuleModelParserStrategy.class));
                assertEquals(new DefaultRuleModelParser().getAllSupportFormat(), parser.getAllSupportFormat());
                assertFalse(parser.getAllSupportFormat().contains("node-red"));
                var http = WebTestClient.bindToApplicationContext(context).build();
                for (String path : new String[]{"/rule-editor/index.html", "/rule-editor/settings",
                    "/rule-editor/flows?id=example", "/rule-engine/instance/example"}) {
                    http.get().uri(path).exchange().expectStatus().isNotFound();
                }
            }
        }
    }
}
