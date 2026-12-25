package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
@EnableEasyormRepository("org.jetlinks.community.rule.engine.visual.store")
@Import({VisualBindings.class, VisualActions.class, VisualDiagnosticStream.class, VisualImports.class,
    VisualCatalog.class, VisualAlarmResources.class, VisualDatabase.class, VisualWorkerRegistration.class})
public class VisualStorageConfiguration {
    @Bean
    VisualRunRegistry.BindingGuard visualBindingGuard(VisualFlowStore store) {
        return store::authorize;
    }

    @Bean
    TaskExecutorProvider visualAlarmExecutor(VisualFlowStore store, VisualRunRegistry runs) {
        return new VisualActionExecutor(VisualNode.ALARM, store, runs);
    }

    @Bean
    TaskExecutorProvider visualNotifyExecutor(VisualFlowStore store, VisualRunRegistry runs) {
        return new VisualActionExecutor(VisualNode.NOTIFY, store, runs);
    }
}
