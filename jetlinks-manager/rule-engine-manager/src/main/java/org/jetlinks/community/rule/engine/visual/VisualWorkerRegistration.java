package org.jetlinks.community.rule.engine.visual;

import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.beans.factory.support.BeanDefinitionBuilder;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.context.annotation.ImportBeanDefinitionRegistrar;
import org.springframework.core.type.AnnotationMetadata;

/** Register each executor as its own bean for both the worker registry and the editor availability check. */
final class VisualWorkerRegistration implements ImportBeanDefinitionRegistrar {
    @Override
    public void registerBeanDefinitions(AnnotationMetadata metadata, BeanDefinitionRegistry registry) {
        for (VisualNode type : VisualNode.values()) {
            switch (type) {
                case SCHEDULE, WS_CLIENT, WS_SERVER, COMMENT, TIMER, DELAY, QUERY, SWITCH, PROPERTY, EVENT, STATE, ALARM_STATE,
                     MAPPING, INFO, ALARM, NOTIFY, WINDOW, TRACE -> { }
                default -> registry.registerBeanDefinition("visualWorker_" + type.name(),
                    BeanDefinitionBuilder.genericBeanDefinition(VisualWorker.class)
                        .addConstructorArgValue(type).setAutowireMode(AutowireCapableBeanFactory.AUTOWIRE_CONSTRUCTOR)
                        .getBeanDefinition());
            }
        }
    }
}
