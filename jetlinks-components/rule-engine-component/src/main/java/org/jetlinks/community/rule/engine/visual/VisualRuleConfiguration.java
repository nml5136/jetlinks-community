package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.core.event.EventBus;
import org.jetlinks.core.device.DeviceRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(VisualRuleProperties.class)
public class VisualRuleConfiguration {

    @Bean
    public NodeRedRuleModelParserStrategy nodeRedRuleModelParserStrategy() {
        return new NodeRedRuleModelParserStrategy();
    }

    @Bean
    public VisualRunRegistry visualRunRegistry(ObjectProvider<VisualRunRegistry.BindingGuard> guard) {
        return new VisualRunRegistry((job, type) -> guard.getObject().verify(job, type));
    }

    @Bean
    public TaskExecutorProvider visualSwitch(VisualRunRegistry registry, VisualRuleProperties properties) {
        return new VisualTaskExecutorProvider(VisualNode.SWITCH, registry, properties, null);
    }

    @Bean
    public TaskExecutorProvider visualWindow(VisualRunRegistry registry, VisualRuleProperties properties) {
        return new VisualTaskExecutorProvider(VisualNode.WINDOW, registry, properties, null);
    }

    @Bean
    public TaskExecutorProvider visualTrace(VisualRunRegistry registry, VisualRuleProperties properties) {
        return new VisualTaskExecutorProvider(VisualNode.TRACE, registry, properties, null);
    }

    @Bean
    public TaskExecutorProvider visualMapping(VisualRunRegistry registry, VisualRuleProperties properties) {
        return new VisualTaskExecutorProvider(VisualNode.MAPPING, registry, properties, null);
    }

    @Bean
    public TaskExecutorProvider visualDeviceInfo(VisualRunRegistry registry, VisualRuleProperties properties,
                                                 ObjectProvider<DeviceRegistry> devices) {
        return new VisualTaskExecutorProvider(VisualNode.INFO, registry, properties, null, devices.getIfAvailable());
    }

    @Bean
    public TaskExecutorProvider visualEvent(VisualRunRegistry registry, VisualRuleProperties properties, EventBus bus) {
        return new VisualTaskExecutorProvider(VisualNode.EVENT, registry, properties, bus);
    }

    @Bean
    public TaskExecutorProvider visualDeviceState(VisualRunRegistry registry, VisualRuleProperties properties, EventBus bus) {
        return new VisualTaskExecutorProvider(VisualNode.STATE, registry, properties, bus);
    }

    @Bean
    public TaskExecutorProvider visualAlarmState(VisualRunRegistry registry, VisualRuleProperties properties, EventBus bus) {
        return new VisualTaskExecutorProvider(VisualNode.ALARM_STATE, registry, properties, bus);
    }

    @Bean
    public TaskExecutorProvider visualProperty(VisualRunRegistry registry, VisualRuleProperties properties, EventBus bus) {
        return new VisualTaskExecutorProvider(VisualNode.PROPERTY, registry, properties, bus);
    }
}
