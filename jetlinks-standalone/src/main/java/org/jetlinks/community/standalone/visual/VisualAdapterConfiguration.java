package org.jetlinks.community.standalone.visual;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/** The standalone distribution owns the cross-module adapters. Scene wiring is unchanged. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
@Import({VisualDeviceResources.class, VisualNotificationResources.class, VisualPointResources.class,
    VisualNetworkResources.class, VisualPluginResources.class, VisualConnections.class, VisualHttpClient.class,
    VisualRemoteTable.class, VisualBrokerResources.class, VisualSocketResources.class})
public class VisualAdapterConfiguration {
}
