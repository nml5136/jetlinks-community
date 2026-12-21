package org.jetlinks.community.rule.engine.visual;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.config.ResourceHandlerRegistry;
import org.springframework.web.reactive.config.WebFluxConfigurer;

import java.util.Map;

/** Do not put the editor in Boot's public static directories, or expose API templates as files. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualEditorWebConfiguration implements WebFluxConfigurer {
    @Override
    public void addResourceHandlers(ResourceHandlerRegistry registry) {
        // Only this handler serves TypeScript declarations. Preserve video/mp2t for actual video segments.
        registry.addResourceHandler("/rule-editor/**")
                .addResourceLocations("classpath:/rule-engine/visual-editor/")
                .setCacheControl(CacheControl.noCache())
                .setMediaTypes(Map.of("ts", MediaType.TEXT_PLAIN));
    }
}
