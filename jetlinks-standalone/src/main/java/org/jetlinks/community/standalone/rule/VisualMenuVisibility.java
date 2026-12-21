package org.jetlinks.community.standalone.rule;

import org.jetlinks.community.auth.entity.MenuView;
import org.jetlinks.community.auth.service.DefaultMenuService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Component;

/** A previously installed menu survives a feature rollback. Only hide our own navigation entry. */
@Component
final class VisualMenuVisibility implements DefaultMenuService.UserMenuVisibility {
    private final boolean available;

    VisualMenuVisibility(@Value("${rule.engine.visual.enabled:false}") boolean enabled,
                         @Value("classpath:/rule-engine/visual-editor/index.html") Resource editor) {
        available = enabled && editor.exists();
    }

    @Override
    public boolean isVisible(MenuView menu) {
        return available || !VisualMenuInitializer.CODE.equals(menu.getCode())
            || !VisualMenuInitializer.OWNER.equals(menu.getOwner())
            || menu.getOptions() == null || !Boolean.TRUE.equals(menu.getOptions().get("visualRuleEditor"));
    }
}
