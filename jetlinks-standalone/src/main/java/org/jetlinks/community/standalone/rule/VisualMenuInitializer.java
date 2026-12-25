package org.jetlinks.community.standalone.rule;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.api.crud.entity.QueryParamEntity;
import org.hswebframework.web.crud.events.EntitySavedEvent;
import org.jetlinks.community.auth.entity.MenuButtonInfo;
import org.jetlinks.community.auth.entity.MenuEntity;
import org.jetlinks.community.auth.entity.PermissionInfo;
import org.jetlinks.community.auth.service.DefaultMenuService;
import org.jetlinks.community.config.ConfigManager;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnResource;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 在已有的规则引擎菜单下增补原生规则编排页面。只安装一次，菜单和角色授权随后由管理员维护。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
@ConditionalOnResource(resources = {"classpath:/static/visual-rule-ui.json", "classpath:/rule-engine/visual-editor/index.html"})
public class VisualMenuInitializer implements CommandLineRunner {

    private static final String SCOPE = "visual-rule-menu-init";
    static final String OWNER = "iot";
    private static final String PARENT = "rule-engine";
    static final String CODE = "rule-engine/Instance";
    private static final String MENU_ID = "898001f2efa11f93253d67a254904ead";
    private static final String RESOURCE = "rule-instance";
    private static final String URL = "/iot/rule-engine/Instance";

    private final DefaultMenuService menus;
    private final ConfigManager configs;
    private final TransactionalOperator transactions;

    @Override
    public void run(String... args) {
        install().subscribe(null, error -> log.error("初始化规则编排菜单失败", error));
    }

    // 新库启动时还没有菜单，初始化向导随后通过 /menu/iot/_all 保存整棵菜单树。
    @EventListener
    public void onMenuSaved(EntitySavedEvent<MenuEntity> event) {
        if (event.getEntity().stream().anyMatch(menu -> OWNER.equals(menu.getOwner()) && PARENT.equals(menu.getCode()))) {
            event.async(install());
        }
    }

    Mono<Void> install() {
        return configs.getProperties(SCOPE)
            .filter(config -> !config.getBoolean("installed", false))
            .flatMap(ignore -> QueryParamEntity.newQuery()
                .where(MenuEntity::getOwner, OWNER)
                .and(MenuEntity::getCode, PARENT)
                .execute(menus::query)
                .singleOrEmpty())
            .flatMap(parent -> installUnder(parent)
                .then(Mono.defer(() -> configs.setProperties(SCOPE, Map.of("installed", true)))))
            .as(transactions::transactional);
    }

    private Mono<Void> installUnder(MenuEntity parent) {
        return QueryParamEntity.newQuery()
            .where(MenuEntity::getId, MENU_ID)
            .or(MenuEntity::getCode, CODE)
            .or(MenuEntity::getUrl, URL)
            .execute(menus::query)
            .count()
            .filter(count -> count == 0)
            .flatMap(ignore -> menus.save(createMenu(parent)))
            .then();
    }

    private static MenuEntity createMenu(MenuEntity parent) {
        MenuEntity menu = new MenuEntity();
        menu.setId(MENU_ID);
        menu.setOwner(OWNER);
        menu.setParentId(parent.getId());
        menu.setCode(CODE);
        menu.setName("规则编排");
        menu.setIcon("icon-changjingliandong");
        menu.setUrl(URL);
        menu.setStatus((byte) 1);
        menu.setSortIndex(1L);
        menu.setOptions(Map.of("show", true, "visualRuleEditor", true));
        menu.setPermissions(List.of(PermissionInfo.of(RESOURCE, Set.of("query"))));
        menu.setButtons(List.of(
            MenuButtonInfo.of("view", "查看", RESOURCE, "query"),
            MenuButtonInfo.of("add", "新增", RESOURCE, "save"),
            MenuButtonInfo.of("update", "编辑", RESOURCE, "save"),
            MenuButtonInfo.of("validate", "校验", RESOURCE, "validate"),
            MenuButtonInfo.of("simulate", "模拟", RESOURCE, "simulate"),
            MenuButtonInfo.of("submit", "提交审核", RESOURCE, "submit"),
            MenuButtonInfo.of("review", "审核", RESOURCE, "review"),
            MenuButtonInfo.of("publish", "发布", RESOURCE, "publish"),
            MenuButtonInfo.of("rollback", "回退", RESOURCE, "rollback"),
            MenuButtonInfo.of("start", "启用", RESOURCE, "start"),
            MenuButtonInfo.of("stop", "停用", RESOURCE, "stop"),
            MenuButtonInfo.of("debug", "运行诊断", RESOURCE, "debug"),
            MenuButtonInfo.of("import", "导入", RESOURCE, "import"),
            MenuButtonInfo.of("export", "导出", RESOURCE, "export"),
            MenuButtonInfo.of("delete", "删除", RESOURCE, "delete")
        ));
        return menu;
    }
}
