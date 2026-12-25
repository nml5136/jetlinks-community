package org.jetlinks.community.standalone.media;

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
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 原生分析入口独立安装，站点尚未接入推理服务也可查看接入提示。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "media.analytics", name = "menu-enabled", matchIfMissing = true)
public class AnalyticsMenuInitializer implements CommandLineRunner {

    private static final String SCOPE = "video-analysis-menu-init";
    private static final String OWNER = "iot";
    private static final String PARENT = "device";
    private static final String CODE = "video-analysis";
    private static final String URL = "/iot/device/video-analysis";

    private final DefaultMenuService menus;
    private final ConfigManager configs;
    private final TransactionalOperator transactions;

    @Override
    public void run(String... args) {
        install().subscribe(null, error -> log.error("初始化视频分析菜单失败", error));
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
            .where(MenuEntity::getId, CODE)
            .or(MenuEntity::getCode, CODE)
            .or(MenuEntity::getUrl, URL)
            .execute(menus::query)
            .count()
            .filter(count -> count == 0)
            .flatMap(ignore -> menus.save(createMenu(parent)))
            .then();
    }

    static MenuEntity createMenu(MenuEntity parent) {
        MenuEntity menu = new MenuEntity();
        menu.setId(CODE);
        menu.setOwner(OWNER);
        menu.setParentId(parent.getId());
        menu.setCode(CODE);
        menu.setName("视频分析");
        menu.setIcon("icon-shipinwangguan");
        menu.setUrl(URL);
        menu.setStatus((byte) 1);
        menu.setSortIndex(92L);
        menu.setOptions(Map.of("show", true, "meta", Map.of("componentCode", "video-analysis")));
        String resource = "video-analytics";
        menu.setPermissions(List.of(
            PermissionInfo.of(resource, Set.of("query")),
            PermissionInfo.of("video-binding", Set.of("query"))
        ));
        menu.setButtons(List.of(
            MenuButtonInfo.of("save", "设计与试运行", resource, "save"),
            MenuButtonInfo.of("publish", "生产发布及灰度", resource, "publish"),
            MenuButtonInfo.of("manage", "维护算法及模型", resource, "manage"),
            MenuButtonInfo.of("review", "复核分析事件", resource, "review"),
            MenuButtonInfo.of("evidence", "查看分析证据", resource, "evidence"),
            MenuButtonInfo.of("play", "实时视频", "video-binding", "play"),
            MenuButtonInfo.of("snapshot", "抓图标定", "video-binding", "snapshot")
        ));
        return menu;
    }
}
