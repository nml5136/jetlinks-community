package org.jetlinks.community.standalone.modbus;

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
import org.springframework.boot.autoconfigure.condition.ConditionalOnResource;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 将同源数采页面接入 Community 的设备管理菜单。只安装一次，菜单和角色授权随后由管理员维护。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnResource(resources = {"classpath:/static/index.html", "classpath:/static/modbus-ui/index.html"})
public class ModbusMenuInitializer implements CommandLineRunner {

    private static final String SCOPE = "modbus-menu-init";
    private static final String OWNER = "iot";
    private static final String PARENT = "device";
    private static final String CODE = "modbus-channel";
    private static final String URL = "/iot/device/modbus";

    private final DefaultMenuService menus;
    private final ConfigManager configs;
    private final TransactionalOperator transactions;

    @Override
    public void run(String... args) {
        install().subscribe(null, error -> log.error("初始化数据采集菜单失败", error));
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

    private static MenuEntity createMenu(MenuEntity parent) {
        MenuEntity menu = new MenuEntity();
        menu.setId(CODE);
        menu.setOwner(OWNER);
        menu.setParentId(parent.getId());
        menu.setCode(CODE);
        menu.setName("数据采集");
        menu.setIcon("icon-a-ModbusTCPjieru");
        menu.setUrl(URL);
        menu.setStatus((byte) 1);
        menu.setSortIndex(90L);
        // Community BaseSubApp 根据 appUrl 自动拼接 /index.html。
        menu.setOptions(Map.of("show", true, "meta", Map.of("appName", "modbus", "appUrl", "/modbus-ui")));
        menu.setPermissions(List.of(PermissionInfo.of(CODE, Set.of("query"))));
        menu.setButtons(List.of(
            MenuButtonInfo.of("save", "配置", CODE, "save"),
            MenuButtonInfo.of("delete", "删除", CODE, "delete"),
            MenuButtonInfo.of("read", "试读", CODE, "read")
        ));
        return menu;
    }
}
