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
import org.springframework.boot.autoconfigure.condition.ConditionalOnResource;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Separate installation marker so upgrading an existing station never resets its original video menu. */
@Component
@ConditionalOnResource(resources = {"classpath:/static/index.html", "classpath:/static/media-ui/index.html"})
@RequiredArgsConstructor
@Slf4j
public class AnalyticsMenuInitializer implements CommandLineRunner {
    static final String ROOT = "video-analytics";
    static final String MARKER = "video-analytics-menu-v1";
    private static final String RESOURCE = "video-binding";
    private final DefaultMenuService menus;
    private final ConfigManager configs;
    private final TransactionalOperator transactions;

    @Override
    public void run(String... args) {
        install().subscribe(null, e -> log.error("初始化视频智能分析菜单失败", e));
    }

    @EventListener
    public void onMenuSaved(EntitySavedEvent<MenuEntity> event) {
        if (event.getEntity().stream().anyMatch(item -> "iot".equals(item.getOwner()) && "iot".equals(item.getCode()))) {
            event.async(install());
        }
    }

    Mono<Void> install() {
        return configs.getProperties(MARKER)
            .filter(settings -> !settings.getBoolean("installed", false))
            .flatMap(ignore -> QueryParamEntity.newQuery().where(MenuEntity::getOwner, "iot")
                .and(MenuEntity::getCode, "iot").execute(menus::query).next())
            .flatMap(ignore -> {
                List<MenuEntity> tree = definitions();
                return QueryParamEntity.newQuery()
                    .where().in(MenuEntity::getId, tree.stream().map(MenuEntity::getId).toList())
                    .or().in(MenuEntity::getCode, tree.stream().map(MenuEntity::getCode).toList())
                    .or().in(MenuEntity::getUrl, tree.stream().map(MenuEntity::getUrl).toList())
                    .execute(menus::query)
                    .count()
                    .filter(count -> count == 0)
                    .flatMapMany(count -> Flux.fromIterable(tree).concatMap(menu -> menus.save(menu)))
                    .then(Mono.defer(() -> configs.setProperties(MARKER, Map.of("installed", true))));
            })
            .as(transactions::transactional);
    }

    public static List<MenuEntity> definitions() {
        List<MenuEntity> menus = new ArrayList<>();
        menus.add(entry("", "视频智能分析", 2));
        menus.add(entry("resources", "视频资源管理", 1, "play", "snapshot", "save", "delete"));
        menus.add(entry("live", "实时分析与算法调试", 2, "save"));
        menus.add(entry("tasks", "分析任务管理", 3, "save"));
        menus.add(entry("algorithms", "算法管理", 4, "save"));
        menus.add(entry("models", "模型管理", 5, "save"));
        menus.add(entry("meters", "仪表识别与标定", 6, "save"));
        menus.add(entry("events", "分析事件记录", 7));
        menus.add(entry("monitor", "推理服务监控", 8));
        return menus;
    }

    private static MenuEntity entry(String section, String label, long order, String... buttons) {
        boolean root = section.isEmpty();
        var item = new MenuEntity();
        String code = root ? ROOT : ROOT + "-" + section;
        item.setId(code);
        item.setCode(code);
        item.setOwner("iot");
        item.setName(label);
        item.setSortIndex(order);
        item.setStatus((byte) 1);
        item.setUrl("/" + ROOT + (root ? "" : "/" + section));
        if (root) {
            item.setIcon("icon-shipinwangguan");
            item.setOptions(Map.of("show", true));
            item.setPermissions(List.of());
        } else {
            item.setParentId(ROOT);
            item.setOptions(Map.of("show", true, "meta", Map.of("componentCode", "VideoWorkbench", "section", section)));
            Set<String> actions = "resources".equals(section) ? Set.of("query") : Set.of("query", "play");
            item.setPermissions(List.of(PermissionInfo.of(RESOURCE, actions)));
        }
        var labels = Map.of("play", "预览", "snapshot", "截图", "save", "配置", "delete", "解绑");
        item.setButtons(java.util.Arrays.stream(buttons)
            .map(id -> MenuButtonInfo.of(id, labels.get(id), RESOURCE, id)).toList());
        return item;
    }
}
