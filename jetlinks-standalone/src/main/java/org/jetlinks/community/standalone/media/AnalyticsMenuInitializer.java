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

import java.util.*;

/** One-time upgrade from the device entry and the V3 VideoWorkbench, retaining menu identities. */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "media.analytics", name = "menu-enabled", matchIfMissing = true)
public class AnalyticsMenuInitializer implements CommandLineRunner {
    private static final String SCOPE = "video-analysis-workspace-2";
    private static final String OWNER = "iot";
    private static final String ROOT = "video-analytics";
    private static final String URL = "/video-analytics";
    private static final String ENTRY = "video-analysis";
    private static final List<Page> PAGES = List.of(
        new Page("overview", "分析总览", "Overview", "icon-zhihuishequ"),
        new Page("resources", "视频通道", "Video channels", "icon-shipinwangguan"),
        new Page("live", "实时分析", "Live analysis", "icon-shipinwangguan"),
        new Page("tasks", "分析任务", "Analysis tasks", "icon-shebei"),
        new Page("algorithms", "算法管理", "Algorithms", "icon-yunwei"),
        new Page("models", "模型管理", "Models", "icon-wulianwang"),
        new Page("meters", "点位监测", "Measurement points", "icon-shebei"),
        new Page("events", "分析事件", "Events", "icon-gaojing"),
        new Page("lab", "算法实验室", "Lab", "icon-yunwei"),
        new Page("monitor", "服务运维", "Service operations", "icon-xitongguanli1"));

    private record Page(String slug, String title, String english, String icon) {
        String code() { return slug.equals("overview") ? ENTRY : ROOT + "-" + slug; }
    }

    private final DefaultMenuService menus;
    private final ConfigManager configs;
    private final TransactionalOperator transactions;

    @Override
    public void run(String... args) {
        install().subscribe(null, error -> log.error("初始化视频智能分析菜单失败", error));
    }

    @EventListener
    public void onMenuSaved(EntitySavedEvent<MenuEntity> event) {
        if (event.getEntity().stream().anyMatch(m -> OWNER.equals(m.getOwner()) && "device".equals(m.getCode()))) {
            event.async(install());
        }
    }

    Mono<Void> install() {
        return configs.getProperties(SCOPE)
            .filter(config -> !config.getBoolean("installed", false))
            .flatMap(ignored -> QueryParamEntity.newQuery()
                .where(MenuEntity::getOwner, OWNER).execute(menus::query).collectList())
            .filter(list -> list.stream().anyMatch(m -> "device".equals(m.getCode()) || ROOT.equals(m.getCode())))
            .flatMap(list -> menus.save(workspace(list))
                .then(Mono.defer(() -> configs.setProperties(SCOPE, Map.of("installed", true)))))
            .as(transactions::transactional);
    }

    private static MenuEntity menu(String code, String url, String name, String english, String icon, long sort) {
        var menu = new MenuEntity();
        menu.setId(code);
        menu.setCode(code);
        menu.setOwner(OWNER);
        menu.setName(name);
        menu.setI18nMessages(Map.of("name", Map.of("zh_CN", name, "en_US", english, "en", english)));
        menu.setStatus((byte) 1);
        menu.setUrl(url);
        menu.setIcon(icon);
        menu.setSortIndex(sort);
        menu.setOptions(Map.of("show", true));
        menu.setPermissions(List.of());
        menu.setButtons(List.of());
        return menu;
    }

    static MenuEntity workspace(List<MenuEntity> existing) {
        Map<String, MenuEntity> byCode = new HashMap<>();
        for (var item : existing) byCode.put(item.getCode(), item);
        var previous = byCode.get(ROOT);
        if (previous != null && (!URL.equals(previous.getUrl()) ||
            previous.getParentId() != null && !previous.getParentId().isBlank())) {
            throw new IllegalStateException("视频智能分析一级菜单编码冲突");
        }
        var root = previous == null ? menu(ROOT, URL, "视频智能分析", "Video analytics", "icon-shipinwangguan", 2) : previous;
        var children = new ArrayList<MenuEntity>();
        for (var page : PAGES) {
            var entry = menu(page.code(), URL + "/" + page.slug, page.title, page.english, page.icon, children.size()+1);
            var prior = byCode.get(page.code());
            if (prior != null) {
                boolean device = ENTRY.equals(page.code()) && "/iot/device/video-analysis".equals(prior.getUrl());
                if (!device && (!Objects.equals(root.getId(), prior.getParentId()) || !entry.getUrl().equals(prior.getUrl()))) {
                    throw new IllegalStateException("请核对视频智能分析菜单编码 " + page.code());
                }
                entry.setId(prior.getId());
                entry.setStatus(prior.getStatus());
                entry.setCreatorId(prior.getCreatorId());
                entry.setCreateTime(prior.getCreateTime());
            }
            entry.setParentId(root.getId());
            var options = new LinkedHashMap<String, Object>();
            if (prior != null && prior.getOptions() != null) options.putAll(prior.getOptions());
            options.putIfAbsent("show", true);
            options.put("meta", Map.of("componentCode", "video-analysis", "section",
                page.slug.equals("meters") ? "points" : page.slug));
            entry.setOptions(options);
            entry.setPermissions(List.of(PermissionInfo.of(ROOT, Set.of("query")),
                PermissionInfo.of("video-binding", Set.of("query"))));
            entry.setButtons(buttons(page.slug));
            children.add(entry);
        }
        root.setChildren(children);
        return root;
    }

    // Keep existing V4 button codes. A legacy gateway "save" grant must never become a production grant.
    private static List<MenuButtonInfo> buttons(String page) {
        var play = MenuButtonInfo.of("play", "实时视频", "video-binding", "play");
        var snapshot = MenuButtonInfo.of("snapshot", "抓图标定", "video-binding", "snapshot");
        var edit = MenuButtonInfo.of(page.equals("overview") ? "save" : "design", "设计与试运行", ROOT, "save");
        var publish = MenuButtonInfo.of("publish", "生产发布及灰度", ROOT, "publish");
        var manage = MenuButtonInfo.of("manage", "维护算法及模型", ROOT, "manage");
        var review = MenuButtonInfo.of("review", "复核分析事件", ROOT, "review");
        var evidence = MenuButtonInfo.of("evidence", "查看分析证据", ROOT, "evidence");
        return switch (page) {
            case "overview" -> List.of(edit, publish, manage, review, evidence, play, snapshot);
            case "resources", "live" -> List.of(play, snapshot);
            case "tasks" -> List.of(edit, publish, play, snapshot);
            case "meters" -> List.of(edit, snapshot);
            case "algorithms", "models" -> List.of(manage, publish);
            case "events" -> List.of(review, evidence);
            case "lab" -> List.of(edit, play, evidence);
            case "monitor" -> List.of(MenuButtonInfo.of("configure", "服务接入配置", ROOT, "configure"),
                MenuButtonInfo.of("operate", "分析服务运维", ROOT, "operate"));
            default -> List.of();
        };
    }
}
