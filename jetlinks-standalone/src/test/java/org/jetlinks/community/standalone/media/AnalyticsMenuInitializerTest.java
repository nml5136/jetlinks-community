package org.jetlinks.community.standalone.media;

import org.hswebframework.web.api.crud.entity.QueryParamEntity;
import org.jetlinks.community.ValueObject;
import org.jetlinks.community.auth.entity.MenuEntity;
import org.jetlinks.community.auth.entity.MenuView;
import org.jetlinks.community.auth.service.DefaultMenuService;
import org.jetlinks.community.auth.service.request.MenuGrantRequest;
import org.jetlinks.community.config.ConfigManager;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.ReactiveTransaction;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class AnalyticsMenuInitializerTest {
    @Test
    void nativeRouteAndLeastQueryGrant() {
        var parent = AnalyticsMenuInitializer.workspace(List.of());
        assertThat(parent.getCode()).isEqualTo("video-analytics");
        assertThat(parent.getParentId()).isNull();
        assertThat(parent.getChildren()).hasSize(10);
        var entry = parent.getChildren().get(0);
        assertThat(entry.getParentId()).isEqualTo("video-analytics");
        assertThat(entry.getCode()).isEqualTo("video-analysis");
        assertThat(entry.getUrl()).isEqualTo("/video-analytics/overview");
        assertThat(entry.getOptions()).containsEntry("meta", Map.of("componentCode", "video-analysis", "section", "overview"));
        var view = MenuView.of(entry);
        view.setGranted(true);
        var grant = new MenuGrantRequest();
        grant.setMenus(List.of(view));
        var read = grant.toAuthorizationSettingDetail(List.of(entry)).getPermissionList();
        assertThat(read).hasSize(2);
        read.forEach(item -> assertThat(item.getActions()).containsExactly("query"));
        view.getButton("save").orElseThrow().setGranted(true);
        view.getButton("snapshot").orElseThrow().setGranted(true);
        var permissions = grant.toAuthorizationSettingDetail(List.of(entry)).getPermissionList();
        assertThat(permissions.stream().filter(v -> "video-binding".equals(v.getId())).findFirst().orElseThrow()
            .getActions()).containsExactlyInAnyOrder("query", "snapshot");
        assertThat(permissions.stream().filter(v -> "video-analytics".equals(v.getId())).findFirst().orElseThrow()
            .getActions()).containsExactlyInAnyOrder("query", "save");
    }

    @Test
    void retainsIdsAndDisablesPrivilegeInheritanceWhenUpgradingV3() {
        var old = new MenuEntity();
        old.setId("assignment");
        old.setCode("video-analysis");
        old.setUrl("/iot/device/video-analysis");
        old.setParentId("device");
        old.setStatus((byte) 1);
        var root = new MenuEntity();
        root.setCode("video-analytics");
        root.setId("old-root");
        root.setUrl("/video-analytics");
        var tasks = new MenuEntity();
        tasks.setId("bound-id");
        tasks.setParentId(root.getId());
        tasks.setCode("video-analytics-tasks");
        tasks.setUrl("/video-analytics/tasks");
        tasks.setOptions(Map.of("meta",Map.of("componentCode","VideoWorkbench")));
        var result = AnalyticsMenuInitializer.workspace(List.of(old, root, tasks));
        assertThat(result.getChildren().get(0).getId()).isEqualTo("assignment");
        var task = result.getChildren().get(3);
        assertThat(task.getId()).isEqualTo("bound-id");
        assertThat(task.getParentId()).isEqualTo("old-root");
        assertThat(task.getButton("save")).isEmpty();
        assertThat(task.getButton("design")).isPresent();
        assertThat(task.getOptions().toString()).doesNotContain("VideoWorkbench");
        var monitor = result.getChildren().get(9);
        assertThat(monitor.getButton("operate")).isPresent();
        assertThat(monitor.getButton("configure")).isPresent();
    }

    @Test
    void keepsExistingMenuAndIndependentMarker() {
        var menus = mock(DefaultMenuService.class);
        var config = mock(ConfigManager.class);
        var transactions = mock(ReactiveTransactionManager.class);
        var tx = mock(ReactiveTransaction.class);
        when(transactions.getReactiveTransaction(any())).thenReturn(Mono.just(tx));
        when(transactions.commit(tx)).thenReturn(Mono.empty());
        when(transactions.rollback(tx)).thenReturn(Mono.empty());
        var init = new AnalyticsMenuInitializer(menus, config, TransactionalOperator.create(transactions));
        when(config.getProperties("video-analysis-workspace-2")).thenReturn(Mono.just(ValueObject.of(Map.of())));
        when(config.setProperties("video-analysis-workspace-2", Map.of("installed", true))).thenReturn(Mono.empty());
        var device = new MenuEntity();
        device.setCode("device");
        when(menus.query(any(QueryParamEntity.class))).thenReturn(Flux.empty())
            .thenReturn(Flux.just(device));
        when(menus.save(any(MenuEntity.class))).thenReturn(Mono.empty());
        StepVerifier.create(init.install()).verifyComplete();
        verify(config, never()).setProperties(any(), any());
        StepVerifier.create(init.install()).verifyComplete();
        verify(menus).save(any(MenuEntity.class));
        verify(config).setProperties("video-analysis-workspace-2", Map.of("installed", true));
    }
}
