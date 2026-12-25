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
        var parent = new MenuEntity();
        parent.setId("platform-devices");
        var entry = AnalyticsMenuInitializer.createMenu(parent);
        assertThat(entry.getParentId()).isEqualTo("platform-devices");
        assertThat(entry.getCode()).isEqualTo("video-analysis");
        assertThat(entry.getUrl()).isEqualTo("/iot/device/video-analysis");
        assertThat(entry.getOptions()).containsEntry("meta", Map.of("componentCode", "video-analysis"));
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
    void keepsExistingMenuAndIndependentMarker() {
        var menus = mock(DefaultMenuService.class);
        var config = mock(ConfigManager.class);
        var transactions = mock(ReactiveTransactionManager.class);
        var tx = mock(ReactiveTransaction.class);
        when(transactions.getReactiveTransaction(any())).thenReturn(Mono.just(tx));
        when(transactions.commit(tx)).thenReturn(Mono.empty());
        when(transactions.rollback(tx)).thenReturn(Mono.empty());
        var init = new AnalyticsMenuInitializer(menus, config, TransactionalOperator.create(transactions));
        when(config.getProperties("video-analysis-menu-init")).thenReturn(Mono.just(ValueObject.of(Map.of())));
        when(config.setProperties("video-analysis-menu-init", Map.of("installed", true))).thenReturn(Mono.empty());
        when(menus.query(any(QueryParamEntity.class))).thenReturn(Flux.empty())
            .thenReturn(Flux.just(new MenuEntity())).thenReturn(Flux.just(new MenuEntity()));
        StepVerifier.create(init.install()).verifyComplete();
        verify(config, never()).setProperties(any(), any());
        StepVerifier.create(init.install()).verifyComplete();
        verify(menus, never()).save(any(MenuEntity.class));
        verify(config).setProperties("video-analysis-menu-init", Map.of("installed", true));
    }
}
