package org.jetlinks.community.standalone.media;

import org.hswebframework.ezorm.rdb.mapping.defaults.SaveResult;
import org.hswebframework.web.api.crud.entity.QueryParamEntity;
import org.hswebframework.web.crud.events.EntitySavedEvent;
import org.jetlinks.community.ValueObject;
import org.jetlinks.community.auth.entity.MenuEntity;
import org.jetlinks.community.auth.entity.MenuView;
import org.jetlinks.community.auth.service.DefaultMenuService;
import org.jetlinks.community.auth.service.request.MenuGrantRequest;
import org.jetlinks.community.config.ConfigManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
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

class VideoMenuInitializerTest {
    private final DefaultMenuService menus = mock(DefaultMenuService.class);
    private final ConfigManager config = mock(ConfigManager.class);
    private final ReactiveTransactionManager transactions = mock(ReactiveTransactionManager.class);
    private final ReactiveTransaction tx = mock(ReactiveTransaction.class);
    private final VideoMenuInitializer initializer =
        new VideoMenuInitializer(menus, config, TransactionalOperator.create(transactions));
    private final MenuEntity parent = new MenuEntity();

    @BeforeEach
    void setup() {
        parent.setOwner("iot");
        parent.setCode("device");
        parent.setId("custom-device-id");
        when(transactions.getReactiveTransaction(any())).thenReturn(Mono.just(tx));
        when(transactions.commit(tx)).thenReturn(Mono.empty());
        when(transactions.rollback(tx)).thenReturn(Mono.empty());
        when(config.getProperties("video-menu-init")).thenReturn(Mono.just(ValueObject.of(Map.of())));
        when(config.setProperties("video-menu-init", Map.of("installed", true))).thenReturn(Mono.empty());
    }

    @Test
    void waitsForInitialMenuTreeAndKeepsButtonGrantsSeparate() {
        when(menus.query(any(QueryParamEntity.class)))
            .thenReturn(Flux.empty()).thenReturn(Flux.just(parent)).thenReturn(Flux.empty());
        when(menus.save(any(MenuEntity.class))).thenReturn(Mono.just(SaveResult.of(1, 0)));
        StepVerifier.create(initializer.install()).verifyComplete();
        verify(config, never()).setProperties(any(), any());

        EntitySavedEvent<MenuEntity> event = new EntitySavedEvent<>(List.of(parent), MenuEntity.class);
        initializer.onMenuSaved(event);
        StepVerifier.create(event.getAsync()).verifyComplete();
        ArgumentCaptor<MenuEntity> saved = ArgumentCaptor.forClass(MenuEntity.class);
        verify(menus).save(saved.capture());
        verify(config).setProperties("video-menu-init", Map.of("installed", true));

        MenuEntity menu = saved.getValue();
        assertThat(menu.getParentId()).isEqualTo(parent.getId());
        assertThat(menu.getOwner()).isEqualTo("iot");
        assertThat(menu.getOptions()).containsEntry("meta", Map.of("appName", "station-video", "appUrl", "/media-ui"));
        MenuView granted = MenuView.of(menu);
        granted.setGranted(true);
        MenuGrantRequest grant = new MenuGrantRequest();
        grant.setMenus(List.of(granted));
        var permissions = grant.toAuthorizationSettingDetail(List.of(menu)).getPermissionList();
        assertThat(permissions).hasSize(1);
        assertThat(permissions.get(0).getId()).isEqualTo("video-binding");
        assertThat(permissions.get(0).getActions()).containsExactly("query");
        granted.getButton("play").orElseThrow().setGranted(true);
        assertThat(grant.toAuthorizationSettingDetail(List.of(menu)).getPermissionList().get(0).getActions())
            .containsExactlyInAnyOrder("query", "play");
        granted.grantAll();
        assertThat(grant.toAuthorizationSettingDetail(List.of(menu)).getPermissionList().get(0).getActions())
            .containsExactlyInAnyOrder("query", "play", "snapshot", "save", "delete");
    }

    @Test
    void preservesExistingAndDeletedMenus() {
        when(menus.query(any(QueryParamEntity.class))).thenReturn(Flux.just(parent)).thenReturn(Flux.just(new MenuEntity()));
        StepVerifier.create(initializer.install()).verifyComplete();
        verify(menus, never()).save(any(MenuEntity.class));
        verify(config).setProperties("video-menu-init", Map.of("installed", true));
        when(config.getProperties("video-menu-init"))
            .thenReturn(Mono.just(ValueObject.of(Map.of("installed", true))));
        clearInvocations(menus);
        StepVerifier.create(initializer.install()).verifyComplete();
        verifyNoInteractions(menus);
    }

    @Test
    void failedInstallCanBeRetried() {
        when(menus.query(any(QueryParamEntity.class))).thenReturn(Flux.just(parent)).thenReturn(Flux.empty());
        when(menus.save(any(MenuEntity.class))).thenReturn(Mono.error(new IllegalStateException("save failed")));
        StepVerifier.create(initializer.install()).expectErrorMessage("save failed").verify();
        verify(transactions).rollback(tx);
        verify(config, never()).setProperties(any(), any());
    }

    @Test
    void analyticsHasIndependentTopLevelMenuAndGranularActions() {
        var tree = AnalyticsMenuInitializer.definitions();
        assertThat(tree).hasSize(9);
        assertThat(tree.get(0).getParentId()).isNull();
        assertThat(tree.get(0).getName()).isEqualTo("视频智能分析");
        assertThat(tree).extracting(MenuEntity::getCode).doesNotHaveDuplicates();
        assertThat(tree).extracting(MenuEntity::getUrl).doesNotHaveDuplicates();
        for (MenuEntity menu : tree.subList(1, tree.size())) {
            assertThat(menu.getParentId()).isEqualTo("video-analytics");
            assertThat(menu.getOwner()).isEqualTo("iot");
            assertThat(menu.getPermissions().get(0).getPermission()).isEqualTo("video-binding");
            assertThat(menu.getPermissions().get(0).getActions()).doesNotContain("save", "delete");
            assertThat(menu.getUrl()).startsWith("/video-analytics/");
        }
        assertThat(tree.get(2).getPermissions().get(0).getActions()).containsExactlyInAnyOrder("play", "query");
        assertThat(tree.get(2).getButtons()).extracting("id").containsExactly("save");
        assertThat(tree.get(7).getButtons()).isEmpty();
    }

    @Test
    void analyticsInstallDoesNotOverwriteExistingTree() {
        var analytics = new AnalyticsMenuInitializer(menus, config, TransactionalOperator.create(transactions));
        when(config.getProperties("video-analytics-menu-v1")).thenReturn(Mono.just(ValueObject.of(Map.of())));
        when(config.setProperties("video-analytics-menu-v1", Map.of("installed", true))).thenReturn(Mono.empty());
        when(menus.query(any(QueryParamEntity.class))).thenReturn(Flux.just(parent), Flux.just(new MenuEntity()));
        StepVerifier.create(analytics.install()).verifyComplete();
        verify(menus, never()).save(any(MenuEntity.class));
    }
}
