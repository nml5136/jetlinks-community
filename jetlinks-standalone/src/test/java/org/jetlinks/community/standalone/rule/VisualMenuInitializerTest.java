package org.jetlinks.community.standalone.rule;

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
import org.springframework.core.io.Resource;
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

class VisualMenuInitializerTest {
    private final DefaultMenuService menus = mock(DefaultMenuService.class);
    private final ConfigManager config = mock(ConfigManager.class);
    private final ReactiveTransactionManager transactions = mock(ReactiveTransactionManager.class);
    private final ReactiveTransaction tx = mock(ReactiveTransaction.class);
    private final VisualMenuInitializer initializer =
        new VisualMenuInitializer(menus, config, TransactionalOperator.create(transactions));
    private final MenuEntity parent = new MenuEntity();

    @BeforeEach
    void setup() {
        parent.setOwner("iot");
        parent.setCode("rule-engine");
        parent.setId("custom-device-id");
        when(transactions.getReactiveTransaction(any())).thenReturn(Mono.just(tx));
        when(transactions.commit(tx)).thenReturn(Mono.empty());
        when(transactions.rollback(tx)).thenReturn(Mono.empty());
        when(config.getProperties("visual-rule-menu-init")).thenReturn(Mono.just(ValueObject.of(Map.of())));
        when(config.setProperties("visual-rule-menu-init", Map.of("installed", true))).thenReturn(Mono.empty());
    }

    @Test
    void navigationHidesOnlyOurOwnEntryWhenTheSwitchOrEditorIsMissing() {
        Resource editor = mock(Resource.class);
        var menu = new MenuView();
        menu.setOwner("iot");
        menu.setCode("rule-engine/Instance");
        var disabled = new VisualMenuVisibility(false, editor);
        assertThat(disabled.isVisible(menu)).isTrue();
        menu.setOptions(Map.of("visualRuleEditor", true, "show", true));
        assertThat(disabled.isVisible(menu)).isFalse();
        assertThat(new VisualMenuVisibility(true, editor).isVisible(menu)).isFalse();
        when(editor.exists()).thenReturn(true);
        assertThat(new VisualMenuVisibility(true, editor).isVisible(menu)).isTrue();
        assertThat(menu.getOptions()).containsEntry("show", true);
        menu.setOwner("custom");
        assertThat(disabled.isVisible(menu)).isTrue();
        menu.setOwner("iot");
        menu.setCode("rule-engine/Scene");
        assertThat(disabled.isVisible(menu)).isTrue();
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
        verify(config).setProperties("visual-rule-menu-init", Map.of("installed", true));

        MenuEntity menu = saved.getValue();
        assertThat(menu.getParentId()).isEqualTo(parent.getId());
        assertThat(menu.getOwner()).isEqualTo("iot");
        assertThat(menu.getCode()).isEqualTo("rule-engine/Instance");
        assertThat(menu.getUrl()).isEqualTo("/iot/rule-engine/Instance");
        assertThat(menu.getOptions()).containsEntry("visualRuleEditor", true).doesNotContainKey("meta");
        MenuView granted = MenuView.of(menu);
        granted.setGranted(true);
        MenuGrantRequest grant = new MenuGrantRequest();
        grant.setMenus(List.of(granted));
        var permissions = grant.toAuthorizationSettingDetail(List.of(menu)).getPermissionList();
        assertThat(permissions).hasSize(1);
        assertThat(permissions.get(0).getId()).isEqualTo("rule-instance");
        assertThat(permissions.get(0).getActions()).containsExactly("query");
        granted.getButton("start").orElseThrow().setGranted(true);
        assertThat(grant.toAuthorizationSettingDetail(List.of(menu)).getPermissionList().get(0).getActions())
            .containsExactlyInAnyOrder("query", "start");
        granted.grantAll();
        assertThat(grant.toAuthorizationSettingDetail(List.of(menu)).getPermissionList().get(0).getActions())
            .containsExactlyInAnyOrder("query", "start", "stop", "save", "delete", "submit", "review",
                                       "publish", "rollback", "debug", "import", "export", "validate", "simulate");
    }

    @Test
    void preservesExistingAndDeletedMenus() {
        when(menus.query(any(QueryParamEntity.class))).thenReturn(Flux.just(parent)).thenReturn(Flux.just(new MenuEntity()));
        StepVerifier.create(initializer.install()).verifyComplete();
        verify(menus, never()).save(any(MenuEntity.class));
        verify(config).setProperties("visual-rule-menu-init", Map.of("installed", true));
        when(config.getProperties("visual-rule-menu-init"))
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
}
