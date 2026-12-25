package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.ReactiveAuthenticationManager;
import org.hswebframework.web.authorization.simple.SimpleAuthentication;
import org.hswebframework.web.authorization.simple.SimplePermission;
import org.hswebframework.web.authorization.simple.SimpleUser;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.visual.VisualResourceProvider.Lookup;
import org.jetlinks.community.rule.engine.visual.VisualResourceProvider.Option;
import org.jetlinks.rule.engine.api.model.RuleNodeModel;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VisualCatalogTest {
    @Test
    void onlyEventLookupsAllowTwoFullLengthMetadataIdentifiers() {
        String event = "e".repeat(64);
        String field = "f".repeat(64);
        String compound = event + "." + field;
        var query = new Lookup("events", "product:device", compound, "", 0);
        var option = new Option(compound, "告警 / 温度", "@e:product:device:" + event + ":" + field);
        assertEquals(option, query.page(Flux.just(option)).single().block());
        assertThrows(BusinessException.class, () -> new Lookup("properties", "product:device", compound, "", 0));
        assertThrows(BusinessException.class, () -> new Lookup("events", "product:device", compound + "x", "", 0));
        assertThrows(BusinessException.class, () -> new Lookup("events", "product:device", event + ".a/b", "", 0));
    }

    @Test
    @SuppressWarnings("unchecked")
    void oneUnavailableDeviceBlocksTheWholeActionBeforeValidationOrDispatch() {
        var manager = mock(ReactiveAuthenticationManager.class);
        ObjectProvider<ReactiveAuthenticationManager> accounts = mock(ObjectProvider.class);
        when(accounts.getIfUnique()).thenReturn(manager);
        var actor = new SimpleAuthentication();
        actor.setUser(SimpleUser.builder().id("author").username("author").name("编排员").build());
        actor.setPermissions(List.of(SimplePermission.builder().id("rule-instance").actions(Set.of("submit")).build()));
        when(manager.getByUserId("author")).thenReturn(Mono.just(actor));
        var provider = new VisualResourceProvider() {
            public Set<String> kinds() { return Set.of("commands"); }
            public Flux<Option> list(Authentication auth, Lookup lookup) {
                return "p:a:write".equals(lookup.parent())
                    ? Flux.just(new Option("speed", "转速", "@m:p:a:write:speed")) : Flux.empty();
            }
        };
        var adapter = mock(VisualConnector.class);
        when(adapter.nodes()).thenReturn(Set.of(VisualNode.SEND));
        var catalog = new VisualCatalog(accounts, List.of(provider), List.of(adapter));
        var node = new RuleNodeModel();
        node.setId("cmd");
        node.setExecutor(VisualNode.SEND.executor());
        node.setConfiguration(Map.of("resource", "@m:p:a:write:speed", "deviceIds", List.of("a", "b")));
        var error = assertThrows(VisualFlowException.class, () -> catalog.verify(node, "author").block());
        assertEquals("deviceIds", error.getField());
        verify(adapter, never()).validate(any(), anyString(), anyMap());
    }

    @Test
    @SuppressWarnings("unchecked")
    void dispatchRechecksResourcePermissionSubmitterAndCurrentMetadata() {
        var manager = mock(ReactiveAuthenticationManager.class);
        ObjectProvider<ReactiveAuthenticationManager> accounts = mock(ObjectProvider.class);
        when(accounts.getIfUnique()).thenReturn(manager);
        var actor = new SimpleAuthentication();
        actor.setUser(SimpleUser.builder().id("author").username("author").name("编排员").build());
        var submit = SimplePermission.builder().id("rule-instance").actions(Set.of("submit")).build();
        var read = SimplePermission.builder().id("device-instance").actions(Set.of("query")).build();
        actor.setPermissions(List.of(submit, read));
        when(manager.getByUserId("author")).thenReturn(Mono.just(actor));
        var provider = new VisualResourceProvider() {
            public Set<String> kinds() { return Set.of("properties"); }
            public Flux<Option> list(Authentication auth, Lookup lookup) {
                VisualResourceProvider.allow(auth, "device-instance", "query");
                if (!lookup.parent().equals("product:motor")) return Flux.empty();
                return lookup.page(Flux.just(new Option("speed", "转速", "@p:product:motor:speed:-")));
            }

        };
        var catalog = new VisualCatalog(accounts, List.of(provider), List.of());
        var node = new RuleNodeModel();
        node.setId("sensor");
        node.setExecutor(VisualNode.PROPERTY.executor());
        node.setConfiguration(Map.of("source", "@p:product:motor:speed:-"));
        assertDoesNotThrow(() -> { catalog.verify(node, "author").block(); });
        node.setConfiguration(Map.of("source", "@p:product:motor:speed:" + VisualRef.unit("rpm")));
        assertThrows(VisualFlowException.class, () -> catalog.verify(node, "author").block());
        node.setConfiguration(Map.of("source", "@p:product:motor:speed:-"));
        actor.setPermissions(List.of(submit));
        assertThrows(VisualFlowException.class, () -> catalog.verify(node, "author").block());
        actor.setPermissions(List.of(read));
        assertThrows(BusinessException.class, () -> catalog.verify(node, "author").block());
        when(manager.getByUserId("author")).thenReturn(Mono.empty());
        assertThrows(BusinessException.class, () -> catalog.verify(node, "author").block());
    }
}
