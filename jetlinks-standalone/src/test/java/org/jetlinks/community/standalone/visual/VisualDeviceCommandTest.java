package org.jetlinks.community.standalone.visual;

import org.jetlinks.community.device.service.LocalDeviceInstanceService;
import org.jetlinks.core.device.DeviceMessageSender;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.message.ReadPropertyMessageSender;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.jetlinks.community.rule.engine.visual.VisualNode.SEND;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@SuppressWarnings("unchecked")
class VisualDeviceCommandTest {
    private final DeviceRegistry registry = mock(DeviceRegistry.class);
    private final LocalDeviceInstanceService devices = mock(LocalDeviceInstanceService.class);
    private final VisualDeviceResources commands = new VisualDeviceResources(null, provider(devices), provider(registry));

    private static <T> ObjectProvider<T> provider(T service) {
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getObject()).thenReturn(service);
        return provider;
    }

    @Test
    void offlineDeviceIsSkippedOnlyWhenRequestedAndArgumentsKeepNumericTypes() {
        var online = mock(DeviceOperator.class);
        var offline = mock(DeviceOperator.class);
        when(registry.getDevice("loop")).thenReturn(Mono.just(online));
        when(registry.getDevice("other")).thenReturn(Mono.just(offline));
        when(online.isOnline()).thenReturn(Mono.just(true));
        when(offline.isOnline()).thenReturn(Mono.just(false));
        var job = VisualTransportTest.job("m:p", Map.of("operation", "invoke", "payload", "{\"speed\":\"{{payload.v}}\"}",
            "deviceIds", List.of("loop", "other"), "stateOperator", "ignoreOffline", "concurrency", 2));
        job.getConfiguration().put("resource", "@m:p:loop:invoke:start");
        doReturn(Flux.just(Map.of("accepted", true))).when(devices).invokeFunction("loop", "start", Map.of("speed", 8));
        var result = commands.applyMany(SEND, job, Map.of("payload", Map.of("v", 8))).single().block(Duration.ofSeconds(3));
        assertEquals(Map.of("accepted", true), result.get("payload"));
        assertEquals("loop", result.get("deviceId"));
        verify(devices, never()).invokeFunction(eq("other"), anyString(), anyMap());
    }

    @Test
    void forgetUsesNativeNoReplyTransportAndDoesNotInventDownstreamResults() {
        var device = mock(DeviceOperator.class);
        var sender = mock(DeviceMessageSender.class);
        var read = mock(ReadPropertyMessageSender.class, RETURNS_SELF);
        when(registry.getDevice("loop")).thenReturn(Mono.just(device));
        when(device.messageSender()).thenReturn(sender);
        when(sender.readProperty("speed")).thenReturn(read);
        when(read.sendAndForget()).thenReturn(Mono.empty());
        var job = VisualTransportTest.job("m", Map.of("operation", "read", "waitType", "forget", "timeoutMs", 3000));
        job.getConfiguration().put("resource", "@m:prod:loop:read:speed");
        assertTrue(commands.applyMany(SEND, job, Map.of()).collectList().block(Duration.ofSeconds(3)).isEmpty());
        verify(read).timeout(Duration.ofSeconds(3));
        verify(read).sendAndForget();
        verifyNoInteractions(devices);
    }

    @Test
    void oldSingleDeviceWriteStillUsesTheDeviceService() {
        when(devices.writeProperties("loop", Map.of("speed", 5))).thenReturn(Mono.just(Map.of("speed", 5)));
        var job = VisualTransportTest.job("m", Map.of("operation", "write", "payload", "{{value}}"));
        job.getConfiguration().put("resource", "@m:prod:loop:write:speed");
        var reply = commands.apply(SEND, job, Map.of("value", 5)).block(Duration.ofSeconds(3));
        assertEquals(5, reply.get("value"));
        verifyNoInteractions(registry);
    }
}
