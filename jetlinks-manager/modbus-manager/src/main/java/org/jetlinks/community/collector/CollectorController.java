package org.jetlinks.community.collector;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.DeleteAction;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.ResourceAction;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.collector.device.CollectorDeviceAdapter;
import org.jetlinks.community.collector.spi.DriverDescriptor;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

@RestController
@RequestMapping("/{scope:data-collect|modbus}")
@Resource(id = "modbus-channel", name = "数据采集")
@Authorize
@Tag(name = "数据采集")
@RequiredArgsConstructor
public class CollectorController {
    private final CollectorChannelService service;
    private final CollectorRuntime runtime;
    private final CollectorDeviceAdapter devices;
    private final CollectorRegistry drivers;

    private static String restriction(String scope) {
        return "modbus".equals(scope) ? CollectorChannelService.LEGACY_PROVIDER : null;
    }

    private static ObjectNode view(String scope, ObjectNode channel) {
        if (restriction(scope) != null) {
            channel.remove("provider");
        }
        return channel;
    }

    @GetMapping("/providers")
    @QueryAction
    public Flux<DriverDescriptor> providers(@PathVariable String scope) {
        String only = restriction(scope);
        return Flux.fromIterable(drivers.descriptors()).filter(driver -> only == null || only.equals(driver.id()));
    }

    @GetMapping("/channels")
    @QueryAction
    public Flux<ObjectNode> channels(@PathVariable String scope) {
        String only = restriction(scope);
        return service.list()
                      .filter(channel -> only == null || only.equals(channel.path("provider").asText()))
                      .map(channel -> view(scope, channel));
    }

    @PostMapping("/channels")
    @SaveAction
    public Mono<ObjectNode> create(@PathVariable String scope, @RequestBody Mono<JsonNode> body) {
        return save(scope, null, body);
    }

    @PutMapping("/channels/{id}")
    @SaveAction
    public Mono<ObjectNode> update(@PathVariable String scope, @PathVariable String id,
                                   @RequestBody Mono<JsonNode> body) {
        return save(scope, id, body);
    }

    private Mono<ObjectNode> save(String scope, String id, Mono<JsonNode> body) {
        return body.map(json -> drivers.parse(json, restriction(scope)))
                   .flatMap(channel -> service.save(id, channel))
                   .map(channel -> view(scope, drivers.view(channel)));
    }

    @DeleteMapping("/channels/{id}")
    @DeleteAction
    public Mono<Void> delete(@PathVariable String scope, @PathVariable String id, @RequestParam long version) {
        return service.delete(id, version, restriction(scope));
    }

    @GetMapping("/channels/{id}/diagnostics")
    @QueryAction
    public Flux<CollectorDiagnostic> diagnostics(@PathVariable String scope, @PathVariable String id) {
        return runtime.diagnostics(id, restriction(scope));
    }

    @PostMapping("/device-health/_query")
    @QueryAction
    public Flux<CollectorRuntime.DeviceHealth> deviceHealth(@RequestBody Mono<List<String>> ids) {
        return ids.flatMapMany(values -> {
            if (values.size() > 200) return Flux.error(new BusinessException("一次最多查询 200 个设备", 400));
            return Flux.fromIterable(values).filter(id -> id != null && !id.isBlank()).distinct()
                .mapNotNull(id -> runtime.health(id).orElse(null));
        });
    }

    @PostMapping("/channels/{id}/collectors/{collectorId}/_read")
    @ResourceAction(id = "read", name = "试读点位")
    public Flux<CollectorDiagnostic> read(@PathVariable String scope, @PathVariable String id,
                                         @PathVariable String collectorId, @RequestBody Mono<List<String>> ids) {
        return ids.flatMapMany(points -> service.trial(id, collectorId, points, restriction(scope)));
    }

    @GetMapping("/devices/{deviceId}/properties")
    @SaveAction
    public Flux<CollectorDeviceAdapter.Property> properties(@PathVariable String deviceId) {
        return devices.properties(deviceId);
    }
}
