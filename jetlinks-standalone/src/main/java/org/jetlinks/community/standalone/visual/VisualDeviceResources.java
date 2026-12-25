package org.jetlinks.community.standalone.visual;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.Authentication;
import org.jetlinks.community.device.entity.DeviceInstanceEntity;
import org.jetlinks.community.device.entity.DeviceProductEntity;
import org.jetlinks.community.device.enums.DeviceProductState;
import org.jetlinks.community.device.enums.DeviceState;
import org.jetlinks.community.device.service.LocalDeviceInstanceService;
import org.jetlinks.community.device.service.LocalDeviceProductService;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.message.FunctionInvokeMessageSender;
import org.jetlinks.core.message.WritePropertyMessageSender;
import org.jetlinks.core.metadata.DeviceMetadata;
import org.jetlinks.core.metadata.PropertyMetadata;
import org.jetlinks.core.metadata.types.NumberType;
import org.jetlinks.core.metadata.types.ObjectType;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualResourceProvider.allow;

@RequiredArgsConstructor
final class VisualDeviceResources implements VisualResourceProvider, VisualConnector {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ObjectProvider<LocalDeviceProductService> products;
    private final ObjectProvider<LocalDeviceInstanceService> devices;
    private final ObjectProvider<DeviceRegistry> registry;

    public Set<String> kinds() {
        return Set.of("products", "devices", "properties", "events", "commands");
    }

    public Set<VisualNode> nodes() {
        return Set.of(VisualNode.SEND);
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        allow(auth, "device-product", "query");
        allow(auth, "device-instance", "query");
        if ("products".equals(query.kind())) {
            return query.fetch(products.getObject().createQuery()
                .where(DeviceProductEntity::getState, DeviceProductState.registered.getValue()))
                .map(row -> new Option(row.getId(), row.getName()));
        }
        boolean command = query.kind().equals("commands");
        boolean selectingDevice = query.kind().equals("devices");
        String[] parent = query.parents(selectingDevice ? 1 : command ? 3 : 2);
        String product = parent[0];
        if (command && !"read".equals(parent[2])) {
            allow(auth, "device-instance", "save");
        }
        return products.getObject().findById(product)
            .filter(row -> DeviceProductState.registered.getValue().equals(row.getState()))
            .flatMapMany(ignored -> {
                var instances = devices.getObject().createQuery()
                    .where(DeviceInstanceEntity::getProductId, product)
                    .and().in(DeviceInstanceEntity::getState, List.of(DeviceState.online, DeviceState.offline));
                if (selectingDevice) {
                    return query.fetch(instances).map(row -> new Option(row.getId(), row.getName(),
                        "@d:" + product + ":" + row.getId()));
                }
                String device = parent[1];
                var ref = new VisualRuleProperties.Source(product, device, "_", device, null);
                return instances.and(DeviceInstanceEntity::getId, device).fetch().next()
                    .flatMap(row -> VisualDevice.resolve(registry.getObject(), ref, null))
                    .flatMap(d -> d.operator().getMetadata())
                    .flatMapMany(metadata -> query.page(metadata(query, metadata, product + ":" + device,
                        command ? parent[2] : "")));
            });
    }

    private Flux<Option> metadata(Lookup query, DeviceMetadata metadata, String device, String operation) {
        if ("events".equals(query.kind())) {
            return Flux.fromIterable(metadata.getEvents()).concatMap(event -> {
                String prefix = "@e:" + device + ":" + event.getId() + ":";
                if (event.getType() instanceof ObjectType object) {
                    return Flux.fromIterable(object.getProperties())
                        .filter(field -> scalar(field.getValueType().getId()))
                        .map(field -> new Option(event.getId() + "." + field.getId(),
                            event.getName() + " / " + field.getName(), prefix + field.getId()));
                }
                return scalar(event.getType().getId())
                    ? Flux.just(new Option(event.getId(), event.getName(), prefix + "-")) : Flux.empty();
            });
        }
        if ("invoke".equals(operation)) {
            return Flux.fromIterable(metadata.getFunctions()).map(function -> new Option(function.getId(),
                function.getName(), "@m:" + device + ":invoke:" + function.getId()));
        }
        return Flux.fromIterable(metadata.getProperties())
            .filter(property -> scalar(property.getValueType().getId()))
            .filter(property -> permitted(property, operation))
            .map(property -> {
                String unit = property.getValueType() instanceof NumberType<?> number && number.getUnit() != null
                    ? number.getUnit().getSymbol() : null;
                String label = Objects.toString(property.getName(), property.getId())
                    + (unit == null || unit.isBlank() ? "" : " (" + unit + ")");
                String value = operation.isEmpty() ? "@p:" + device + ":" + property.getId() + ":" + VisualRef.unit(unit)
                    : "@m:" + device + ":" + operation + ":" + property.getId();
                return new Option(property.getId(), label, value);
            });
    }

    private static boolean scalar(String type) {
        return !Set.of("object", "array", "file", "geoPoint", "password").contains(type);
    }

    private static boolean permitted(PropertyMetadata property, String operation) {
        if (operation.isEmpty()) {
            return true;
        }
        var expands = property.getExpands();
        var mode = expands == null ? null : expands.get("accessMode");
        return mode == null || mode instanceof Collection<?> collection && collection.contains(operation)
            || mode instanceof String value && Arrays.asList(value.split(",")).contains(operation);
    }

    @Override
    public Mono<Void> validate(VisualNode type, String id, Map<String, Object> config) {
        if ("invoke".equals(config.get("operation"))) {
            arguments((String) config.get("payload"), Map.of(), id);
        }
        return Mono.empty();
    }

    private static Map<String, Object> arguments(String json, Map<String, Object> data, String node) {
        try {
            // Parse before substituting to prevent a message value from adding another parameter.
            var object = JSON.readTree(json);
            if (!object.isObject() || object.size() > 32) {
                throw new IllegalArgumentException();
            }
            Map<String, Object> args = new LinkedHashMap<>();
            object.fields().forEachRemaining(field -> {
                var value = field.getValue();
                if (!VisualRuleProperties.segment(field.getKey()) || value.isContainerNode() || value.isNull()) {
                    throw new IllegalArgumentException();
                }
                Object parsed = value.isTextual() ? VisualTransforms.variable(value.textValue(), data)
                    : value.isBoolean() ? value.booleanValue() : value.numberValue();
                if (parsed == null && data.isEmpty()) return; // Template preflight has no message.
                if (!(parsed instanceof String || parsed instanceof Number || parsed instanceof Boolean)) {
                    throw new IllegalArgumentException();
                }
                args.put(field.getKey(), parsed);
            });
            return args;
        } catch (Exception error) {
            throw new VisualFlowException(node, "payload", "请填写功能入参 JSON 对象，仅允许标量值");
        }
    }

    @Override
    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        return applyMany(type, job, data).singleOrEmpty();
    }

    @Override
    public Flux<Map<String, Object>> applyMany(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var config = job.getConfiguration();
        int parallel = ((Number) config.getOrDefault("concurrency", 1)).intValue();
        return Flux.fromIterable(VisualRef.commands(job.getNodeId(), config))
            .flatMapSequential(resource -> Mono.defer(() -> send(job, resource, data)), parallel, 1);
    }

    private Mono<Map<String, Object>> send(ScheduleJob job, String resource, Map<String, Object> data) {
        var config = job.getConfiguration();
        var ref = VisualRef.parts(resource, "m", 5, job.getNodeId(), "resource");
        boolean forget = "forget".equals(config.get("waitType"));
        boolean filter = "ignoreOffline".equals(config.get("stateOperator"));
        if (!forget && !filter) return waitForReply(job, ref, data);
        Mono<DeviceOperator> operator = registry.getObject().getDevice(ref[2])
            .switchIfEmpty(Mono.error(() -> new IllegalStateException("设备未注册")));
        if (filter) operator = operator.filterWhen(DeviceOperator::isOnline);
        return operator.flatMap(device -> {
            if (!forget) return waitForReply(job, ref, data);
            var sender = device.messageSender();
            var timeout = java.time.Duration.ofMillis(((Number) config.getOrDefault("timeoutMs", 12000)).longValue());
            String messageId = org.hswebframework.web.id.IDGenerator.SNOW_FLAKE_STRING.generate();
            String key = ref[4], payload = (String) config.get("payload");
            Mono<Void> sent = switch (ref[3]) {
                case "read" -> sender.readProperty(key).messageId(messageId).timeout(timeout).async().sendAndForget();
                case "write" -> sender.writeProperty().messageId(messageId).timeout(timeout).async()
                    .write(Map.of(key, writeValue(payload, data))).validate().flatMap(WritePropertyMessageSender::sendAndForget);
                case "invoke" -> sender.invokeFunction(key).messageId(messageId).timeout(timeout).async()
                    .setParameter(arguments(payload, data, job.getNodeId())).validate()
                    .flatMap(FunctionInvokeMessageSender::sendAndForget);
                default -> throw new IllegalArgumentException();
            };
            // A transport acknowledgement is not a device reply.
            return sent.then(Mono.empty());
        });
    }

    private static Object writeValue(String payload, Map<String, Object> data) {
        Object value = VisualTransforms.variable(payload, data);
        if (!(value instanceof Number || value instanceof String || value instanceof Boolean)) {
            throw new IllegalArgumentException("属性值无效");
        }
        return value;
    }

    private Mono<Map<String, Object>> waitForReply(ScheduleJob job, String[] ref, Map<String, Object> data) {
        var config = job.getConfiguration();
        String device = ref[2], key = ref[4];
        var service = devices.getObject();
        Mono<?> reply = switch (ref[3]) {
            case "read" -> service.readProperty(device, key).flatMap(values -> Mono.justOrEmpty(values.get(key)))
                .switchIfEmpty(Mono.error(new IllegalStateException("设备未返回所选属性")));
            case "write" -> {
                String payload = (String) config.get("payload");
                Object value = writeValue(payload, data);
                yield service.writeProperties(device, Map.of(key, value)).map(values -> values.getOrDefault(key, value));
            }
            case "invoke" -> service.invokeFunction(device, key,
                arguments((String) config.get("payload"), data, job.getNodeId())).cast(Object.class).last(true);
            default -> throw new IllegalArgumentException();
        };
        return reply.map(value -> {
            Map<String, Object> result = new LinkedHashMap<>(data);
            result.put("deviceId", device);
            result.put("productId", ref[1]);
            if (!ref[3].equals("invoke")) {
                result.put("property", key);
            }
            if (value instanceof Map<?, ?> || value instanceof List<?>) result.put("payload", value);
            result.put("value", value instanceof Boolean || value instanceof Number || value instanceof String ? value : true);
            return result;
        });
    }
}
