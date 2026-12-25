package org.jetlinks.community.media.device;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.VideoBinding;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.message.ChildDeviceMessage;
import org.jetlinks.core.message.DeviceMessage;
import org.jetlinks.core.message.Headers;
import org.jetlinks.core.message.event.EventMessage;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.core.metadata.DeviceMetadata;
import org.jetlinks.core.metadata.types.EnumType;
import org.jetlinks.core.metadata.types.ObjectType;
import org.jetlinks.core.metadata.types.StringType;
import org.jetlinks.supports.server.DecodedClientMessageHandler;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * 将视频信号变化上报到已激活的 JetLinks 摄像头。设备身份、父子关系和会话归平台管理。
 */
@Component
public class VideoDeviceAdapter {
    private static final Set<String> STATES = Set.of("healthy", "lost", "unknown", "idle");
    private static final Map<String, String> EVENT_STATES = Map.of("videoLost", "lost", "videoRestored", "healthy");

    private final DeviceRegistry registry;
    private final DecodedClientMessageHandler handler;
    private final Map<String, JsonNode> templates = new HashMap<>();

    public VideoDeviceAdapter(DeviceRegistry registry, DecodedClientMessageHandler handler, ObjectMapper mapper) {
        this.registry = registry;
        this.handler = handler;
        for (String type : Set.of("nvr", "child", "camera", "analytics")) {
            try (var input = new ClassPathResource("media-models/" + type + ".json").getInputStream()) {
                templates.put(type, mapper.readTree(input));
            } catch (IOException e) {
                throw new IllegalStateException("加载视频物模型失败 " + type, e);
            }
        }
    }

    /** 获取可从产品管理页导入的 nvr、child 或 camera 物模型副本。 */
    public JsonNode template(String type) {
        JsonNode model = templates.get(type);
        if (model == null) {
            throw new BusinessException("视频物模型不存在", 404);
        }
        return model.deepCopy();
    }

    /** 保存映射前核对已激活设备、产品类型、现有父子关系与视频物模型。 */
    public Mono<Void> validate(VideoBinding binding) {
        return resolveSender(binding).then();
    }

    /** 直连无需父设备。子路故障必须先确认实际父网关在线，无法确认时交给调用方按未知处理。 */
    public Mono<Boolean> isParentOnline(VideoBinding binding) {
        if (binding.parentId() == null) {
            return Mono.just(true);
        }
        return resolveSender(binding)
            .flatMap(DeviceOperator::isOnline)
            .timeout(Duration.ofSeconds(5))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }

    private Mono<DeviceOperator> resolveSender(VideoBinding binding) {
        return resolveSender(binding, false, false);
    }

    private Mono<DeviceOperator> resolveSender(VideoBinding binding, boolean analysis, boolean meter) {
        String parent = binding.parentId();
        boolean child = parent != null;
        if (!StringUtils.hasText(binding.deviceId()) || !StringUtils.hasText(binding.sourceId())
            || child != (binding.channelId() != null)
            || child && (!StringUtils.hasText(parent) || !StringUtils.hasText(binding.channelId())
                         || parent.equals(binding.deviceId()))) {
            return Mono.error(new BusinessException("请检查摄像头、父设备、通道及视频源标识", 400));
        }
        return device(binding.deviceId(), child ? "childrenDevice" : "device")
            .filterWhen(camera -> camera.getSelfConfig(DeviceConfigKey.parentGatewayId)
                                        .defaultIfEmpty("")
                                        .map(Objects.toString(parent, "")::equals))
            .switchIfEmpty(Mono.error(() -> new BusinessException("摄像头与平台登记的父设备不匹配", 409)))
            .flatMap(camera -> camera.getMetadata()
                .switchIfEmpty(Mono.error(() -> new BusinessException("摄像头物模型不可用", 400)))
                .doOnNext(metadata -> {
                    checkModel(metadata);
                    if (analysis) {
                        var event = metadata.getEventOrNull("aiVideoEvent");
                        if (event == null || !(event.getType() instanceof ObjectType)) {
                            throw new BusinessException("请在摄像头产品物模型中添加 aiVideoEvent 对象事件并发布", 400);
                        }
                        if (meter && (metadata.getPropertyOrNull("aiMeterValue") == null
                            || metadata.getPropertyOrNull("aiMeterQuality") == null)) {
                            throw new BusinessException("请补充 aiMeterValue 和 aiMeterQuality 属性并发布", 400);
                        }
                    }
                })
                .then(child ? device(parent, "gateway") : Mono.just(camera)));
    }

    private Mono<DeviceOperator> device(String id, String expectedType) {
        return Mono.defer(() -> registry.getDevice(id))
            .switchIfEmpty(Mono.error(() -> new BusinessException("设备不存在或未激活 " + id, 400)))
            .flatMap(device -> device.getProduct()
                .switchIfEmpty(Mono.error(() -> new BusinessException("设备产品未发布 " + id, 400)))
                .flatMap(product -> product.getConfig(DeviceConfigKey.deviceType))
                .switchIfEmpty(Mono.error(() -> new BusinessException("无法核实设备产品类型 " + id, 400)))
                .doOnNext(type -> {
                    if (!expectedType.equals(type)) {
                        throw new BusinessException("设备 " + id + " 的产品类型应为 " + expectedType, 400);
                    }
                })
                .thenReturn(device));
    }

    public static void checkModel(DeviceMetadata metadata) {
        var property = metadata.getPropertyOrNull("streamState");
        var type = property == null ? null : property.getValueType();
        if (!(type instanceof StringType || type instanceof EnumType enumeration && !enumeration.isMulti())
            || STATES.stream().anyMatch(state -> !type.validate(state).isSuccess())) {
            throw new BusinessException("请在摄像头物模型中定义视频信号属性 streamState", 400);
        }
        for (String id : EVENT_STATES.keySet()) {
            var event = metadata.getEventOrNull(id);
            if (event == null || !(event.getType() instanceof ObjectType)) {
                throw new BusinessException("请在摄像头物模型中定义对象事件 " + id, 400);
            }
        }
    }

    /**
     * 由信号状态管理方按发生顺序提交已去重的变化，event 为空时只上报属性。
     * 信号变化不创建或续期会话。完成表示平台已受理，不能用作历史入库回执。
     */
    public Mono<Void> report(VideoBinding binding, String state, String event, long timestamp) {
        if (!binding.enabled() || state == null || !STATES.contains(state) || timestamp <= 0
            || (event != null && !state.equals(EVENT_STATES.get(event)))) {
            return Mono.error(new BusinessException("请检查视频绑定状态、信号状态、事件和发生时间", 400));
        }
        return resolveSender(binding).flatMap(sender -> {
            long receivedAt = System.currentTimeMillis();
            String key = binding.deviceId() + ":" + binding.version() + ":" + timestamp + ":" + state;
            String sourceMessageId = messageId(key);
            String quality = "unknown".equals(state) ? "UNKNOWN" : "GOOD";
            ReportPropertyMessage property = ReportPropertyMessage.create()
                .deviceId(binding.deviceId()).timestamp(timestamp).messageId(sourceMessageId)
                .properties(Map.of("streamState", state))
                .propertyStates(Map.of("streamState", quality))
                .propertySourceTimes(Map.of("streamState", timestamp));
            Mono<Void> sent = send(sender, binding, property, receivedAt, sourceMessageId, quality);
            if (event == null) {
                return sent;
            }
            Map<String, Object> data = new HashMap<>();
            data.put("occurredAt", timestamp);
            data.put("source", binding.sourceId());
            data.put("reason", "videoLost".equals(event) ? "持续未检测到媒体流" : "重新检测到媒体流");
            if (binding.channelId() != null) {
                data.put("channelId", binding.channelId());
            }
            EventMessage signal = new EventMessage().deviceId(binding.deviceId()).timestamp(timestamp)
                .messageId(messageId(key + ":" + event)).event(event).data(data);
            return sent.then(send(sender, binding, signal, receivedAt, sourceMessageId, quality));
        });
    }

    public Mono<Void> validateAnalysis(VideoBinding binding, boolean meter) {
        return resolveSender(binding, true, meter).then();
    }

    /** Keep the camera identity, child envelope and ignoreSession semantics of video signal changes. */
    public Mono<Void> reportAnalysis(VideoBinding binding, Map<String, Object> data) {
        if (!binding.enabled() || !Boolean.FALSE.equals(data.get("test"))
            || !binding.deviceId().equals(data.get("deviceId"))
            || !(data.get("viewVersion") instanceof Number version) || version.longValue() != binding.version()
            || !(data.get("eventId") instanceof String id) || !StringUtils.hasText(id)
            || !(data.get("occurredAt") instanceof Number time) || time.longValue() <= 0
            || !Set.of("open", "recover", "count", "reading", "jump", "quality_unreadable")
                   .contains(Objects.toString(data.get("phase"), ""))) {
            return Mono.error(new BusinessException("分析结果与视频绑定不符", 409));
        }
        String quality = Objects.toString(data.get("quality"), "GOOD");
        boolean reading = "reading".equals(data.get("phase"));
        boolean valid = "GOOD".equals(quality) && data.get("value") instanceof Number value
            && Double.isFinite(value.doubleValue());
        if (reading && "GOOD".equals(quality) && !valid) {
            return Mono.error(new BusinessException("仪表读数无效", 400));
        }
        return resolveSender(binding, true, reading).flatMap(sender -> {
            long received = System.currentTimeMillis();
            long ts = time.longValue();
            Map<String, Object> payload = new HashMap<>(data);
            if (!valid) {
                payload.remove("value");
            }
            EventMessage event = new EventMessage().deviceId(binding.deviceId()).timestamp(ts)
                .messageId(messageId(id)).event("aiVideoEvent").data(payload);
            Mono<Void> sent = send(sender, binding, event, received, id, quality);
            if (!reading) {
                return sent;
            }
            Map<String, Object> props = new HashMap<>();
            props.put("aiMeterQuality", quality);
            if (valid) {
                props.put("aiMeterValue", payload.get("value"));
            }
            ReportPropertyMessage property = ReportPropertyMessage.create()
                .deviceId(binding.deviceId()).timestamp(ts).messageId(messageId(id + ":properties"))
                .properties(props).propertyStates(valid ? Map.of("aiMeterValue", quality, "aiMeterQuality", "GOOD")
                    : Map.of("aiMeterQuality", "GOOD"));
            return send(sender, binding, property, received, id, quality).then(sent);
        });
    }

    private static String messageId(String key) {
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private Mono<Void> send(DeviceOperator sender, VideoBinding binding, DeviceMessage message,
                            long receivedAt, String sourceMessageId, String quality) {
        message.addHeader(Headers.ignoreSession, true)
               .addHeader("sourceMessageId", sourceMessageId)
               .addHeader("bindingVersion", binding.version())
               .addHeader("receivedAt", receivedAt)
               .addHeader("quality", quality);
        // DeviceMessageConnector 会将内层消息分发到子设备主题，不能再单发一次。
        if (binding.parentId() != null) {
            message.addHeader("channelId", binding.channelId());
            message = ChildDeviceMessage.create(sender.getDeviceId(), message)
                                        .timestamp(message.getTimestamp())
                                        .addHeader(Headers.ignoreSession, true);
        }
        DeviceMessage outgoing = message;
        return Mono.defer(() -> handler.handleMessage(sender, outgoing))
                   .filter(Boolean.TRUE::equals)
                   .switchIfEmpty(Mono.error(() -> new BusinessException("平台未接收视频设备消息 " + outgoing.getMessageId())))
                   .then();
    }
}
