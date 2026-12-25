package org.jetlinks.community.collector.device;

import lombok.RequiredArgsConstructor;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.id.IDGenerator;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.collector.spi.CollectorConfig;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.message.DeviceMessage;
import org.jetlinks.core.message.collector.CollectorData;
import org.jetlinks.core.message.collector.ReportCollectorDataMessage;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.jetlinks.core.metadata.DataType;
import org.jetlinks.core.metadata.DeviceMetadata;
import org.jetlinks.core.metadata.PropertyMetadata;
import org.jetlinks.core.metadata.UnitSupported;
import org.jetlinks.core.metadata.types.BooleanType;
import org.jetlinks.core.metadata.types.EnumType;
import org.jetlinks.core.metadata.types.NumberType;
import org.jetlinks.core.metadata.types.StringType;
import org.jetlinks.core.metadata.unit.ValueUnit;
import org.jetlinks.supports.server.DecodedClientMessageHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 将站端轮询结果交给平台的设备消息入口。仅绑定已激活的设备，不替设备创建会话或修改在线状态。
 */
@Component
@RequiredArgsConstructor
public class CollectorDeviceAdapter {

    private final DeviceRegistry registry;
    private final DecodedClientMessageHandler handler;

    public record Property(String id, String name, String unit, String type) {
    }

    public Flux<Property> properties(String deviceId) {
        return device(deviceId)
            .flatMap(this::metadata)
            .flatMapIterable(DeviceMetadata::getProperties)
            .filter(property -> property.getValueType() != null)
            .map(property -> {
                DataType type = property.getValueType();
                ValueUnit unit = unitOf(type);
                return new Property(property.getId(), property.getName(),
                                    unit == null ? null : unit.getSymbol(), type.getType());
            });
    }

    public Mono<Void> validate(ChannelConfig channel) {
        return Flux.fromIterable(channel.collectors())
                   .filter(collector -> StringUtils.hasText(collector.deviceId()))
                   .concatMap(collector -> device(collector.deviceId())
                       .flatMap(this::metadata)
                       .doOnNext(metadata -> {
                           for (PointConfig point : collector.points()) {
                               if (StringUtils.hasText(point.propertyId())) {
                                   mapping(metadata, point);
                               }
                           }
                       }))
                   .then();
    }

    private Mono<DeviceOperator> device(String deviceId) {
        return registry.getDevice(deviceId)
                       .switchIfEmpty(Mono.error(() -> new BusinessException("设备不存在或未激活 " + deviceId, 400)));
    }

    private Mono<DeviceMetadata> metadata(DeviceOperator device) {
        return device.getMetadata()
                     .switchIfEmpty(Mono.error(() -> new BusinessException("设备物模型不可用 " + device.getDeviceId(), 400)));
    }

    private static ValueUnit unitOf(DataType type) {
        return type instanceof UnitSupported supported ? supported.getUnit() : null;
    }

    private static DataType mapping(DeviceMetadata metadata, PointConfig point) {
        String propertyId = point.propertyId();
        PropertyMetadata property = metadata.getPropertyOrNull(propertyId);
        if (property == null || property.getValueType() == null) {
            throw new BusinessException("设备物模型未定义属性 " + propertyId, 400);
        }
        DataType type = property.getValueType();
        PointConfig.Kind kind = point.kind();
        if (!(type instanceof StringType
            || type instanceof EnumType enumeration && !enumeration.isMulti()
            || type instanceof NumberType && (kind == PointConfig.Kind.NUMBER || kind == PointConfig.Kind.BIT)
            || type instanceof BooleanType && kind == PointConfig.Kind.BIT)) {
            throw new BusinessException("点位 " + point.name() + " 无法映射到 " + type.getType() + " 属性 " + propertyId, 400);
        }
        ValueUnit unit = unitOf(type);
        if (unit != null && StringUtils.hasText(point.unit())
            && !point.unit().equals(unit.getSymbol()) && !point.unit().equals(unit.getId())) {
            throw new BusinessException("属性 " + propertyId + " 的单位应为 " + unit.getSymbol(), 400);
        }
        return type;
    }

    /**
     * 每批只查一次设备物模型，兼顾运行中物模型更新和单点错误隔离。
     * 结果按输入顺序返回，供轮询诊断使用。消息被接收不代表下游已持久化。
     *
     * @param pointsById 同周期的点位索引，由调度任务在配置加载时构建，各读区块复用。
     */
    public Mono<List<PointReading>> report(ChannelConfig channel,
                                             CollectorConfig collector,
                                             Map<String, ? extends PointConfig> pointsById,
                                             List<PointReading> readings) {
        if (readings.isEmpty() || !StringUtils.hasText(collector.deviceId())) {
            return Mono.just(readings);
        }
        return device(collector.deviceId())
            .flatMap(device -> metadata(device)
                .flatMap(metadata -> publish(device, metadata, channel, collector, pointsById, readings)));
    }

    private Mono<List<PointReading>> publish(DeviceOperator device,
                                               DeviceMetadata metadata,
                                               ChannelConfig channel,
                                               CollectorConfig collector,
                                               Map<String, ? extends PointConfig> pointsById,
                                               List<PointReading> readings) {
        List<PointReading> results = new ArrayList<>(readings.size());
        List<CollectorData> observations = new ArrayList<>(readings.size());
        ReportPropertyMessage properties = ReportPropertyMessage.create()
            .deviceId(device.getDeviceId())
            .messageId(IDGenerator.RANDOM.generate())
            .properties(new LinkedHashMap<>())
            .propertySourceTimes(new HashMap<>())
            .propertyStates(new HashMap<>());
        long latest = 0;
        long latestMapped = 0;
        for (PointReading reading : readings) {
            PointConfig point = pointsById.get(reading.pointId());
            PointReading result = reading;
            if ("GOOD".equals(reading.quality()) && StringUtils.hasText(point.propertyId())) {
                try {
                    Object value = convert(mapping(metadata, point), reading.value());
                    properties.getProperties().put(point.propertyId(), value);
                    properties.getPropertySourceTimes().put(point.propertyId(), reading.timestamp());
                    properties.getPropertyStates().put(point.propertyId(), reading.quality());
                    latestMapped = Math.max(latestMapped, reading.timestamp());
                } catch (BusinessException | IllegalArgumentException | ArithmeticException error) {
                    result = new PointReading(point.id(), reading.raw(), null, reading.timestamp(),
                                               "REPORT_ERROR", error.getMessage());
                }
            }
            latest = Math.max(latest, reading.timestamp());
            results.add(result);
            observations.add(observation(point, result, reading.value()));
        }

        // 数采消息保留无效样本和源字节。属性消息只发通过校验的映射，防止缺测被下游误作有效值。
        ReportCollectorDataMessage samples = new ReportCollectorDataMessage()
            .deviceId(device.getDeviceId()).messageId(IDGenerator.RANDOM.generate()).timestamp(latest);
        samples.addHeader(ReportCollectorDataMessage.ADDRESS, channel.messageAddress(collector));
        collector.messageHeaders().forEach(samples::addHeader);
        samples.addHeader("provider", channel.provider());
        samples.addHeader("mappingVersion", channel.version());
        samples.setData(observations);
        Mono<Void> publish = send(device, samples);
        if (!properties.getProperties().isEmpty()) {
            properties.timestamp(latestMapped);
            properties.addHeader("collectorMessageId", samples.getMessageId());
            publish = publish.then(send(device, properties));
        }
        return publish.thenReturn(results);
    }

    private Mono<Void> send(DeviceOperator device, DeviceMessage message) {
        return Mono.defer(() -> handler.handleMessage(device, message))
                   .filter(Boolean.TRUE::equals)
                   .switchIfEmpty(Mono.error(() -> new BusinessException("平台未接收设备消息 " + message.getMessageId())))
                   .then();
    }

    private static Object convert(DataType type, Object value) {
        if (type instanceof NumberType<?> number) {
            // NumberType 对整数使用窄化转换，会把溢出值回绕或截断小数，须在写入前识别。
            Number converted = number.convertOriginalNumber(value);
            BigDecimal source = new BigDecimal(value.toString());
            boolean integral = !(converted instanceof Float || converted instanceof Double);
            if (converted == null || !Double.isFinite(converted.doubleValue())
                || integral && source.compareTo(BigDecimal.valueOf(converted.longValue())) != 0) {
                throw new IllegalArgumentException("采集值无法表示为 " + type.getType());
            }
            // 平台的默认校验会先按显示精度舍入。设备真实量程以采集值判断，防止略微越界时舍入回合法区间。
            if ((number.getMin() != null && source.compareTo(new BigDecimal(number.getMin().toString())) < 0)
                || (number.getMax() != null && source.compareTo(new BigDecimal(number.getMax().toString())) > 0)) {
                throw new IllegalArgumentException("采集值超出物模型量程");
            }
            return converted;
        }
        return type.validate(value).assertSuccess();
    }

    private static CollectorData observation(PointConfig point, PointReading result, Object value) {
        CollectorData sample = new CollectorData();
        sample.setAddress(point.id());
        sample.setTimestamp(result.timestamp());
        sample.setState(result.quality());
        Map<String, Object> data = new LinkedHashMap<>(point.sampleAttributes());
        data.put("propertyId", point.propertyId());
        data.put("unit", point.unit());
        data.put("raw", result.raw());
        data.put("value", value);
        data.put("error", result.error());
        sample.setValue(data);
        return sample;
    }
}
