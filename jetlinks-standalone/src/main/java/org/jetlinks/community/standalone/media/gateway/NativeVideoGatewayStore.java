package org.jetlinks.community.standalone.media.gateway;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.exception.DuplicateKeyException;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.gateway.DeviceGatewayManager;
import org.jetlinks.community.media.gateway.VideoGatewayStore;
import org.jetlinks.community.network.manager.entity.DeviceGatewayEntity;
import org.jetlinks.community.network.manager.enums.DeviceGatewayState;
import org.jetlinks.community.network.manager.service.DeviceGatewayService;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;

import static org.jetlinks.community.media.gateway.VideoGatewaySettings.GB;
import static org.jetlinks.community.media.gateway.VideoGatewaySettings.ONVIF;
import static org.jetlinks.community.network.manager.service.DeviceGatewayEventHandler.DO_NOT_RELOAD_GATEWAY;

/** 使用站端原生网关表和实体事件，避免视频模块直接依赖网络管理模块。 */
@Component
@RequiredArgsConstructor
public class NativeVideoGatewayStore implements VideoGatewayStore {
    private final DeviceGatewayService gateways;
    // 平台注册网关提供商时会装配视频组件，在实际写入时再取对应的接入方式。
    private final ObjectProvider<DeviceGatewayManager> manager;

    @Override
    public Flux<Row> list() {
        return gateways.createQuery()
            .in(DeviceGatewayEntity::getProvider, GB, ONVIF)
            .fetch().map(NativeVideoGatewayStore::row);
    }

    @Override
    public Mono<Row> find(String id) {
        return gateways.findById(id).map(NativeVideoGatewayStore::row);
    }

    @Override
    public Mono<Void> insert(Row row) {
        return Mono.defer(() -> {
            var entity = entity(row);
            entity.setState(DeviceGatewayState.disabled);
            return gateways.insert(entity);
        }).onErrorMap(DuplicateKeyException.class, error -> conflict()).flatMap(NativeVideoGatewayStore::written);
    }

    @Override
    public Mono<Void> update(Row row) {
        return Mono.defer(() -> {
            var entity = entity(row);
            var update = gateways.createUpdate()
                .set(DeviceGatewayEntity::getName, entity.getName())
                .set(DeviceGatewayEntity::getConfiguration, entity.getConfiguration())
                .set(DeviceGatewayEntity::getChannel, entity.getChannel())
                .set(DeviceGatewayEntity::getChannelId, entity.getChannelId())
                .set(DeviceGatewayEntity::getTransport, entity.getTransport())
                .set(DeviceGatewayEntity::getProtocol, entity.getProtocol());
            if (entity.getDescription() == null) {
                update.setNull(DeviceGatewayEntity::getDescription);
            } else {
                update.set(DeviceGatewayEntity::getDescription, entity.getDescription());
            }
            // 不触碰状态，也不关闭原生校验事件。运行中的网关由调用方在提交成功后重载一次。
            return update.where(DeviceGatewayEntity::getId, entity.getId())
                         .and(DeviceGatewayEntity::getProvider, entity.getProvider())
                         .execute();
        }).contextWrite(ctx -> ctx.put(DO_NOT_RELOAD_GATEWAY, true)).flatMap(NativeVideoGatewayStore::written);
    }

    @Override
    public Mono<Void> delete(String id) {
        if (!StringUtils.hasText(id)) {
            return Mono.error(new BusinessException("请指定视频网关 ID", 400));
        }
        // 单条条件删除避免启停并发导致误删，保留原生 EntityBeforeDeleteEvent 中的产品引用检查。
        return gateways.createDelete()
            .where(DeviceGatewayEntity::getId, id)
            .in(DeviceGatewayEntity::getProvider, GB, ONVIF)
            .and(DeviceGatewayEntity::getState, DeviceGatewayState.disabled)
            .execute()
            .flatMap(count -> count == 1 ? Mono.empty()
                : Mono.error(new BusinessException("只能删除已停用的视频网关", 409)));
    }

    private DeviceGatewayEntity entity(Row row) {
        if (!StringUtils.hasText(row.id()) || !StringUtils.hasText(row.sealed())
            || !(GB.equals(row.provider()) || ONVIF.equals(row.provider()))) {
            throw new BusinessException("请检查视频网关 ID、接入方式和加密配置", 400);
        }
        var provider = manager.getObject().getProvider(row.provider())
            .orElseThrow(() -> new BusinessException("站端未安装该视频接入方式", 409));
        var entity = new DeviceGatewayEntity();
        entity.setId(row.id());
        entity.setName(row.name());
        entity.setDescription(row.description());
        entity.setProvider(provider.getId());
        entity.setProtocol(provider.getId());
        entity.setTransport(provider.getTransport().getId());
        entity.setChannel(provider.getChannel());
        entity.setChannelId(row.id());
        entity.setConfiguration(Map.of(KEY, row.sealed()));
        return entity;
    }

    private static Row row(DeviceGatewayEntity entity) {
        var configuration = entity.getConfiguration();
        Object profile = configuration == null ? null : configuration.get(KEY);
        return new Row(entity.getId(), entity.getName(), entity.getProvider(), entity.getDescription(),
                       profile instanceof String sealed ? sealed : null, entity.getState() == DeviceGatewayState.enabled);
    }

    private static Mono<Void> written(int count) {
        return count == 1 ? Mono.empty() : Mono.error(conflict());
    }

    private static BusinessException conflict() {
        return new BusinessException("网关 ID 已占用或接入方式已变更，请刷新后重试", 409);
    }
}
