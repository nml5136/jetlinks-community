package org.jetlinks.community.standalone.media.provision;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.exception.DuplicateKeyException;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.PropertyConstants;
import org.jetlinks.community.device.entity.DeviceInstanceEntity;
import org.jetlinks.community.device.entity.DeviceProductEntity;
import org.jetlinks.community.device.enums.DeviceProductState;
import org.jetlinks.community.device.enums.DeviceState;
import org.jetlinks.community.device.enums.DeviceType;
import org.jetlinks.community.device.service.LocalDeviceInstanceService;
import org.jetlinks.community.device.service.LocalDeviceProductService;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.provision.VideoProvisioner;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.metadata.DeviceMetadata;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionSynchronization;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * 在 Community 单体站端复用设备管理服务及其产品、激活和父子关系事件。
 * SaveAndEnable 会更新同名 ID，Enabled 不返回逐台激活结果，二者均不能保证只创建新设备。
 */
@Component
@RequiredArgsConstructor
public class NativeVideoProvisioner implements VideoProvisioner {
    private static final Pattern DEVICE_ID = Pattern.compile("[a-zA-Z0-9_-]{1,64}");
    private static final String CHILD_PROVIDER = "child-device";

    private final LocalDeviceInstanceService devices;
    private final LocalDeviceProductService products;
    private final DeviceRegistry registry;
    private final TransactionalOperator transactions;

    @Override
    public Mono<Map<String, String>> deviceNames(List<String> deviceIds) {
        if (deviceIds.isEmpty()) {
            return Mono.just(Map.of());
        }
        return devices.createQuery()
            .select(DeviceInstanceEntity::getId, DeviceInstanceEntity::getName)
            .in(DeviceInstanceEntity::getId, deviceIds)
            .fetch()
            .filter(device -> StringUtils.hasText(device.getName()))
            .collectMap(DeviceInstanceEntity::getId, DeviceInstanceEntity::getName);
    }

    @Override
    public Mono<Void> verifyDevice(String gatewayId, String deviceId, boolean nvr) {
        if (!StringUtils.hasText(gatewayId) || !StringUtils.hasText(deviceId)) {
            return Mono.error(new BusinessException("请选择接入网关和设备", 400));
        }
        return rootDevice(deviceId, nvr ? DeviceType.gateway : DeviceType.device, gatewayId)
            .then().onErrorMap(NativeVideoProvisioner::businessError);
    }

    @Override
    public Mono<Void> verifyChildProduct(String childProductId) {
        return published(childProductId, DeviceType.childrenDevice)
            .then().onErrorMap(NativeVideoProvisioner::businessError);
    }

    @Override
    public Mono<Void> ensureChild(String parentId, String childProductId, String childId, String name, boolean allowCreate) {
        if (!StringUtils.hasText(parentId) || !StringUtils.hasText(childId) || childId.equals(parentId)
            || !DEVICE_ID.matcher(childId).matches()) {
            return Mono.error(new BusinessException("请检查 NVR 和子设备 ID", 400));
        }
        // 同一站端按子设备串行到事务结束。和设备管理页并发时，仍由主键和条件更新保护。
        return Mono.defer(() -> {
            Mono<Void> provision = rootDevice(parentId, DeviceType.gateway, null)
                .flatMap(parent -> published(childProductId, DeviceType.childrenDevice)
                    .flatMap(product -> ensureChild(parent, product, childId, name, allowCreate)))
                .as(transactions::transactional);
            return ReactiveLockHolder.getLock("media:provision:" + childId).lock(provision).cache();
        }).onErrorMap(NativeVideoProvisioner::businessError);
    }

    private Mono<DeviceOperator> rootDevice(String deviceId, DeviceType expected, String gatewayId) {
        return devices.findById(deviceId)
            .switchIfEmpty(Mono.error(() -> new BusinessException("未找到指定的接入设备", 404)))
            .flatMap(device -> {
                if (StringUtils.hasText(device.getParentId())) {
                    return Mono.error(conflict("接入设备不能是另一台设备的子设备"));
                }
                return published(device.getProductId(), expected)
                    .filter(product -> gatewayId == null || gatewayId.equals(product.getAccessId()))
                    .switchIfEmpty(Mono.error(() -> conflict("设备产品不属于本次接入网关")))
                    .flatMap(product -> active(device, product));
            });
    }

    private Mono<DeviceProductEntity> published(String id, DeviceType type) {
        if (!StringUtils.hasText(id)) {
            return Mono.error(new BusinessException("请选择设备产品", 400));
        }
        return products.findById(id)
            .filter(product -> DeviceProductState.registered.getValue().equals(product.getState()))
            .switchIfEmpty(Mono.error(() -> conflict("设备产品不存在或未发布")))
            .flatMap(product -> {
                boolean child = type == DeviceType.childrenDevice;
                if (product.getDeviceType() != type || child != CHILD_PROVIDER.equals(product.getAccessProvider())
                    || !child && !StringUtils.hasText(product.getAccessId())) {
                    return Mono.error(conflict("产品的设备类型或接入方式不匹配"));
                }
                return registry.getProduct(id)
                    .flatMap(operator -> (child ? checkModel(operator.getMetadata()) : Mono.<Void>empty())
                        .then(operator.getConfigs(DeviceConfigKey.deviceType, PropertyConstants.accessProvider,
                                                  PropertyConstants.accessId)))
                    .filter(config -> type.getValue().equals(config.getValue(DeviceConfigKey.deviceType).orElse(null))
                        && Objects.equals(product.getAccessId(), config.getValue(PropertyConstants.accessId).orElse(null))
                        && Objects.equals(product.getAccessProvider(), config.getValue(PropertyConstants.accessProvider).orElse(null)))
                    .switchIfEmpty(Mono.error(() -> conflict("产品注册信息不一致，请重新发布产品")))
                    .thenReturn(product);
            });
    }

    private static Mono<Void> checkModel(Mono<DeviceMetadata> metadata) {
        return metadata.switchIfEmpty(Mono.error(() -> conflict("子设备视频物模型不可用")))
                       .doOnNext(VideoDeviceAdapter::checkModel)
                       .then();
    }

    /** 设备离线时仍可同步目录，禁用、注册信息缺失或缓存与台账不一致时禁止自动修复。 */
    private Mono<DeviceOperator> active(DeviceInstanceEntity device, DeviceProductEntity product) {
        if (!product.getId().equals(device.getProductId()) || device.getDeviceType() != product.getDeviceType()) {
            return Mono.error(conflict("设备所属产品或类型不匹配"));
        }
        if (device.getState() != DeviceState.online && device.getState() != DeviceState.offline) {
            return Mono.error(conflict("设备已禁用或未激活"));
        }
        return registry.getDevice(device.getId())
            .filterWhen(operator -> operator.getSelfConfigs(DeviceConfigKey.productId, DeviceConfigKey.parentGatewayId)
                .map(config -> product.getId().equals(config.getValue(DeviceConfigKey.productId).orElse(null))
                    && Objects.toString(device.getParentId(), "")
                              .equals(config.getValue(DeviceConfigKey.parentGatewayId).orElse(""))))
            .switchIfEmpty(Mono.error(() -> conflict("设备注册信息与设备台账不一致")));
    }

    private Mono<Void> ensureChild(DeviceOperator parent, DeviceProductEntity product, String id, String name, boolean allowCreate) {
        String parentId = parent.getDeviceId();
        return devices.findById(id)
            .flatMap(existing -> active(existing, product)
                .flatMap(child -> {
                    if (parentId.equals(existing.getParentId())) {
                        return Mono.just(false);
                    }
                    if (StringUtils.hasText(existing.getParentId())) {
                        return Mono.error(conflict("子设备已绑定其他网关，不能自动更换父设备"));
                    }
                    return checkModel(child.getMetadata()).then(bind(existing, parentId)).thenReturn(true);
                }))
            .switchIfEmpty(Mono.defer(() -> allowCreate
                ? create(parentId, product, id, name).thenReturn(true)
                : Mono.error(conflict("子设备不存在，当前绑定不允许自动建档"))))
            .filter(Boolean.TRUE::equals)
            .flatMap(changed -> devices.findById(id)
                .filter(row -> parentId.equals(row.getParentId()))
                .switchIfEmpty(Mono.error(() -> conflict("子设备绑定结果不一致")))
                .flatMap(row -> active(row, product))
                .flatMap(child -> parent.getProtocol()
                    .switchIfEmpty(Mono.error(() -> conflict("父设备协议不可用")))
                    .flatMap(protocol -> protocol.onChildBind(parent, Flux.just(child)))));
    }

    private Mono<Void> create(String parentId, DeviceProductEntity product, String id, String name) {
        if (!StringUtils.hasText(name)) {
            return Mono.error(new BusinessException("请填写子设备名称", 400));
        }
        var child = new DeviceInstanceEntity();
        child.setId(id);
        child.setName(name);
        child.setDeviceType(DeviceType.childrenDevice);
        child.setProductId(product.getId());
        child.setProductName(product.getName());
        // 目录同步由站端网关发起，沿用平台自动注册设备的归属规则。
        child.setCreatorId(product.getCreatorId());
        child.setParentId(parentId);
        child.setState(DeviceState.notActive);
        return registry.getDevice(id)
            .flatMap(occupied -> Mono.error(conflict("子设备 ID 已在注册中心占用")))
            .then(devices.checkCyclicDependency(child))
            .then(Mono.defer(() -> devices.insert(child)))
            .filter(count -> count == 1)
            .switchIfEmpty(Mono.error(() -> conflict("创建子设备失败")))
            .flatMap(count -> onRollback(child, parentId, true))
            .then(Mono.defer(() -> devices.deploy(id)))
            .filter(result -> result.isSuccess() && result.getTotal() == 1)
            .switchIfEmpty(Mono.error(() -> conflict("激活子设备失败")))
            .then();
    }

    private Mono<Void> bind(DeviceInstanceEntity child, String parentId) {
        return devices.checkCyclicDependency(child.getId(), parentId)
            .then(Mono.defer(() -> {
                var update = devices.createUpdate()
                    .set(DeviceInstanceEntity::getParentId, parentId)
                    .where(DeviceInstanceEntity::getId, child.getId())
                    .and(DeviceInstanceEntity::getProductId, child.getProductId())
                    .and(DeviceInstanceEntity::getDeviceType, DeviceType.childrenDevice)
                    .in(DeviceInstanceEntity::getState, DeviceState.online, DeviceState.offline);
                if (child.getParentId() == null) {
                    update.isNull(DeviceInstanceEntity::getParentId);
                } else if (child.getParentId().isEmpty()) {
                    update.isEmpty(DeviceInstanceEntity::getParentId);
                } else {
                    update.and(DeviceInstanceEntity::getParentId, child.getParentId());
                }
                return update.execute();
            }))
            .filter(count -> count == 1)
            .switchIfEmpty(Mono.error(() -> conflict("子设备已发生变化，请重新同步")))
            .flatMap(count -> onRollback(child, parentId, false));
    }

    /** 注册中心不参与数据库事务。原生事件已变更注册信息但后续绑定失败时，仅撤销本次写入。 */
    private Mono<Void> onRollback(DeviceInstanceEntity child, String parentId, boolean created) {
        return TransactionSynchronizationManager.forCurrentTransaction()
            .doOnNext(manager -> manager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public Mono<Void> afterCompletion(int status) {
                    if (status != STATUS_ROLLED_BACK) {
                        return Mono.empty();
                    }
                    return registry.getDevice(child.getId())
                        .filterWhen(operator -> operator.getSelfConfigs(DeviceConfigKey.productId, DeviceConfigKey.parentGatewayId)
                            .map(config -> child.getProductId().equals(config.getValue(DeviceConfigKey.productId).orElse(null))
                                && parentId.equals(config.getValue(DeviceConfigKey.parentGatewayId).orElse(null))))
                        .flatMap(operator -> created
                            ? registry.unregisterDevice(child.getId())
                            : operator.removeConfigs(DeviceConfigKey.parentGatewayId).then());
                }
            }))
            .then();
    }

    private static BusinessException conflict(String reason) {
        return new BusinessException(reason, 409);
    }

    private static Throwable businessError(Throwable error) {
        if (error instanceof BusinessException) {
            return error;
        }
        if (error instanceof DuplicateKeyException) {
            return conflict("子设备 ID 已存在，请重新同步");
        }
        return new BusinessException("原生设备操作失败，请检查设备与产品配置", error, 500);
    }
}
