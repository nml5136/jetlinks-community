package org.jetlinks.community.media;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.ezorm.rdb.exception.DuplicateKeyException;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.lock.ReactiveLock;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.jetlinks.community.media.device.VideoDeviceAdapter;
import org.jetlinks.community.media.entity.VideoBindingEntity;
import org.jetlinks.community.media.entity.VideoBindingHistoryEntity;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.function.Supplier;

/**
 * Owns station-local video bindings. The device registry owns camera identity, parent and activation.
 * No platform device is created, reparented or deleted as a side effect of editing this table.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class VideoBindingService {
    private static final Pattern IDENTIFIER = Pattern.compile("[a-zA-Z0-9_.-]{1,64}");

    private final ReactiveRepository<VideoBindingEntity, String> bindings;
    private final ReactiveRepository<VideoBindingHistoryEntity, String> history;
    private final TransactionalOperator transactions;
    private final VideoDeviceAdapter devices;
    private final ZlmClient media;
    private final VideoMonitor monitor;
    private final ReactiveLock changes = ReactiveLockHolder.getLock("media:binding-changes");
    private final Disposable.Swap loading = Disposables.swap();

    @EventListener(ApplicationReadyEvent.class)
    public void restore() {
        loading.update(changes.lock(Mono.defer(() -> bindings.createQuery().fetch()
            .doOnNext(monitor::install).then()))
            .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
            .subscribe(ignored -> {}, error -> log.error("恢复视频绑定失败", error)));
    }

    @PreDestroy
    void dispose() {
        loading.dispose();
    }

    public Flux<VideoBindingView> list() {
        return bindings.createQuery()
            .orderBy(SortOrder.asc(VideoBindingEntity::getId))
            .fetch()
            .map(monitor::view);
    }

    /** Changing pull policy must not retire readers or invalidate a calibrated analysis plan. */
    public Mono<VideoBindingView> setPullMode(String id, long version, PullMode mode) {
        return VideoMonitor.cameraLock(id).lock(changes.lock(findCurrent(id, version).flatMap(row -> {
            if (row.mode() == mode) {
                return Mono.just(monitor.view(row));
            }
            return bindings.createUpdate()
                .set(VideoBindingEntity::getPullMode, mode.name())
                .where(VideoBindingEntity::getId, id)
                .and(VideoBindingEntity::getRevision, version)
                .execute()
                .map(count -> {
                    if (count != 1) throw conflict();
                    row.setPullMode(mode.name());
                    monitor.install(row);
                    return monitor.view(row);
                });
        }))).cache();
    }

    /** Look up the mapping active at event time, including disabled intervals and deleted cameras. */
    public Mono<VideoBinding> at(String deviceId, long timestamp) {
        return bindings.findById(deviceId)
            .filter(row -> row.getRevision() <= timestamp)
            .map(VideoBindingEntity::binding)
            .switchIfEmpty(Mono.defer(() -> history.createQuery()
                .where(VideoBindingHistoryEntity::getDeviceId, deviceId)
                .lte(VideoBindingHistoryEntity::getRevision, timestamp)
                .gt(VideoBindingHistoryEntity::getEndedAt, timestamp)
                .fetchOne()
                .map(VideoBindingHistoryEntity::binding)));
    }

    private Mono<VideoBindingEntity> newBinding(String deviceId) {
        // A delete followed by a create within the same millisecond must not reuse an old revision.
        return history.createQuery().where(VideoBindingHistoryEntity::getDeviceId, deviceId)
            .orderBy(SortOrder.desc(VideoBindingHistoryEntity::getRevision))
            .fetchOne()
            .map(VideoBindingHistoryEntity::getEndedAt)
            .defaultIfEmpty(0L)
            .map(earliest -> {
                var row = new VideoBindingEntity();
                row.setRevision(Math.max(System.currentTimeMillis(), earliest));
                return row;
            });
    }

    public Flux<VideoBinding> children(String parentId) {
        return bindings.createQuery().where(VideoBindingEntity::getParentId, parentId)
            .fetch().map(VideoBindingEntity::binding);
    }

    /**
     * Only a trusted directory can introduce a dynamic media alias. Check both unique identities
     * before provisioning, under the same lock used by manual edits. A manual source wins.
     */
    public Mono<VideoBinding> link(VideoBinding desired, Supplier<Mono<Void>> provision) {
        return Mono.defer(() -> {
            validateRequest(null, desired);
            if (!ZlmClient.isGatewayAlias(desired.sourceId())) {
                return Mono.error(new IllegalArgumentException("无效的网关视频源"));
            }
            Mono<String> owner = desired.parentId() == null ? Mono.empty() : bindings.createQuery()
                .where(VideoBindingEntity::getParentId, desired.parentId())
                .and(VideoBindingEntity::getChannelId, desired.channelId())
                .fetchOne().map(VideoBindingEntity::getId);
            return VideoMonitor.cameraLock(desired.deviceId()).lock(changes.lock(
                owner.defaultIfEmpty(desired.deviceId()).flatMap(id -> {
                    if (!id.equals(desired.deviceId())) {
                        return Mono.error(conflict());
                    }
                    return bindings.findById(id).map(VideoBindingEntity::binding)
                        .defaultIfEmpty(desired).flatMap(binding -> {
                            if (!sameChannel(binding, desired)
                                || ZlmClient.isGatewayAlias(binding.sourceId())
                                && !binding.sourceId().equals(desired.sourceId())) {
                                return Mono.error(conflict());
                            }
                            Mono<VideoBinding> result = binding.version() > 0 ? Mono.just(binding)
                                : newBinding(id).flatMap(row -> write(null, desired, row).then(Mono.fromSupplier(row::binding)));
                            return Mono.defer(provision).then(Mono.defer(() -> devices.validate(binding))).then(result);
                        });
                })));
        });
    }

    private static boolean sameChannel(VideoBinding first, VideoBinding second) {
        return Objects.equals(first.parentId(), second.parentId())
            && Objects.equals(first.channelId(), second.channelId());
    }

    public Mono<VideoBindingView> save(String id, VideoBinding input) {
        return save(id, input, PullMode.onDemand);
    }

    Mono<VideoBindingView> save(String id, VideoBinding input, PullMode initialMode) {
        return Mono.defer(() -> {
            validateRequest(id, input);
            // Keep once-submitted commands under their locks through commit and installation,
            // even if the initiating HTTP connection closes.
            return VideoMonitor.cameraLock(input.deviceId()).lock(changes.lock(Mono.defer(() -> {
                Mono<VideoBindingEntity> current = id == null
                    ? newBinding(input.deviceId()).doOnNext(row -> row.setPullMode(initialMode.name()))
                    : findCurrent(id, input.version());
                return current.flatMap(entity -> {
                    // An unavailable device or a removed source must not prevent disabling its old binding.
                    boolean disabling = id != null && !input.enabled()
                        && Objects.equals(entity.getParentId(), input.parentId())
                        && Objects.equals(entity.getChannelId(), input.channelId())
                        && entity.getSourceId().equals(input.sourceId());
                    boolean managed = id != null && ZlmClient.isGatewayAlias(entity.getSourceId());
                    if (managed && (!sameChannel(entity.binding(), input) || !entity.getSourceId().equals(input.sourceId()))) {
                        return Mono.error(new BusinessException("网关同步的绑定仅可启停", 409));
                    }
                    Mono<Void> check = disabling ? Mono.empty()
                        : managed ? devices.validate(input) : validateTarget(input);
                    return check.then(Mono.defer(() -> write(id, input, entity)));
                });
            }))).cache().onErrorMap(DuplicateKeyException.class,
                error -> new BusinessException("摄像头、视频源或 NVR 通道已绑定，请刷新后核对", 409));
        });
    }

    private Mono<Void> validateTarget(VideoBinding input) {
        if (!media.sources().contains(input.sourceId())) {
            return Mono.error(new BusinessException("请选择本站已配置的视频源", 400));
        }
        return devices.validate(input);
    }

    private static boolean validId(String id) {
        return id != null && IDENTIFIER.matcher(id).matches() && !".".equals(id) && !"..".equals(id);
    }

    private static void validateRequest(String id, VideoBinding input) {
        if (!validId(input.deviceId()) || input.sourceId() == null || input.sourceId().isBlank()
            || input.sourceId().length() > 128) {
            throw new BusinessException("设备 ID 或视频源无效", 400);
        }
        if (id == null ? input.version() != 0 : (!id.equals(input.deviceId()) || input.version() <= 0)) {
            throw new BusinessException("绑定设备或版本不正确", 400);
        }
        if (input.parentId() != null || input.channelId() != null) {
            if (!validId(input.parentId()) || input.channelId() == null || !input.channelId().matches("[a-zA-Z0-9_.:-]{1,64}") || input.deviceId().equals(input.parentId())) {
                throw new BusinessException("请填写有效的 NVR 设备 ID 和通道编号", 400);
            }
        }
    }

    private Mono<VideoBindingEntity> findCurrent(String id, long version) {
        return bindings.findById(id)
            .filter(row -> row.getRevision() == version)
            .switchIfEmpty(Mono.error(VideoBindingService::conflict));
    }

    private Mono<VideoBindingView> write(String id, VideoBinding input, VideoBindingEntity entity) {
        VideoBinding previous = id == null ? null : entity.binding();
        entity.setId(input.deviceId());
        entity.setParentId(input.parentId());
        entity.setChannelId(input.channelId());
        entity.setSourceId(input.sourceId());
        entity.setEnabled(input.enabled());
        if (previous != null) {
            entity.setRevision(Math.max(System.currentTimeMillis(), input.version() + 1));
        }
        Mono<Integer> changed;
        if (id == null) {
            changed = bindings.insert(entity);
        } else {
            var update = bindings.createUpdate()
                .set(VideoBindingEntity::getRevision, entity.getRevision())
                .set(VideoBindingEntity::getSourceId, input.sourceId())
                .set(VideoBindingEntity::getEnabled, input.enabled());
            if (input.parentId() == null) {
                update.setNull(VideoBindingEntity::getParentId).setNull(VideoBindingEntity::getChannelId);
            } else {
                update.set(VideoBindingEntity::getParentId, input.parentId())
                      .set(VideoBindingEntity::getChannelId, input.channelId());
            }
            changed = update.where(VideoBindingEntity::getId, id)
                            .and(VideoBindingEntity::getRevision, input.version())
                            .execute();
        }
        return commit(changed, previous, entity.getRevision()).then(Mono.defer(() -> {
            monitor.install(entity);
            Mono<Void> idle = input.enabled() ? Mono.empty() : reportIdle(previous);
            return idle.thenReturn(monitor.view(entity));
        }));
    }

    public Mono<Void> delete(String id, long version) {
        return VideoMonitor.cameraLock(id).lock(changes.lock(findCurrent(id, version).flatMap(row -> {
            Mono<Integer> removed = bindings.createDelete()
                .where(VideoBindingEntity::getId, id)
                .and(VideoBindingEntity::getRevision, version)
                .execute();
            return commit(removed, row.binding(), Math.max(System.currentTimeMillis(), version + 1))
                .then(Mono.defer(() -> {
                    monitor.remove(id);
                    return reportIdle(row.binding());
                }));
        }))).cache();
    }

    // Stopping a proxy never resolves an existing alarm. A retired device can no longer
    // accept properties, so publication failure must not roll back an already committed unbind.
    private Mono<Void> reportIdle(VideoBinding previous) {
        if (previous == null || !previous.enabled()) {
            return Mono.empty();
        }
        return devices.report(previous, "idle", null, System.currentTimeMillis())
            .timeout(Duration.ofSeconds(3))
            .onErrorResume(error -> {
                log.warn("未能上报已停用摄像头 {} 的空闲状态", previous.deviceId());
                return Mono.empty();
            });
    }

    private Mono<Void> commit(Mono<Integer> write, VideoBinding previous, long endedAt) {
        return transactions.transactional(write.flatMap(count -> {
            if (count != 1) {
                return Mono.error(conflict());
            }
            return previous == null ? Mono.empty()
                : history.insert(VideoBindingHistoryEntity.close(previous, endedAt)).then();
        }));
    }

    private static BusinessException conflict() {
        return new BusinessException("视频绑定已变更或已删除，请刷新后重试", 409);
    }
}
