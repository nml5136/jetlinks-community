package org.jetlinks.community.collector;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.ezorm.rdb.exception.DuplicateKeyException;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.exception.NotFoundException;
import org.jetlinks.community.collector.device.CollectorDeviceAdapter;
import org.jetlinks.community.collector.entity.CollectorChannelEntity;
import org.jetlinks.community.collector.entity.CollectorMappingEntity;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.lock.ReactiveLock;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.List;

/** Persists one complete point table and hands it to the station only after commit. */
@Service
@RequiredArgsConstructor
@Slf4j
public class CollectorChannelService {
    static final String LEGACY_PROVIDER = "MODBUS_TCP";

    private final ReactiveRepository<CollectorChannelEntity, String> channels;
    private final ReactiveRepository<CollectorMappingEntity, String> mappings;
    private final TransactionalOperator transactions;
    private final ObjectMapper mapper;
    private final CollectorRegistry drivers;
    private final CollectorDeviceAdapter devices;
    private final CollectorRuntime runtime;

    // Serializes the initial restore and post-commit swaps. Does not cover network I/O or polling.
    private final ReactiveLock changes = ReactiveLockHolder.getLock("modbus:configuration");
    private final Disposable.Swap loading = Disposables.swap();

    @EventListener(ApplicationReadyEvent.class)
    public void restore() {
        loading.update(changes.lock(Mono.defer(() -> channels.createQuery().fetch()
            .doOnNext(entity -> {
                try {
                    ChannelConfig config = decode(entity);
                    CollectorConfigurationValidator.validate(config);
                    drivers.validate(config);
                    runtime.install(config);
                } catch (RuntimeException error) {
                    log.error("无法恢复采集通道 {}", entity.getId(), error);
                }
            }).then()))
            .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
            .subscribe(ignored -> {}, error -> log.error("无法加载采集通道", error)));
    }

    @PreDestroy
    void stopLoading() {
        loading.dispose();
    }

    public Flux<ObjectNode> list() {
        return channels.createQuery().orderBy(SortOrder.asc(CollectorChannelEntity::getId)).fetch().map(this::stored);
    }

    public Mono<ChannelConfig> save(String id, ChannelConfig input) {
        return Mono.defer(() -> {
            boolean create = id == null;
            if (create ? input.version() != 0 : !id.equals(input.id()) || input.version() <= 0) {
                return Mono.error(new BusinessException("通道 ID 或版本不正确", 400));
            }
            drivers.validate(input);
            List<CollectorMappingEntity> bindings = CollectorConfigurationValidator.validate(input);
            ChannelConfig next = input.withVersion(Math.max(System.currentTimeMillis(), input.version() + 1));
            CollectorChannelEntity entity = encode(next);
            Mono<Void> write = Mono.defer(() -> {
                Mono<Integer> updated = create ? channels.insert(entity) : channels.createUpdate()
                    .set(CollectorChannelEntity::getRevision, next.version())
                    .set(CollectorChannelEntity::getConfiguration, entity.getConfiguration())
                    .where(CollectorChannelEntity::getId, id)
                    .and(CollectorChannelEntity::getRevision, input.version())
                    .execute();
                return updated.flatMap(this::requireChanged)
                              .then(deleteMappings(next.id()))
                              .thenMany(Flux.fromIterable(bindings).buffer(200).concatMap(mappings::insert))
                              .then();
            });
            return validateBindings(input, create)
                          // H2 binds a CLOB via a blocking reader. Keep the transaction off the HTTP event loop.
                          .then(changes.lock(transactions.transactional(write).subscribeOn(Schedulers.boundedElastic())
                              .then(Mono.fromRunnable(() -> runtime.install(next)))))
                          .thenReturn(next)
                          .onErrorMap(DuplicateKeyException.class,
                                      error -> new BusinessException("通道 ID 已存在或设备属性已映射到其他通道", 409));
        });
    }

    // A device may have been deactivated since the last poll. Stopping that channel must still work.
    private Mono<Void> validateBindings(ChannelConfig input, boolean create) {
        if (create) {
            return devices.validate(input);
        }
        return channels.findById(input.id())
            .switchIfEmpty(Mono.error(() -> new BusinessException("通道已删除，请刷新后重试", 409)))
            .flatMap(entity -> {
                if (entity.getRevision() != input.version()) {
                    return Mono.error(new BusinessException("通道已变更，请刷新后重试", 409));
                }
                if (!input.provider().equals(stored(entity).path("provider").asText())) {
                    return Mono.error(new BusinessException("已保存的通道不能更换驱动", 400));
                }
                return !input.enabled() && decode(entity).collectors().equals(input.collectors())
                    ? Mono.empty() : devices.validate(input);
            });
    }

    private Mono<CollectorChannelEntity> find(String id, String provider) {
        return channels.findById(id)
            .filter(entity -> provider == null || provider.equals(stored(entity).path("provider").asText()))
            .switchIfEmpty(Mono.error(() -> new NotFoundException("通道不存在")));
    }

    public Mono<Void> delete(String id, long version, String provider) {
        Mono<Void> write = channels.createDelete()
            .where(CollectorChannelEntity::getId, id)
            .and(CollectorChannelEntity::getRevision, version)
            .execute()
            .flatMap(this::requireChanged)
            .then(deleteMappings(id));
        return changes.lock(transactions.transactional(find(id, provider).then(write))
                                        .then(Mono.fromRunnable(() -> runtime.remove(id))));
    }

    private Mono<Void> requireChanged(int count) {
        return count == 1 ? Mono.empty() : Mono.error(new BusinessException("通道已变更或删除，请刷新后重试", 409));
    }

    private Mono<Void> deleteMappings(String id) {
        return mappings.createDelete().where(CollectorMappingEntity::getChannelId, id).execute().then();
    }

    public Flux<CollectorDiagnostic> trial(String id, String collector, List<String> points, String provider) {
        return find(id, provider)
                       .map(this::decode)
                       .flatMapMany(config -> runtime.trial(config, collector, points));
    }

    private CollectorChannelEntity encode(ChannelConfig config) {
        CollectorChannelEntity entity = new CollectorChannelEntity();
        entity.setId(config.id());
        entity.setRevision(config.version());
        try {
            entity.setConfiguration(mapper.writeValueAsString(drivers.view(config)));
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("无法保存采集配置", e);
        }
        return entity;
    }

    private ChannelConfig decode(CollectorChannelEntity entity) {
        return drivers.parse(stored(entity), null);
    }

    // Older Modbus snapshots have no discriminator. Other IDs are never silently reinterpreted.
    // Listing and deleting remain available when a driver jar has been removed.
    private ObjectNode stored(CollectorChannelEntity entity) {
        try {
            ObjectNode payload = mapper.readerFor(ObjectNode.class)
                                       .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                                       .readValue(entity.getConfiguration());
            if (!payload.has("provider")) {
                payload.put("provider", LEGACY_PROVIDER);
            }
            return payload;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("无法解析采集配置 " + entity.getId(), e);
        }
    }
}
