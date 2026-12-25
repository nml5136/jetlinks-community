package org.jetlinks.community.media.gateway;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.gateway.DeviceGatewayManager;
import org.jetlinks.community.gateway.supports.DeviceGatewayProperties;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.jetlinks.community.media.gateway.VideoGatewaySettings.Profile;
import org.jetlinks.community.media.gateway.VideoGatewayStore.Row;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.UUID;

import static org.jetlinks.community.media.gateway.VideoGatewaySettings.*;

/** One encrypted snapshot on the native gateway. Only the video provider and the editor open it. */
@Service
@RequiredArgsConstructor
public class VideoGatewayProfiles {
    // Write-only HTTP fields must be retained inside the authenticated envelope, never in an API response.
    private static final ObjectMapper STORAGE = JsonMapper.builder().disable(MapperFeature.USE_ANNOTATIONS)
        .visibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.NONE)
        .visibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY).build();
    private static final ObjectMapper HTTP = new ObjectMapper();

    private final VideoGatewayStore store;
    private final VideoProfileCipher cipher;
    private final DeviceGatewayManager manager;

    Flux<Row> list() {
        return store.list();
    }

    private Mono<Row> find(String id) {
        return store.find(id).filter(row -> GB.equals(row.provider()) || ONVIF.equals(row.provider()))
            .switchIfEmpty(Mono.error(() -> new BusinessException("未找到视频接入网关", 404)));
    }

    Mono<Profile> read(String id) {
        return find(id).flatMap(this::read);
    }

    Mono<Profile> read(Row row) {
        // Gateways created before the page editor was installed have no encrypted profile yet.
        Mono<Profile> loaded = row.sealed() == null ? Mono.fromSupplier(Profile::new)
            : open(row.id(), row.provider(), row.sealed());
        return loaded.map(profile -> {
            profile.setId(row.id());
            profile.setProvider(row.provider());
            profile.setName(row.name());
            profile.setDescription(row.description());
            profile.setVersion(version(row));
            return profile;
        });
    }

    /** During the native pre-update event the incoming properties are newer than the database. */
    Mono<Profile> runtime(DeviceGatewayProperties properties, String provider) {
        Object value = properties.getConfiguration() == null ? null
            : properties.getConfiguration().get(VideoGatewayStore.KEY);
        if (!(value instanceof String sealed) || !provider.equals(properties.getProvider())) {
            return Mono.error(new BusinessException("请在视频接入的站端网关中保存接入参数后再启动", 409));
        }
        return open(properties.getId(), provider, sealed).doOnNext(profile -> profile.prepare(null));
    }

    private Mono<Profile> open(String id, String provider, String sealed) {
        return cipher.open(id, provider, sealed).map(bytes -> {
            try {
                return STORAGE.readValue(bytes, Profile.class);
            } catch (IOException invalid) {
                throw new IllegalArgumentException();
            } finally {
                Arrays.fill(bytes, (byte) 0);
            }
        }).onErrorMap(error -> new BusinessException("视频配置无法解密，请检查站端密钥和网关配置", 409));
    }

    private Mono<Row> encode(Profile profile, boolean enabled) {
        return Mono.fromCallable(() -> STORAGE.writeValueAsBytes(profile))
            .flatMap(bytes -> cipher.seal(profile.getId(), profile.getProvider(), bytes)
                .doFinally(signal -> Arrays.fill(bytes, (byte) 0)))
            .onErrorMap(error -> new BusinessException("无法加密视频配置，请检查站端密钥文件", 500))
            .map(sealed -> new Row(profile.getId(), profile.getName(), profile.getProvider(),
                                   profile.getDescription(), sealed, enabled));
    }

    // Materialize a public projection before the result reaches response wrappers or audit interceptors.
    static JsonNode view(Profile profile) {
        return HTTP.valueToTree(profile);
    }

    Mono<JsonNode> create(Profile input) {
        return Mono.defer(() -> {
            input.prepare(null);
            return ReactiveLockHolder.getLock("media:profile:" + input.getId()).lock(
                store.find(input.getId()).hasElement().flatMap(present -> {
                    if (present) {
                        return Mono.error(new BusinessException("网关 ID 已存在", 409));
                    }
                    return encode(input, false).flatMap(row -> store.insert(row)
                        .then(Mono.fromSupplier(() -> saved(input, row))));
                })).cache();
        });
    }

    Mono<JsonNode> update(String id, Profile input) {
        return ReactiveLockHolder.getLock("media:profile:" + id).lock(Mono.defer(() -> find(id)
            .flatMap(row -> {
                if (!id.equals(input.getId()) || !row.provider().equals(input.getProvider())) {
                    return Mono.error(new BusinessException("不能更改网关 ID 或接入方式", 400));
                }
                if (!version(row).equals(input.getVersion())) {
                    return Mono.error(new BusinessException("网关配置已变更，请重新打开后修改", 409));
                }
                return read(row).flatMap(previous -> {
                    input.prepare(previous);
                    return encode(input, row.enabled());
                }).flatMap(next -> store.update(next)
                    .then(Mono.defer(() -> apply(row)))
                    .then(Mono.fromSupplier(() -> saved(input, next))));
            }))).cache();
    }

    private static JsonNode saved(Profile profile, Row row) {
        profile.setVersion(version(row));
        return view(profile);
    }

    private static String version(Row row) {
        String key = row.id() + "\0" + row.provider() + "\0" + row.name() + "\0"
            + (StringUtils.hasLength(row.description()) ? row.description() : "") + "\0" + row.sealed();
        return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private Mono<Void> apply(Row old) {
        if (!old.enabled()) {
            // Also evict an instance previously cached for a paused gateway.
            return manager.shutdown(old.id());
        }
        return manager.reload(old.id()).onErrorResume(error -> {
            if (old.sealed() == null) {
                return Mono.error(new BusinessException("配置已保存，启动失败，请检查监听地址和端口", 409));
            }
            // The DB write has committed. A failed bind must not leave a formerly healthy gateway stopped.
            return store.update(old).then(Mono.defer(() -> manager.shutdown(old.id())))
                .then(Mono.defer(() -> manager.reload(old.id())))
                .onErrorMap(failed -> new BusinessException("网关重新加载与恢复失败，请核对保存结果及运行状态", 500))
                .then(Mono.error(new BusinessException("网关启动失败，已恢复原配置，请检查监听地址和端口", 409)));
        });
    }

    Mono<Void> delete(String id) {
        return ReactiveLockHolder.getLock("media:profile:" + id).lock(
            Mono.defer(() -> find(id).flatMap(row -> store.delete(id)))
                .then(Mono.defer(() -> manager.shutdown(id)))).cache();
    }
}
