package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.security.ProfileCipher;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** A single station has one control endpoint and two optional, separately authorized identities. */
@Component
final class StationProfileStore {
    private static final String ID = "video-analytics";
    private static final String TYPE = "station-v1";
    private static final int LIMIT = 512 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path file;
    private final ProfileCipher cipher;
    private volatile String loaded;

    record Account(String tenant, String key, boolean mounted, List<String> origins, Map<String, String> links) {
        @Override public String toString() { return "Account[redacted]"; }
    }

    record Profile(String endpoint, long revision, Map<String, Account> accounts) {
        @Override public String toString() { return "Profile[revision=" + revision + "]"; }
    }

    StationProfileStore(AnalyticsProperties properties) {
        file = Path.of(properties.getRegistryFile()).toAbsolutePath().normalize();
        cipher = new ProfileCipher(Path.of(properties.getKeyFile()));
    }

    private String read() throws Exception {
        if (Files.notExists(file, LinkOption.NOFOLLOW_LINKS)) return null;
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > LIMIT) {
            throw new IllegalStateException();
        }
        return Files.readString(file);
    }

    Mono<Profile> load() {
        return Mono.fromCallable(this::read).subscribeOn(Schedulers.boundedElastic())
            .flatMap(sealed -> cipher.open(ID, TYPE, sealed)
                .flatMap(bytes -> Mono.fromCallable(() -> {
                    try {
                        var profile = JSON.readValue(bytes, Profile.class);
                        loaded = sealed;
                        return profile;
                    } finally {
                        Arrays.fill(bytes, (byte) 0);
                    }
                })));
    }

    Mono<Void> save(Profile profile) {
        return Mono.fromCallable(() -> JSON.writeValueAsBytes(profile))
            .flatMap(bytes -> cipher.seal(ID, TYPE, bytes).doFinally(signal -> Arrays.fill(bytes, (byte) 0)))
            .flatMap(sealed -> Mono.<Void>fromCallable(() -> {
                if (sealed.length() > LIMIT) throw AnalyticsAccess.invalid("接入配置过大");
                Files.createDirectories(file.getParent(), PosixFilePermissions.asFileAttribute(
                    PosixFilePermissions.fromString("rwx------")));
                var lock = file.resolveSibling(file.getFileName() + ".lock");
                try (var out = FileChannel.open(lock, StandardOpenOption.WRITE, StandardOpenOption.CREATE,
                     LinkOption.NOFOLLOW_LINKS); var ignored = out.lock()) {
                    if (!java.util.Objects.equals(loaded, read())) {
                        throw new BusinessException("接入配置已被其他实例更改，请先核对站端部署", 409);
                    }
                    var tmp = Files.createTempFile(file.getParent(), ".station-", ".tmp",
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                    try {
                        Files.writeString(tmp, sealed, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
                        Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                        loaded = sealed;
                    } finally {
                        Files.deleteIfExists(tmp);
                    }
                }
                return null;
            }).subscribeOn(Schedulers.boundedElastic()))
            .onErrorMap(e -> !(e instanceof BusinessException),
                e -> new BusinessException("无法安全保存接入配置，请检查站端密钥和存储目录", 503));
    }
}
