package org.jetlinks.community.media.gateway;

import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;

/** Station key kept outside the gateway database. Back it up separately from the database. */
@Component
public final class VideoProfileCipher {
    private static final String VERSION = "v1.";
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BYTES = 16;
    private static final int KEY_BYTES = 32;
    private static final int FILE_BYTES = KEY_BYTES + 32; // AES key followed by its SHA-256 checksum
    private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Path keyFile;
    private final AtomicReference<byte[]> fingerprint = new AtomicReference<>();
    private volatile boolean existingKeyRequired;

    public VideoProfileCipher() {
        this(Path.of(System.getenv().getOrDefault("JETLINKS_MEDIA_KEY_FILE", "./data/media/gateway.key")));
    }

    public VideoProfileCipher(Path file) {
        keyFile = file.toAbsolutePath().normalize();
    }

    public Mono<String> seal(String gatewayId, String provider, byte[] plaintext) {
        return execute(() -> {
            byte[] envelope = new byte[NONCE_BYTES + plaintext.length + TAG_BYTES];
            byte[] nonce = new byte[NONCE_BYTES];
            RANDOM.nextBytes(nonce);
            Cipher cipher = cipher(Cipher.ENCRYPT_MODE, gatewayId, provider, nonce);
            System.arraycopy(nonce, 0, envelope, 0, NONCE_BYTES);
            cipher.doFinal(plaintext, 0, plaintext.length, envelope, NONCE_BYTES);
            return VERSION + ENCODER.encodeToString(envelope);
        });
    }

    public Mono<byte[]> open(String gatewayId, String provider, String sealed) {
        return execute(() -> {
            if (!sealed.startsWith(VERSION)) {
                throw new GeneralSecurityException();
            }
            String encoded = sealed.substring(VERSION.length());
            byte[] envelope = Base64.getUrlDecoder().decode(encoded);
            if (envelope.length < NONCE_BYTES + TAG_BYTES || !ENCODER.encodeToString(envelope).equals(encoded)) {
                throw new GeneralSecurityException();
            }
            return cipher(Cipher.DECRYPT_MODE, gatewayId, provider, envelope)
                .doFinal(envelope, NONCE_BYTES, envelope.length - NONCE_BYTES);
        });
    }

    private static <T> Mono<T> execute(Callable<T> operation) {
        return Mono.fromCallable(operation)
                   .subscribeOn(Schedulers.boundedElastic())
                   .onErrorMap(error -> new IllegalStateException("视频网关密钥或加密配置无效，请检查站端密钥文件"));
    }

    private Cipher cipher(int mode, String gatewayId, String provider, byte[] nonce)
        throws GeneralSecurityException, IOException {
        if (gatewayId.isBlank() || provider.isBlank()) {
            throw new GeneralSecurityException();
        }
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, key(mode == Cipher.ENCRYPT_MODE), new GCMParameterSpec(TAG_BYTES * 8, nonce, 0, NONCE_BYTES));
        byte[] id = gatewayId.getBytes(StandardCharsets.UTF_8);
        cipher.updateAAD(VERSION.getBytes(StandardCharsets.US_ASCII));
        cipher.updateAAD(ByteBuffer.allocate(Integer.BYTES).putInt(id.length).array());
        cipher.updateAAD(id);
        cipher.updateAAD(provider.getBytes(StandardCharsets.UTF_8));
        return cipher;
    }

    private SecretKeySpec key(boolean create) throws IOException, GeneralSecurityException {
        if (create && !existingKeyRequired && Files.notExists(keyFile, LinkOption.NOFOLLOW_LINKS)) {
            initialize();
        }
        // An existing envelope also proves a key is expected, even when the mount is missing at startup.
        existingKeyRequired = true;
        PosixFileAttributes attrs = Files.readAttributes(keyFile, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        String mode = PosixFilePermissions.toString(attrs.permissions());
        if (!attrs.isRegularFile() || attrs.size() != FILE_BYTES || !(mode.equals("rw-------") || mode.equals("r--------"))) {
            throw new IOException();
        }
        try (var input = Files.newInputStream(keyFile, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(FILE_BYTES + 1);
            try {
                MessageDigest sha = MessageDigest.getInstance("SHA-256");
                sha.update(bytes, 0, KEY_BYTES);
                byte[] checksum = sha.digest();
                if (bytes.length != FILE_BYTES
                    || !MessageDigest.isEqual(checksum, Arrays.copyOfRange(bytes, KEY_BYTES, FILE_BYTES))) {
                    throw new GeneralSecurityException();
                }
                // Refuse a key swap or deletion after the station has used its key.
                byte[] previous = fingerprint.compareAndExchange(null, checksum);
                if (previous != null && !MessageDigest.isEqual(previous, checksum)) {
                    throw new GeneralSecurityException();
                }
                return new SecretKeySpec(bytes, 0, KEY_BYTES, "AES");
            } finally {
                Arrays.fill(bytes, (byte) 0);
            }
        }
    }

    private void initialize() throws IOException, GeneralSecurityException {
        Path directory = keyFile.getParent();
        Files.createDirectories(directory, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        Path staging = Files.createTempFile(directory, ".gateway-", ".key",
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        byte[] bytes = new byte[FILE_BYTES];
        try {
            RANDOM.nextBytes(bytes);
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(bytes, 0, KEY_BYTES);
            sha.digest(bytes, KEY_BYTES, FILE_BYTES - KEY_BYTES);
            Files.write(staging, bytes, StandardOpenOption.WRITE, StandardOpenOption.SYNC, LinkOption.NOFOLLOW_LINKS);
            // Publish only complete files. A concurrent initializer cannot replace the winner.
            try {
                Files.createLink(keyFile, staging);
            } catch (FileAlreadyExistsException concurrent) {
                // All callers validate and read the same published file.
            }
        } finally {
            Arrays.fill(bytes, (byte) 0);
            Files.deleteIfExists(staging);
        }
    }
}
