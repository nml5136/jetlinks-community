package org.jetlinks.community.collector.opcua;

import org.eclipse.milo.opcua.sdk.client.OpcUaClientConfigBuilder;
import org.eclipse.milo.opcua.sdk.client.identity.UsernameProvider;
import org.eclipse.milo.opcua.stack.core.security.DefaultClientCertificateValidator;
import org.eclipse.milo.opcua.stack.core.security.MemoryCertificateQuarantine;
import org.eclipse.milo.opcua.stack.core.security.MemoryTrustListManager;
import org.eclipse.milo.opcua.stack.core.types.enumerated.UserTokenType;
import org.eclipse.milo.opcua.stack.core.util.validation.ValidationCheck;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

/** A profile is bound to one endpoint. No path, username or secret is accepted from a channel payload. */
final class OpcUaIdentity {
    private final Map<String, String> environment;
    private final String prefix;

    OpcUaIdentity(OpcUaChannel channel, Map<String, String> environment) {
        this.environment = environment;
        prefix = "JETLINKS_OPCUA_" + channel.profile() + "_";
        if (!channel.endpointUrl().equals(required("ENDPOINT"))) {
            throw new IllegalArgumentException("凭据别名未授权此 OPC UA 端点");
        }
    }

    private String required(String key) {
        String value = environment.get(prefix + key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("站端 OPC UA 配置缺少 " + key);
        }
        return value;
    }

    UserTokenType token() {
        return environment.containsKey(prefix + "USERNAME") ? UserTokenType.UserName : UserTokenType.Anonymous;
    }

    void configure(OpcUaClientConfigBuilder builder) throws Exception {
        KeyStore keys = KeyStore.getInstance("PKCS12");
        char[] password = required("KEYSTORE_PASSWORD").toCharArray();
        try (var input = Files.newInputStream(Path.of(required("KEYSTORE")))) {
            keys.load(input, password);
            var aliases = Collections.list(keys.aliases());
            if (aliases.size() != 1 || !keys.isKeyEntry(aliases.get(0))) {
                throw new IllegalArgumentException("客户端 PKCS12 必须仅包含一个私钥条目");
            }
            String alias = aliases.get(0);
            var key = (PrivateKey) keys.getKey(alias, password);
            var chain = Arrays.stream(keys.getCertificateChain(alias)).map(X509Certificate.class::cast)
                              .toArray(X509Certificate[]::new);
            chain[0].checkValidity();
            String applicationUri = chain[0].getSubjectAlternativeNames().stream()
                .filter(san -> Integer.valueOf(6).equals(san.get(0)))
                .map(san -> (String) san.get(1)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("客户端证书缺少应用 URI"));
            builder.setApplicationUri(applicationUri)
                   .setCertificateIdentity(new KeyPair(chain[0].getPublicKey(), key), chain);
        } finally {
            Arrays.fill(password, '\0');
        }
        MemoryTrustListManager trust = new MemoryTrustListManager();
        try (var input = Files.newInputStream(Path.of(required("SERVER_CERT")))) {
            var certificate = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
            certificate.checkValidity();
            trust.addTrustedCertificate(certificate);
        }
        var checks = Set.of(ValidationCheck.HOSTNAME, ValidationCheck.APPLICATION_URI, ValidationCheck.VALIDITY,
                            ValidationCheck.KEY_USAGE_END_ENTITY, ValidationCheck.EXTENDED_KEY_USAGE_END_ENTITY);
        builder.setCertificateValidator(new DefaultClientCertificateValidator(trust, checks,
            new MemoryCertificateQuarantine(8)));
        if (token() == UserTokenType.UserName) {
            builder.setIdentityProvider(new UsernameProvider(required("USERNAME"), required("PASSWORD")));
        }
    }
}
