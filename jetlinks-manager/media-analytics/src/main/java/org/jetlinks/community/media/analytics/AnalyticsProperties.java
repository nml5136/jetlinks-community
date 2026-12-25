package org.jetlinks.community.media.analytics;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/** Station-owned mounts and address policy are separate from the encrypted UI registration. */
@Component
@ConfigurationProperties("media.analytics")
public class AnalyticsProperties {
    @Getter @Setter private String endpoint;
    @Getter @Setter private Space test = new Space();
    @Getter @Setter private Space live = new Space();
    @Getter @Setter private List<Relay> relays = List.of();
    @Getter @Setter private List<String> trustedEndpoints = List.of();
    @Getter @Setter private boolean privateHttps = true;
    @Getter @Setter private String registryFile = "./data/media/analytics.profile";
    @Getter @Setter private String keyFile = "./data/media/analytics.key";
    private volatile Station active;
    volatile Mono<Void> initialize = Mono.empty();
    volatile boolean unavailable;

    /** Never expose runtime credentials through configuration binding or Spring's configprops view. */
    record Station(String address, long revision, Map<String, Space> spaces) {}

    public static class Space {
        @Getter @Setter private String tokenFile;
        @Getter @Setter private String sourcesDirectory;
        @Getter @Setter private String sampleDirectory;
        @Getter @Setter private List<Camera> cameras = List.of();
        @Getter @Setter private List<Sample> samples = List.of();
        String key;
        String tenant;
        List<String> approvedRelays = List.of();
        Map<String, String> routing = Map.of();
        boolean managed;

        Space copy() {
            Space out = new Space();
            out.tokenFile = tokenFile;
            out.sourcesDirectory = sourcesDirectory;
            out.sampleDirectory = sampleDirectory;
            out.cameras = List.copyOf(cameras);
            out.samples = List.copyOf(samples);
            return out;
        }
    }

    public record Camera(String deviceId, long version, String ref) {}
    public record Sample(String ref, String name) {}
    public record Relay(String server, String rtsp) {}

    Space initial(String key) {
        return switch (key) {
            case "test" -> test;
            case "live" -> live;
            default -> throw AnalyticsAccess.invalid("未识别的分析空间");
        };
    }

    Space space(String key) {
        var original = initial(key);
        var state = active;
        return state == null ? original : state.spaces().getOrDefault(key, new Space());
    }

    void activate(Station value) {
        active = value;
    }

    String address() {
        var current = active;
        return current == null ? endpoint : current.address();
    }

    long revision() {
        var current = active;
        return current == null ? 0 : current.revision();
    }

    boolean configured(String key) {
        var cfg = space(key);
        return !unavailable && has(address()) && (has(cfg.key) || has(cfg.getTokenFile()));
    }

    static boolean has(String text) {
        return text != null && !text.isBlank();
    }
}
