package org.jetlinks.community.media.analytics;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * The station operator owns one V4 endpoint, with separate credentials and source
 * registries for the two namespaces. Nothing in this object is a browser DTO.
 */
@Getter
@Setter
@Component
@ConfigurationProperties("media.analytics")
public class AnalyticsProperties {
    private String endpoint;
    private Space test = new Space();
    private Space live = new Space();
    private List<Relay> relays = List.of();

    @Getter
    @Setter
    public static class Space {
        private String tokenFile;
        /** Optional mounted $AIS_HOME/sources/<tenant>. */
        private String sourcesDirectory;
        /** Optional test-only media import directory on the GPU host. */
        private String sampleDirectory;
        private List<Camera> cameras = List.of();
        private List<Sample> samples = List.of();
    }

    /** Existing GPU-side sources must pin the JetLinks binding revision. */
    public record Camera(String deviceId, long version, String ref) {}
    public record Sample(String ref, String name) {}
    /** Exact media server identity to a station-controlled GPU-visible origin. */
    public record Relay(String server, String rtsp) {}

    Space space(String key) {
        return switch (key) {
            case "test" -> test;
            case "live" -> live;
            default -> throw AnalyticsAccess.invalid("未识别的分析空间");
        };
    }

    boolean configured(String key) {
        return has(endpoint) && has(space(key).getTokenFile());
    }

    static boolean has(String text) {
        return text != null && !text.isBlank();
    }
}
