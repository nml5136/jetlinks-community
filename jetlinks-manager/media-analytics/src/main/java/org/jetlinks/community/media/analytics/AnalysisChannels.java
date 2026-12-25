package org.jetlinks.community.media.analytics;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Host-provided access to the station's authorized media directory. This module
 * knows neither camera credentials nor the implementation of the gateway.
 */
public interface AnalysisChannels {
    record Channel(String deviceId, String sourceId, long version, boolean enabled) {}
    record Route(String server, String app, String stream) {}

    Flux<Channel> list();

    Mono<Route> streamRoute(String sourceId);

    /** Refresh a finite lease for this exact binding, optionally waiting for initial playback. */
    Mono<Void> retain(String deviceId, long version, boolean waitForStream);
}
