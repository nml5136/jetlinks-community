package org.jetlinks.community.media;

/**
 * A reference to one activated JetLinks camera. Only the station knows the URL behind sourceId.
 * parentId and channelId are both absent on a directly connected camera.
 */
public record VideoBinding(String deviceId, String parentId, String channelId,
                           String sourceId, boolean enabled, long version) {
}
