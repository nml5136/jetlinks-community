package org.jetlinks.community.media;

/** The latest station probe, independent of both the platform session and the viewer count. */
public record VideoBindingView(String deviceId, String parentId, String channelId, String sourceId,
                               boolean enabled, long version, String state, String detail, long checkedAt) {
    static VideoBindingView of(VideoBinding binding, String state, String detail, long time) {
        return new VideoBindingView(binding.deviceId(), binding.parentId(), binding.channelId(),
                                    binding.sourceId(), binding.enabled(), binding.version(), state, detail, time);
    }
}
