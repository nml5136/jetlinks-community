package org.jetlinks.community.media;

/** The latest station probe, independent of both the platform session and the viewer count. */
public record VideoBindingView(String deviceId, String deviceName, String parentId, String channelId, String sourceId,
                               boolean enabled, long version, String state, String detail, long checkedAt,
                               PullMode pullMode, boolean keepAlive) {
    static VideoBindingView of(VideoBinding binding, String state, String detail, long time) {
        return new VideoBindingView(binding.deviceId(), null, binding.parentId(), binding.channelId(),
                                    binding.sourceId(), binding.enabled(), binding.version(), state, detail, time,
                                    PullMode.onDemand, false);
    }

    VideoBindingView withDeviceName(String name) {
        return new VideoBindingView(deviceId, name, parentId, channelId, sourceId, enabled, version, state, detail,
                                    checkedAt, pullMode, keepAlive);
    }

    VideoBindingView withPolicy(PullMode mode, boolean warm) {
        return new VideoBindingView(deviceId, deviceName, parentId, channelId, sourceId, enabled, version, state, detail,
                                    checkedAt, mode, warm);
    }
}
