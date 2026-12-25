package org.jetlinks.community.media.entity;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;
import org.jetlinks.community.media.VideoBinding;
import org.jetlinks.community.media.PullMode;

import javax.persistence.Column;
import javax.persistence.Index;
import javax.persistence.Table;

/**
 * The primary key is the platform camera ID. The optional channel belongs to exactly one NVR.
 * Only the last confirmed signal is durable, so restarting a monitor cannot clear a loss alarm.
 */
@Getter
@Setter
@Table(name = "media_video_binding", indexes = {
    @Index(name = "uk_media_source", columnList = "source_id", unique = true),
    @Index(name = "uk_media_channel", columnList = "parent_id,channel_id", unique = true)
})
public class VideoBindingEntity extends GenericEntity<String> {
    @Column(length = 64)
    private String parentId;

    @Column(length = 64)
    private String channelId;

    @Column(length = 128, nullable = false)
    private String sourceId;

    @Column(nullable = false)
    private Boolean enabled;

    // Nullable for existing databases. An unset policy always means on-demand.
    @Column(length = 16)
    private String pullMode;

    public PullMode mode() {
        return pullMode == null ? PullMode.onDemand : PullMode.valueOf(pullMode);
    }

    @Column(nullable = false)
    private Long revision;

    @Column(length = 16, nullable = false)
    private String signal = "unknown";

    @Column(nullable = false)
    private Long signalTime = 0L;

    public VideoBinding binding() {
        return new VideoBinding(getId(), parentId, channelId, sourceId, enabled, revision);
    }
}
