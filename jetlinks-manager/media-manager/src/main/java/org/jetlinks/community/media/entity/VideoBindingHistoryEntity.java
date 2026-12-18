package org.jetlinks.community.media.entity;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;
import org.hswebframework.web.id.IDGenerator;
import org.jetlinks.community.media.VideoBinding;

import javax.persistence.Column;
import javax.persistence.Index;
import javax.persistence.Table;

/** Closed intervals [revision, endedAt) for looking up a camera at the original event time. */
@Getter
@Setter
@Table(name = "media_video_binding_history", indexes = {
    @Index(name = "uk_media_history", columnList = "device_id,revision", unique = true)
})
public class VideoBindingHistoryEntity extends GenericEntity<String> {
    @Column(length = 64, nullable = false)
    private String deviceId;
    @Column(length = 64)
    private String parentId;
    @Column(length = 64)
    private String channelId;
    @Column(length = 128, nullable = false)
    private String sourceId;
    @Column(nullable = false)
    private Boolean enabled;
    @Column(nullable = false)
    private Long revision;
    @Column(nullable = false)
    private Long endedAt;

    public static VideoBindingHistoryEntity close(VideoBinding binding, long end) {
        var row = new VideoBindingHistoryEntity();
        row.setId(IDGenerator.RANDOM.generate());
        row.setDeviceId(binding.deviceId());
        row.setParentId(binding.parentId());
        row.setChannelId(binding.channelId());
        row.setSourceId(binding.sourceId());
        row.setEnabled(binding.enabled());
        row.setRevision(binding.version());
        row.setEndedAt(end);
        return row;
    }

    public VideoBinding binding() {
        return new VideoBinding(deviceId, parentId, channelId, sourceId, enabled, revision);
    }
}
