package org.jetlinks.community.collector.entity;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Index;
import javax.persistence.Table;

/** A device property may have only one collector source, even across concurrent channel edits. */
@Getter
@Setter
@Table(name = "modbus_mapping", indexes = {
    @Index(name = "idx_modbus_mapping_channel", columnList = "channel_id"),
    @Index(name = "uk_modbus_mapping", columnList = "device_id,property_id", unique = true)
})
public class CollectorMappingEntity extends GenericEntity<String> {

    @Column(length = 64, nullable = false)
    private String channelId;

    @Column(length = 64, nullable = false)
    private String deviceId;

    @Column(length = 64, nullable = false)
    private String propertyId;
}
