package org.jetlinks.community.collector.entity;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.ezorm.rdb.mapping.annotation.ColumnType;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Table;
import java.sql.JDBCType;

/** The point table is replaced atomically. Revision is used for conditional updates and deletes. */
@Getter
@Setter
@Table(name = "modbus_channel")
public class CollectorChannelEntity extends GenericEntity<String> {

    @Column(nullable = false)
    private Long revision;

    @Column(nullable = false)
    @ColumnType(jdbcType = JDBCType.CLOB, javaType = String.class)
    private String configuration;
}
