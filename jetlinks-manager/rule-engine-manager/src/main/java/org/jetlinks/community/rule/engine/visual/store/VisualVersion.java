package org.jetlinks.community.rule.engine.visual.store;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.ezorm.rdb.mapping.annotation.ColumnType;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Index;
import javax.persistence.Table;
import java.sql.JDBCType;

/** The frozen graph and its source revision cannot be overwritten by an approval or a rollback. */
@Getter
@Setter
@Table(name = "rule_flow_version", indexes = @Index(name = "uidx_flow_version", columnList = "instanceId,versionNo", unique = true))
public class VisualVersion extends GenericEntity<String> {
    @Column(length = 40, nullable = false, updatable = false)
    private String instanceId;

    @Column(nullable = false, updatable = false)
    private Integer versionNo;

    @Column(nullable = false, updatable = false)
    private Integer baseVersion;

    @Column(nullable = false, updatable = false)
    private Integer sourceVersion;

    @Column(length = 40, nullable = false, updatable = false)
    private String rev;

    @Column(length = 64, nullable = false, updatable = false)
    private String authorId;

    @Column(length = 64, nullable = false, updatable = false)
    private String submitterId;

    @Column(nullable = false, updatable = false)
    private Long submittedAt;

    @Column(length = 512, updatable = false)
    private String reason;

    @Column(nullable = false, updatable = false)
    @ColumnType(jdbcType = JDBCType.LONGVARCHAR)
    private String content;

    @Column(nullable = false, updatable = false)
    @ColumnType(jdbcType = JDBCType.LONGVARCHAR)
    private String capabilities;

    @Column(length = 16, nullable = false)
    private String reviewState;

    @Column(length = 64)
    private String reviewerId;

    @Column
    private Long reviewedAt;

    @Column(length = 512)
    private String reviewComment;

    @Column
    private Long publishedAt;
}
