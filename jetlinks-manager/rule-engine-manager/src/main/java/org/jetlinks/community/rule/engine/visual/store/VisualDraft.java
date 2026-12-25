package org.jetlinks.community.rule.engine.visual.store;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.ezorm.rdb.mapping.annotation.ColumnType;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Table;
import java.sql.JDBCType;

/** Editing and deployment use separate compare-and-set tokens. The id is the managed instance id. */
@Getter
@Setter
@Table(name = "rule_flow_draft")
public class VisualDraft extends GenericEntity<String> {
    @Column(length = 40, nullable = false)
    private String rev;

    @Column(length = 40, nullable = false)
    private String controlRev;

    @Column(length = 40, nullable = false)
    private String publishedRev;

    @Column(nullable = false)
    private Integer baseVersion;

    @Column(nullable = false)
    private Integer lastVersion;

    @Column(length = 64, nullable = false)
    private String editorId;

    @Column(nullable = false)
    private Long editedAt;

    @Column(length = 64, nullable = false)
    private String pending;

    @Column(nullable = false)
    @ColumnType(jdbcType = JDBCType.LONGVARCHAR)
    private String content;
}
