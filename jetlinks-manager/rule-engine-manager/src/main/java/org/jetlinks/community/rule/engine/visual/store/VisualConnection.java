package org.jetlinks.community.rule.engine.visual.store;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Table;

/** Immutable operator-approved destinations. A new target gets a new ID and requires a fresh review. */
@Getter
@Setter
@Table(name = "rule_flow_connection")
public class VisualConnection extends GenericEntity<String> {
    @Column(length = 24, nullable = false)
    private String kind;
    @Column(length = 64, nullable = false)
    private String name;
    @Column(length = 254, nullable = false)
    private String host;
    @Column(nullable = false)
    private Integer port;
    @Column(nullable = false)
    private Boolean tls;
    @Column(length = 128)
    private String databaseName;
    @Column(length = 128)
    private String targetTable;
    @Column(length = 3072)
    private String sealed;
    @Column(length = 64, nullable = false)
    private String creatorId;
    @Column(nullable = false)
    private Long createTime;
}
