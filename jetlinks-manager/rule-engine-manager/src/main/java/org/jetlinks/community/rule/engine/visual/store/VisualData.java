package org.jetlinks.community.rule.engine.visual.store;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Table;

/** Dedicated, flow-scoped RDB rows. Graphs cannot address arbitrary application tables. */
@Getter
@Setter
@Table(name = "rule_flow_data")
public class VisualData extends GenericEntity<String> {
    @Column(length = 40, nullable = false, updatable = false)
    private String instanceId;
    @Column(length = 128, nullable = false, updatable = false)
    private String dataKey;
    @Column(length = 4096, nullable = false)
    private String content;
    @Column(nullable = false)
    private Long updatedAt;
}
