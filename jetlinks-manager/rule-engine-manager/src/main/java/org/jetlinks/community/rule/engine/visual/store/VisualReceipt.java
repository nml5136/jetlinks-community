package org.jetlinks.community.rule.engine.visual.store;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Index;
import javax.persistence.Table;

/** A business action, separate from a deployment operation. Its id is the durable duplicate barrier. */
@Getter
@Setter
@Table(name = "rule_flow_receipt", indexes = {
    @Index(name = "idx_flow_receipt_time", columnList = "instanceId,updatedAt"),
    @Index(name = "idx_flow_record_time", columnList = "recordId,sourceTime")
})
public class VisualReceipt extends GenericEntity<String> {
    @Column(length = 40, nullable = false, updatable = false)
    private String instanceId;
    @Column(length = 64, nullable = false, updatable = false)
    private String nodeId;
    @Column(nullable = false, updatable = false)
    private Integer versionNo;
    @Column(length = 40, nullable = false, updatable = false)
    private String runId;
    @Column(length = 40, nullable = false, updatable = false)
    private String recordId;
    @Column(length = 40, nullable = false, updatable = false)
    private String cycleId;
    @Column(length = 64, nullable = false, updatable = false)
    private String resource;
    @Column(length = 16, nullable = false, updatable = false)
    private String action;
    @Column(length = 128, updatable = false)
    private String sourceMessage;
    @Column(nullable = false, updatable = false)
    private Long sourceTime;
    @Column(length = 16, nullable = false)
    private String status;
    @Column(nullable = false)
    private Long updatedAt;
}
