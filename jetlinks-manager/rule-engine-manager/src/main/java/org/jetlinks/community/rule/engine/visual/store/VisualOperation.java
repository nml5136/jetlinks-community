package org.jetlinks.community.rule.engine.visual.store;

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Index;
import javax.persistence.Table;

@Getter
@Setter
@Table(name = "rule_flow_operation", indexes = {
    @Index(name = "uidx_flow_request", columnList = "instanceId,actorId,requestId", unique = true),
    @Index(name = "idx_flow_phase", columnList = "phase,updatedAt")
})
public class VisualOperation extends GenericEntity<String> {
    @Column(length = 40, nullable = false)
    private String instanceId;

    @Column(length = 64, nullable = false)
    private String actorId;

    @Column(length = 64, nullable = false)
    private String requestId;

    @Column(length = 16, nullable = false)
    private String action;

    @Column(length = 40, nullable = false)
    private String controlRev;

    /** A stop accepted during this operation is resolved by the same scheduler owner. */
    @Column(length = 40)
    private String stopId;

    /** Preserve the request for idempotency when a simultaneous publication committed first. */
    @JsonIgnore
    @Column(length = 40)
    private String requestedControlRev;

    @JsonIgnore
    @Column
    private Integer requestedVersion;

    @Column(nullable = false)
    private Integer previousVersion;

    @Column(nullable = false)
    private Integer targetVersion;

    @Column(length = 16, nullable = false)
    private String phase;

    @Column(length = 128)
    private String message;

    @Column(nullable = false)
    private Long updatedAt;
}
