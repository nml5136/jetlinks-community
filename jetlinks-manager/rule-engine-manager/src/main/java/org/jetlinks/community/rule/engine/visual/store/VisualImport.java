package org.jetlinks.community.rule.engine.visual.store;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Table;

/** Idempotency receipt for a successful import. Never store unvalidated input here. */
@Getter
@Setter
@Table(name = "rule_flow_import")
public class VisualImport extends GenericEntity<String> {
    @Column(length = 64, nullable = false, updatable = false)
    private String actorId;
    @Column(length = 64, nullable = false, updatable = false)
    private String fingerprint;
    @Column(length = 40, nullable = false, updatable = false)
    private String instanceId;
    @Column(length = 40, nullable = false, updatable = false)
    private String rev;
    @Column(length = 40, nullable = false, updatable = false)
    private String controlRev;
    @Column(nullable = false, updatable = false)
    private Long createdAt;
}
