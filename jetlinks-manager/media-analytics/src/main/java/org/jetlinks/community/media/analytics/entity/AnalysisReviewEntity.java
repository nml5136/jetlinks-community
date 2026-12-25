package org.jetlinks.community.media.analytics.entity;

import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.api.crud.entity.GenericEntity;

import javax.persistence.Column;
import javax.persistence.Index;
import javax.persistence.Table;

/** Append-only human decisions. The V4 original event and VLM jobs are never modified. */
@Getter
@Setter
@Table(name = "media_analysis_review", indexes = {
    @Index(name = "idx_analysis_event", columnList = "space,graph_id,event_id,created_at")
})
public class AnalysisReviewEntity extends GenericEntity<String> {
    @Column(length = 8, nullable = false)
    private String space;
    @Column(length = 64, nullable = false)
    private String graphId;
    @Column(length = 64, nullable = false)
    private String eventId;
    @Column(length = 20, nullable = false)
    private String verdict;
    @Column(length = 512, nullable = false)
    private String note;
    @Column(length = 128, nullable = false)
    private String reviewer;
    @Column(nullable = false)
    private Long createdAt;
}
