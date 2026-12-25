package org.jetlinks.community.media.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.id.IDGenerator;
import org.jetlinks.community.media.analytics.entity.AnalysisReviewEntity;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Set;

import static org.jetlinks.community.media.analytics.AnalyticsAccess.invalid;

/** Local operator review is kept distinct from VLM conclusions and consumer acknowledgements. */
@Service
@RequiredArgsConstructor
final class AnalysisRecords {
    private final ReactiveRepository<AnalysisReviewEntity, String> history;

    Flux<AnalysisReviewEntity> history(String scope, String graph, String event) {
        return history.createQuery()
            .where(AnalysisReviewEntity::getSpace, scope)
            .and(AnalysisReviewEntity::getGraphId, graph)
            .and(AnalysisReviewEntity::getEventId, event)
            .orderBy(SortOrder.desc(AnalysisReviewEntity::getCreatedAt))
            .fetch();
    }

    Mono<AnalysisReviewEntity> append(String scope, String graph, String id, JsonNode provenance,
                                      String user, JsonNode input) {
        if (!id.equals(provenance.path("event_id").asText()) || !graph.equals(provenance.path("graph").asText())) {
            return Mono.error(new BusinessException("未找到对应的分析事件", 404));
        }
        var verdict = input.path("verdict").asText();
        var note = input.path("note").asText("").strip();
        if (!Set.of("CONFIRMED", "FALSE_ALARM", "UNCERTAIN").contains(verdict)
            || note.isEmpty() || note.length() > 512) {
            return Mono.error(invalid("请选择复核结论并填写 1 至 512 字的复核说明"));
        }
        var row = new AnalysisReviewEntity();
        row.setId(IDGenerator.RANDOM.generate());
        row.setSpace(scope);
        row.setGraphId(graph);
        row.setEventId(id);
        row.setReviewer(user);
        row.setVerdict(verdict);
        row.setNote(note);
        row.setCreatedAt(System.currentTimeMillis());
        return history.insert(row).thenReturn(row);
    }
}
