package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.node.ArrayNode;
import org.jetlinks.community.rule.engine.enums.RuleInstanceState;
import org.jetlinks.community.rule.engine.visual.store.VisualVersion;
import org.jetlinks.community.rule.engine.visual.store.VisualReceipt;

import java.util.List;

public interface VisualContracts {
    record Metadata(String name, String description, String controlRev) {}
    record Created(String id, String rev, String controlRev) {}
    record Flow(String rev, ArrayNode flows) {}
    record MappingChange(String kind, String alias, String change) {}
    record VersionDetail(String rev, ArrayNode flows, List<MappingChange> resources, Boolean mappingCurrent) {}
    record Revision(String rev) {}
    record Replay(String rev, List<VisualSimulation.Sample> samples) {}
    record Submission(String rev, Integer sourceVersion, String reason, Integer baseVersion) {}
    record Review(int version, Boolean approved, String comment) {}
    record Control(String requestId, String controlRev, Integer expectedVersion, Integer targetVersion) {}
    record Import(String name, String description, ArrayNode flows, java.util.Map<String, String> mappings,
                  String digest, String requestId, String format, Integer contract) {}
    record Option(String value, String label) {}
    record ResourceRef(String nodeId, String field, String alias, List<Option> options) {}
    record Preflight(boolean valid, List<Node> nodes, List<Issue> errors, List<ResourceRef> resources, String digest) {}
    record Export(String format, int contract, ArrayNode flows) {}
    record Issue(String nodeId, String field, String message) {}
    record Validation(boolean valid, List<Node> nodes, List<Issue> errors) {}
    record Node(String id, String type, String name, boolean source) {}
    record TaskInfo(String nodeId, String name, String executor, String state, int version) {}
    record Receipt(String id, String nodeId, int version, String runId, String cycleId, String action,
                   String resource, long sourceTime, long updatedAt, String status) {
        static Receipt of(VisualReceipt row) {
            return new Receipt(row.getId(), row.getNodeId(), row.getVersionNo(), VisualRunRegistry.shortId(row.getRunId()), row.getCycleId(),
                row.getAction(), row.getResource(), row.getSourceTime(), row.getUpdatedAt(), row.getStatus());
        }
    }
    record Summary(String id, String name, String description, RuleInstanceState state, Long createTime,
                   int modelVersion, String rev, String controlRev, int baseVersion, boolean dirty,
                   String pending, boolean runtimeEnabled, boolean accepting) {}
    record Version(int version, int baseVersion, int sourceVersion, String rev, String authorId, String submitterId,
                   Long submittedAt, String reason, String reviewState, String reviewerId, Long reviewedAt,
                   String reviewComment, Long publishedAt) {
        static Version of(VisualVersion row) {
            return new Version(row.getVersionNo(), row.getBaseVersion(), row.getSourceVersion(), row.getRev(),
                               row.getAuthorId(), row.getSubmitterId(), row.getSubmittedAt(), row.getReason(),
                               row.getReviewState(), row.getReviewerId(), row.getReviewedAt(), row.getReviewComment(),
                               row.getPublishedAt());
        }
    }
}
