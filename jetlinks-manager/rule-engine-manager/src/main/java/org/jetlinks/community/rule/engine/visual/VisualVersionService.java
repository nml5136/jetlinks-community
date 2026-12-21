package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.visual.store.VisualDraft;
import org.jetlinks.community.rule.engine.visual.store.VisualVersion;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.jetlinks.community.rule.engine.visual.VisualFlowStore.*;

@Service
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualVersionService {
    private final VisualFlowStore store;

    public Mono<Version> submit(String id, String actor, Submission request) {
        return store.managed(id).flatMap(row -> {
            VisualDraft draft = row.draft();
            if (request.baseVersion() == null || request.baseVersion() != row.version()) {
                throw conflict();
            }
            int source = request.sourceVersion() == null ? 0 : request.sourceVersion();
            if (source < 0 || source > 0 && (source >= row.version() || blank(request.reason()))) {
                throw invalid("回退需要选择曾发布的历史版本并填写原因");
            }
            if (source == 0) {
                row.checkRevision(request.rev());
            }
            var version = new VisualVersion();
            int number = draft.getLastVersion() + 1;
            version.setId(id + "_" + number);
            version.setInstanceId(id);
            version.setVersionNo(number);
            version.setBaseVersion(row.version());
            version.setSourceVersion(source);
            version.setSubmitterId(actor);
            version.setSubmittedAt(System.currentTimeMillis());
            version.setReason(comment(request.reason()));
            version.setReviewState("pending");
            Mono<VisualVersion> frozen;
            if (source == 0) {
                version.setRev(draft.getRev());
                version.setContent(draft.getContent());
                version.setAuthorId(draft.getEditorId());
                var model = store.compile(id, store.parser.read(draft.getContent()));
                version.setCapabilities(store.capabilities(model));
                frozen = Mono.just(version);
            } else {
                frozen = store.version(id, source)
                              .filter(previous -> previous.getPublishedAt() != null && "approved".equals(previous.getReviewState()))
                              .switchIfEmpty(Mono.error(() -> invalid("只能回退到已发布版本")))
                              .map(previous -> {
                                  store.checked(previous);
                                  version.setRev(previous.getRev());
                                  version.setContent(previous.getContent());
                                  version.setCapabilities(previous.getCapabilities());
                                  version.setAuthorId(previous.getAuthorId());
                                  return version;
                              });
            }
            return frozen.delayUntil(candidate -> store.actions.check(store.checked(candidate), false))
                         .delayUntil(this::checkDuplicate).flatMap(candidate -> changed(store.drafts.createUpdate()
                          .set(VisualDraft::getLastVersion, number)
                          .where(VisualDraft::getId, id)
                          .and(VisualDraft::getRev, draft.getRev())
                          .and(VisualDraft::getControlRev, draft.getControlRev())
                          .and(VisualDraft::getLastVersion, draft.getLastVersion())
                          .and(VisualDraft::getPending, NONE).execute())
                          .then(changed(store.versions.insert(candidate)))
                          .thenReturn(Version.of(candidate)));
        }).as(store.transactions::transactional);
    }

    // Concurrent submissions also compete for the same lastVersion above. Rejection or a new
    // physical mapping must allow a new review of an otherwise identical draft.
    private Mono<Void> checkDuplicate(VisualVersion candidate) {
        return store.versions.createQuery()
                    .select(VisualVersion::getCapabilities)
                    .where(VisualVersion::getInstanceId, candidate.getInstanceId())
                    .and(VisualVersion::getRev, candidate.getRev())
                    .and(VisualVersion::getBaseVersion, candidate.getBaseVersion())
                    .and(VisualVersion::getSourceVersion, candidate.getSourceVersion())
                    .and().in(VisualVersion::getReviewState, List.of("pending", "approved"))
                    .fetch().any(previous -> candidate.getCapabilities().equals(previous.getCapabilities()))
                    .flatMap(found -> found
                        ? Mono.error(new BusinessException("同一内容已提交，请刷新查看审核状态", 409))
                        : Mono.empty());
    }

    public Mono<Version> review(String id, String actor, Review request) {
        return store.managed(id).flatMap(row -> store.version(id, request.version()).flatMap(version -> {
            if (request.approved() == null || !request.approved() && blank(request.comment())) {
                throw invalid("请选择审核结果，驳回时需填写原因");
            }
            if (actor.equals(version.getAuthorId()) || actor.equals(version.getSubmitterId())) {
                throw new BusinessException("请由其他审核人复核", 403);
            }
            if (!"pending".equals(version.getReviewState()) || version.getBaseVersion() != row.version()) {
                throw conflict();
            }
            Mono<Void> verify = request.approved()
                ? store.actions.check(store.checked(version), false, version.getSubmitterId()) : Mono.empty();
            version.setReviewState(request.approved() ? "approved" : "rejected");
            version.setReviewerId(actor);
            version.setReviewedAt(System.currentTimeMillis());
            version.setReviewComment(comment(request.comment()));
            return verify.then(changed(store.versions.createUpdate()
                                .set(VisualVersion::getReviewState, version.getReviewState())
                                .set(VisualVersion::getReviewedAt, version.getReviewedAt())
                                .set(VisualVersion::getReviewerId, actor)
                                .set(VisualVersion::getReviewComment, version.getReviewComment())
                                .where(VisualVersion::getId, version.getId())
                                .and(VisualVersion::getReviewState, "pending").execute()))
                .thenReturn(Version.of(version));
        })).as(store.transactions::transactional);
    }

    public Flux<Version> list(String id, boolean includeDrafts) {
        return store.managed(id).flatMapMany(row -> {
            var query = store.versions.createQuery()
                .selectExcludes(VisualVersion::getContent, VisualVersion::getCapabilities)
                .where(VisualVersion::getInstanceId, id);
            if (!includeDrafts) {
                query.and().notNull(VisualVersion::getPublishedAt);
            }
            return query.orderBy(SortOrder.desc(VisualVersion::getVersionNo)).fetch().map(Version::of);
        });
    }

    public Mono<VersionDetail> detail(String id, int version, boolean includeDrafts) {
        return store.managed(id).flatMap(current -> store.version(id, version)
            .filter(row -> includeDrafts || row.getPublishedAt() != null)
            .switchIfEmpty(Mono.error(VisualFlowStore::absent))
            .flatMap(row -> {
                var graph = store.parser.read(row.getContent());
                if (!includeDrafts) {
                    return Mono.just(new VersionDetail(row.getRev(), graph, List.of(), null));
                }
                var base = current.version() == 0 ? Mono.just("{}")
                    : store.version(id, current.version()).map(VisualVersion::getCapabilities);
                return base.map(before -> {
                    boolean matches;
                    try {
                        store.checked(row);
                        matches = true;
                    } catch (VisualFlowException | BusinessException unavailable) {
                        // Keep the frozen graph readable so a reviewer can reject it after a site change.
                        matches = false;
                    }
                    return new VersionDetail(row.getRev(), graph, changes(before, row.getCapabilities()), matches);
                });
            }));
    }

    // Compare the frozen references even if the two graphs use exactly the same aliases.
    // Do not return recipients, product ids, device ids or the stored capability documents.
    private static List<MappingChange> changes(String before, String after) {
        try {
            var previous = JSON.readTree(before);
            var next = JSON.readTree(after);
            var result = new ArrayList<MappingChange>();
            for (String kind : List.of("sources", "events", "alarms", "channels", "connections")) {
                var aliases = new TreeSet<String>();
                previous.path(kind).fieldNames().forEachRemaining(aliases::add);
                next.path(kind).fieldNames().forEachRemaining(aliases::add);
                for (var alias : aliases) {
                    var from = previous.path(kind).path(alias);
                    var to = next.path(kind).path(alias);
                    String change = from.isMissingNode() ? "added" : to.isMissingNode() ? "removed"
                        : from.equals(to) ? "unchanged" : "reassigned";
                    result.add(new MappingChange(kind, alias, change));
                }
            }
            return result;
        } catch (com.fasterxml.jackson.core.JsonProcessingException error) {
            throw invalid("无法读取已冻结的资源映射");
        }
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    private static String comment(String text) {
        if (text != null && text.length() > 512) {
            throw invalid("意见不能超过 512 个字符");
        }
        return text == null ? "" : text;
    }
}
