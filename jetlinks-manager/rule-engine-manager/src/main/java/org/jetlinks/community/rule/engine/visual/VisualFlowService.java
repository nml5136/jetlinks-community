package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.node.ArrayNode;
import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.core.param.Term;
import org.hswebframework.ezorm.rdb.executor.wrapper.ResultWrappers;
import org.hswebframework.ezorm.rdb.operator.dml.query.NativeSelectColumn;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.hswebframework.web.api.crud.entity.PagerResult;
import org.hswebframework.web.api.crud.entity.QueryParamEntity;
import org.hswebframework.web.bean.FastBeanCopier;
import org.jetlinks.community.rule.engine.entity.RuleInstanceEntity;
import org.jetlinks.community.rule.engine.enums.RuleInstanceState;
import org.jetlinks.community.rule.engine.visual.store.VisualDraft;
import org.jetlinks.rule.engine.api.RuleEngine;
import org.jetlinks.rule.engine.api.model.RuleModel;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.jetlinks.community.rule.engine.visual.VisualFlowStore.*;

@Service
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualFlowService {
    private final VisualFlowStore store;
    private final RuleEngine engine;
    private final VisualRunRegistry runs;
    private final VisualDatabase database;

    public Mono<Created> create(String actor, Metadata request, ArrayNode imported) {
        return Mono.defer(() -> {
            String id = "vf-" + token();
            RuleInstanceEntity instance = new RuleInstanceEntity();
            instance.setId(id);
            instance.setModelId(id);
            instance.setModelType(FORMAT);
            instance.setName(name(request.name()));
            instance.setDescription(description(request.description()));
            instance.setModelVersion(0);
            instance.setState(RuleInstanceState.disable);
            instance.setCreatorId(actor);
            instance.setCreateTime(System.currentTimeMillis());

            ArrayNode flows;
            if (imported == null) {
                flows = JSON.createArrayNode();
                flows.addObject().put("id", id).put("type", "tab").put("label", instance.getName()).put("disabled", false);
            } else {
                flows = store.parser.copyTo(id, imported);
                store.compile(id, flows);
            }
            VisualDraft draft = new VisualDraft();
            draft.setId(id);
            draft.setRev(token());
            draft.setControlRev(token());
            draft.setPublishedRev(NONE);
            draft.setPending(NONE);
            draft.setBaseVersion(0);
            draft.setLastVersion(0);
            draft.setEditorId(actor);
            draft.setEditedAt(instance.getCreateTime());
            draft.setContent(store.parser.draft(id, flows));
            return store.noScene(id)
                        .then(changed(store.instances.insert(instance)))
                        .then(changed(store.drafts.insert(draft)))
                        .as(store.transactions::transactional)
                        .thenReturn(new Created(id, draft.getRev(), draft.getControlRev()));
        });
    }

    private static String name(String value) {
        if (value == null || value.isBlank() || value.length() > 100 || value.contains("<")) {
            throw invalid("请输入 1 到 100 个字符的流程名称");
        }
        return value.trim();
    }

    private static String description(String value) {
        if (value != null && value.length() > 255) {
            throw invalid("说明不能超过 255 个字符");
        }
        return value == null ? "" : value;
    }

    public Mono<Flow> flow(String id, boolean draft) {
        return store.managed(id).flatMap(row -> draft
            ? Mono.just(new Flow(row.draft().getRev(), store.parser.read(row.draft().getContent())))
            : store.published(row).map(version -> new Flow(version.getRev(), store.parser.read(version.getContent()))));
    }

    public Mono<Revision> save(String id, String actor, Flow request) {
        return store.managed(id).flatMap(row -> {
            row.checkRevision(request.rev());
            String rev = token();
            String content = store.parser.draft(id, request.flows());
            return changed(store.drafts.createUpdate()
                               .set(VisualDraft::getContent, content)
                               .set(VisualDraft::getRev, rev)
                               .set(VisualDraft::getEditedAt, System.currentTimeMillis())
                               .set(VisualDraft::getEditorId, actor)
                               .set(VisualDraft::getBaseVersion, row.version())
                               .where(VisualDraft::getId, id)
                               .and(VisualDraft::getRev, request.rev())
                               .and(VisualDraft::getControlRev, row.draft().getControlRev())
                               .and(VisualDraft::getPending, NONE)
                               .execute())
                .thenReturn(new Revision(rev));
        });
    }

    public Mono<Revision> rename(String id, String actor, Metadata request) {
        return store.managed(id).flatMap(row -> {
            row.checkControl(request.controlRev());
            String next = token();
            return changed(store.drafts.createUpdate()
                               .set(VisualDraft::getControlRev, next)
                               .where(VisualDraft::getId, id)
                               .and(VisualDraft::getControlRev, request.controlRev())
                               .and(VisualDraft::getPending, NONE).execute())
                .then(changed(store.instances.createUpdate()
                                   .set(RuleInstanceEntity::getName, name(request.name()))
                                   .set(RuleInstanceEntity::getDescription, description(request.description()))
                                   .set(RuleInstanceEntity::getModifierId, actor)
                                   .set(RuleInstanceEntity::getModifyTime, System.currentTimeMillis())
                                   .where(RuleInstanceEntity::getId, id)
                                   .and(RuleInstanceEntity::getModelType, FORMAT).execute()))
                .thenReturn(new Revision(next));
        }).as(store.transactions::transactional);
    }

    public Mono<Void> delete(String id, String controlRev, String rev) {
        return store.managed(id).flatMap(row -> {
            row.checkControl(controlRev);
            row.checkRevision(rev);
            if (row.instance().getState() != RuleInstanceState.disable) {
                return Mono.error(invalid("请先停用流程"));
            }
            // The history is retained. Neither an unrelated scene nor a live task may be deleted here.
            return store.noScene(id).then(engine.getTasks(id).hasElements())
                        .flatMap(active -> active ? Mono.error(invalid("仍有未清理的任务")) : Mono.empty())
                        .then(store.projections.project(id, null)
                             .then(changed(store.drafts.createDelete()
                                          .where(VisualDraft::getId, id)
                                          .and(VisualDraft::getControlRev, controlRev)
                                          .and(VisualDraft::getRev, rev)
                                          .and(VisualDraft::getPending, NONE).execute()))
                                  .then(changed(store.instances.createDelete()
                                                     .where(RuleInstanceEntity::getId, id)
                                                     .and(RuleInstanceEntity::getState, RuleInstanceState.disable)
                                                     .and(RuleInstanceEntity::getModelType, FORMAT).execute()))
                                  .then(database.clear(id))
                                  .as(store.transactions::transactional));
        });
    }

    public Mono<Summary> describe(String id) {
        return store.managed(id).map(row -> summary(row.instance(), row.draft()));
    }

    public Mono<PagerResult<Summary>> query(QueryParamEntity request) {
        if (request.getPageSize() < 1 || request.getPageSize() > 100 || request.getPageIndex() < 0
            || request.getPageIndex() > 1000000) {
            throw invalid("分页参数超出范围");
        }
        // Build the conditions ourselves. Never pass client-supplied SQL, columns or nesting to the join.
        var conditions = store.instances.createQuery()
                              .where(RuleInstanceEntity::getModelType, FORMAT)
                              .like(RuleInstanceEntity::getId, "vf-" + "_".repeat(32));
        for (Term term : filters(request.getTerms())) {
            String value = String.valueOf(term.getValue());
            if ("name".equals(term.getColumn())) {
                conditions.and().like(RuleInstanceEntity::getName, "%" + value + "%");
            } else if ("description".equals(term.getColumn())) {
                conditions.and().like(RuleInstanceEntity::getDescription, "%" + value + "%");
            } else if ("state".equals(term.getColumn()) && Set.of("started", "disable").contains(value)) {
                conditions.and(RuleInstanceEntity::getState, RuleInstanceState.valueOf(value));
            } else {
                throw invalid("仅支持按名称、说明和状态筛选");
            }
        }

        // The same inner join scopes count and rows. No scan of all draft ids into application memory.
        var query = store.instances.nativeQuery()
                         .innerJoin("rule_flow_draft", join -> join.as("draft")
                             .on("draft.id = rule_instance.id and draft.id = rule_instance.model_id"))
                         .where(conditions.getParam().getTerms());
        return query.clone().select(NativeSelectColumn.of("count(1) as total"))
                    .fetch(ResultWrappers.column("total", n -> ((Number) n).intValue()))
                    .reactive().single()
                    .flatMap(total -> query
                        .select("id", "name", "description", "state", "createTime", "modelVersion",
                                "draft.rev", "draft.controlRev", "draft.baseVersion", "draft.publishedRev", "draft.pending")
                        .orderBy(SortOrder.desc(RuleInstanceEntity::getCreateTime), SortOrder.desc(RuleInstanceEntity::getId))
                        .paging(request.getPageIndex(), request.getPageSize())
                        .fetch(ResultWrappers.map()).reactive()
                        .map(row -> summary(FastBeanCopier.copy(row, new RuleInstanceEntity()),
                                            FastBeanCopier.copy(row.get("draft"), new VisualDraft())))
                        .collectList().map(data -> PagerResult.of(total, data, request)));
    }

    private List<Term> filters(List<Term> terms) {
        if (terms == null || terms.isEmpty()) {
            return List.of();
        }
        List<Term> result = new ArrayList<>();
        Deque<List<Term>> pending = new ArrayDeque<>();
        pending.add(terms);
        int count = 0;
        while (!pending.isEmpty()) {
            for (Term term : pending.removeFirst()) {
                if (term == null || ++count > 20) {
                    throw invalid("筛选项无效或过多");
                }
                if (term.getTerms() != null && !term.getTerms().isEmpty()) {
                    pending.add(term.getTerms());
                } else if (term.getValue() != null && !term.getValue().toString().isBlank()) {
                    result.add(term);
                }
            }
        }
        return result;
    }

    private Summary summary(RuleInstanceEntity row, VisualDraft draft) {
        return new Summary(row.getId(), row.getName(), row.getDescription(), row.getState(), row.getCreateTime(),
                           row.getModelVersion(), draft.getRev(), draft.getControlRev(), draft.getBaseVersion(),
                           !draft.getRev().equals(draft.getPublishedRev()), NONE.equals(draft.getPending()) ? null : draft.getPending(),
                           store.settings.isRuntimeEnabled(), runs.accepting(row.getId()));
    }

    public Validation preflight(ArrayNode flows) {
        List<Issue> issues = new ArrayList<>();
        if (flows != null && flows.size() <= 129) {
            for (var node : flows) {
                String type = node.path("type").asText("");
                VisualNode kind = VisualNode.of(type);
                if (!"tab".equals(type) && kind == null) {
                    String id = node.path("id").asText("");
                    String safeType = type.matches("[A-Za-z0-9_ .-]{1,48}") ? type : "未知类型";
                    issues.add(new Issue(VisualRuleProperties.segment(id) ? id : "", "type", "站端不支持节点 " + safeType));
                } else if (!node.path("d").asBoolean() && kind != null &&
                           (kind.listener() || kind.connector() || kind == VisualNode.FUNCTION)) {
                    String id = node.path("id").asText("");
                    if (VisualRuleProperties.segment(id)) {
                        try {
                            VisualNodeSpec.compile(id, kind, node);
                        } catch (VisualFlowException error) {
                            issues.add(new Issue(id, error.getField(), kind.label + " · " + error.getMessage()));
                        }
                    }
                }
            }
        }
        if (!issues.isEmpty()) {
            return new Validation(false, List.of(), issues);
        }
        return validate(null, flows);
    }

    public Mono<Validation> validate(String id, String rev) {
        return store.managed(id).flatMap(row -> {
            row.checkRevision(rev);
            var model = store.compile(id, store.parser.read(row.draft().getContent()));
            return store.actions.catalog.verify(model, null, false, false)
                .thenReturn(new Validation(true, nodes(model), List.of()));
        }).onErrorResume(VisualFlowException.class, e -> Mono.just(new Validation(false, List.of(),
            List.of(new Issue(e.getNodeId(), e.getField(), e.getMessage())))));
    }

    private Validation validate(String id, ArrayNode flows) {
        try {
            return new Validation(true, nodes(store.compile(id, flows)), List.of());
        } catch (VisualFlowException error) {
            return new Validation(false, List.of(), List.of(new Issue(error.getNodeId(), error.getField(), error.getMessage())));
        }
    }

    public Mono<List<VisualSimulation.Step>> simulate(String id, Replay request) {
        return store.managed(id).flatMap(row -> {
            row.checkRevision(request.rev());
            var model = store.compile(id, store.parser.read(row.draft().getContent()));
            return store.actions.catalog.verify(model, null, false, false)
                .then(VisualSimulation.simulate(model, request.samples(), store.settings));
        });
    }

    public Mono<List<Node>> nodes(String id) {
        return store.managed(id).flatMap(store::published).map(store::checked).map(VisualFlowService::nodes);
    }

    public Mono<Void> inject(String id, String nodeId, int version) {
        String run = runs.generation(id);
        return store.managed(id).flatMap(store::published)
            .filter(published -> published.getVersionNo() == version)
            .map(store::checked).flatMap(model -> Mono.justOrEmpty(model.getNode(nodeId)))
            .filter(node -> VisualNode.INJECT.executor().equals(node.getExecutor()))
            .filter(node -> runs.inject(id, run, nodeId))
            .switchIfEmpty(Mono.error(() -> invalid("请选择正在运行的已发布注入节点"))).then();
    }

    static List<Node> nodes(RuleModel model) {
        return model.getNodes().stream().map(n -> {
            var type = VisualNode.ofExecutor(n.getExecutor());
            return new Node(n.getId(), type.type, n.getName(),
                !type.needsInput(n.getConfiguration()) && !type.listener() && type != VisualNode.LINK_IN);
        }).toList();
    }
}
