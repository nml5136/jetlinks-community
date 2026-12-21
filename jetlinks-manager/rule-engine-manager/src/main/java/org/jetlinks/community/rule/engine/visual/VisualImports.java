package org.jetlinks.community.rule.engine.visual;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.visual.store.VisualImport;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;
import static org.jetlinks.community.rule.engine.visual.VisualFlowStore.*;

/** Check only known references and submit a disabled copy. Never update by an external id. */
@RequiredArgsConstructor
class VisualImports {
    private static final int CONTRACT = 1;
    private static final java.util.regex.Pattern PLACEHOLDER =
        java.util.regex.Pattern.compile("(?:event|source|alarm|channel|resource)-[0-9]+");
    private final VisualFlowStore store;
    private final VisualFlowService flows;
    private final ReactiveRepository<VisualImport, String> imports;

    private static String digest(String... fields) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(JSON.valueToTree(fields).toString().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private record Candidate(ArrayNode content, Preflight report) {}

    Mono<Preflight> preview(String actor, Import request) {
        return inspect(actor, request).map(Candidate::report)
            .onErrorResume(VisualFlowException.class, error -> Mono.just(new Preflight(false, List.of(),
                List.of(new Issue(error.getNodeId(), error.getField(), error.getMessage())), List.of(), null)));
    }

    private Mono<Candidate> inspect(String actor, Import request) {
        return Mono.defer(() -> {
            boolean bundle = request.format() != null || request.contract() != null;
            if (bundle && (!FORMAT.equals(request.format()) || !Objects.equals(CONTRACT, request.contract()))) {
                throw new VisualFlowException(null, "contract", "暂不支持此流程格式或节点契约版本");
            }
            var input = request.flows();
            if (input == null || input.size() > 129 || input.toString().getBytes(StandardCharsets.UTF_8).length
                > NodeRedRuleModelParserStrategy.MAX_BYTES) {
                throw new VisualFlowException(null, "flows", "流程为空或超过大小限制");
            }
            return store.actions.options().flatMap(options -> resolve(actor, request, input, options));
        });
    }

    private Mono<Candidate> resolve(String actor, Import request, ArrayNode input, VisualOptions options) {
        boolean bundle = request.format() != null;
        var mappings = new HashMap<>(request.mappings() == null ? Map.<String, String>of() : request.mappings());
        var copy = input.deepCopy();
        List<ResourceRef> resources = new ArrayList<>();
        List<Issue> unresolved = new ArrayList<>();
        for (var item : copy) {
            String id = item.path("id").asText("");
            if (!VisualRuleProperties.segment(id)) {
                continue;
            }
            var kind = VisualNode.of(item.path("type").asText(""));
            if (kind != null) VisualPanelImport.normalize(kind, (ObjectNode) item);
            String field = resource(kind);
            if (field != null && (kind != VisualNode.INFO || !item.path(field).asText("").isEmpty())) {
                var node = (ObjectNode) item;
                boolean reselect = node.path(field).asText("").isBlank();
                normalizeResource(kind, node);
                String original = node.path(field).asText("");
                String alias = mappings.getOrDefault(id, item.path(field).asText(""));
                if (mappings.containsKey(id)) {
                    node.put(field, mappings.remove(id));
                    if (kind == VisualNode.DATABASE && !original.equals(alias)) node.remove("table");
                } else if (bundle || reselect || PLACEHOLDER.matcher(alias).matches()) {
                    // 导出占位符即使与本站别名巧合相同也必须由操作人重新选择。
                    alias = "";
                    unresolved.add(new Issue(id, field, "请重新选择本站资源"));
                }
                resources.add(new ResourceRef(id, field, VisualRef.valid(alias) ? alias : "", options.forType(kind)));
                if (kind == VisualNode.SEND || kind == VisualNode.POINT) {
                    bindAdditional(node, kind, bundle || !original.equals(alias), alias, resources, unresolved, mappings);
                }
            }
        }
        if (!mappings.isEmpty()) {
            throw new VisualFlowException(null, "mappings", "映射中包含未知节点");
        }
        Validation result = flows.preflight(copy);
        if (!unresolved.isEmpty() || !result.valid()) {
            // A missing local mapping must not hide incompatible node types in the same import.
            var issues = new ArrayList<>(unresolved);
            for (Issue error : result.errors()) {
                if (unresolved.stream().noneMatch(ref -> ref.nodeId().equals(error.nodeId()) && ref.field().equals(error.field()))) {
                    issues.add(error);
                }
            }
            return Mono.just(new Candidate(null, new Preflight(false, List.of(), issues, resources, null)));
        }
        var model = store.compile(null, copy);
        // A tab copied from an existing site never owns that site's native alarm.
        model.setId("import-preview");
        String digest = digest(actor, request.format(), Objects.toString(request.contract(), null),
                               input.toString(), copy.toString(), store.capabilities(model));
        return store.actions.check(model, false)
            .thenReturn(new Candidate(copy, new Preflight(true, result.nodes(), List.of(), resources, digest)))
            .onErrorResume(VisualFlowException.class, error -> Mono.just(new Candidate(null, new Preflight(false, List.of(),
                List.of(new Issue(error.getNodeId(), error.getField(), error.getMessage())), resources, null))))
            .onErrorResume(BusinessException.class, error -> Mono.just(new Candidate(null, new Preflight(false, List.of(),
                List.of(new Issue(null, "resource", error.getMessage())), resources, null))));
    }

    private static void normalizeResource(VisualNode kind, ObjectNode node) {
        if (kind == VisualNode.PLUGIN && node.hasNonNull("driverId")) {
            if (!node.hasNonNull("resource")) node.put("resource", "@plugin:" + node.path("driverId").asText());
            if (node.path("envs").isObject() && !node.has("options")) node.put("options", node.remove("envs").toString());
            node.remove("driverId");
        } else if (kind == VisualNode.NOTIFY) {
            if (node.hasNonNull("notifierId") && node.hasNonNull("templateId") && !node.has("channel")) {
                node.put("channel", "@t:" + node.path("notifierId").asText() + ":" + node.path("templateId").asText());
                node.remove(List.of("notifierId", "templateId", "provider", "notifyType"));
            }
            if (node.path("variables").isObject()) node.put("variables", node.path("variables").toString());
        } else if (kind == VisualNode.DATABASE && node.hasNonNull("datasourceId")) {
            if (!node.hasNonNull("operation")) node.put("operation", "batch");
            if (node.path("resource").asText("").isBlank()) node.put("resource", "@db:" + node.path("datasourceId").asText());
            node.remove("datasourceId");
        } else if (kind == VisualNode.POINT && node.hasNonNull("channelId")) {
            if (node.path("resource").asText("").isBlank() && node.get("pointIds") instanceof ArrayNode ids && !ids.isEmpty()) {
                node.put("resource", "@point:" + node.path("channelId").asText() + ":" + node.path("collectorId").asText()
                    + ":" + ids.remove(0).asText());
            }
            node.remove(List.of("channelId", "collectorId"));
        }
    }

    private static void bindAdditional(ObjectNode node, VisualNode type, boolean rebind, String primary,
                                       List<ResourceRef> refs, List<Issue> issues, Map<String, String> mappings) {
        boolean command = type == VisualNode.SEND;
        String field = command ? "deviceIds" : "pointIds";
        if (!(node.get(field) instanceof ArrayNode ids) || ids.size() > 32) return;
        String id = node.path("id").asText();
        String[] root = primary == null ? new String[0] : primary.split(":");
        int target = command ? 2 : 3;
        var seen = new HashSet<String>();
        if (root.length == (command ? 5 : 4)) seen.add(root[target]);
        for (int i = 0; i < ids.size(); i++) {
            String key = id + ":" + i;
            String extra = ids.path(i).asText("");
            if (!(rebind || mappings.containsKey(key) || PLACEHOLDER.matcher(extra).matches())) continue;
            String ref = mappings.remove(key);
            refs.add(new ResourceRef(key, field, VisualRef.valid(ref) ? ref : "", List.of()));
            if (ref == null || ref.isBlank() || primary == null || primary.isBlank()) {
                issues.add(new Issue(id, field, "请重新选择第 " + (i + 1) + " 个附加目标"));
                continue;
            }
            String[] selected = VisualRef.parts(ref, command ? "m" : "point", command ? 5 : 4, id, field);
            String next = selected[target];
            if (selected.length == root.length) selected[target] = root[target];
            if (!Arrays.equals(root, selected) || !seen.add(next)) {
                issues.add(new Issue(id, field, command ? "请选择同一产品和指令下的其他设备" : "请选择同一采集器下的其他点位"));
                continue;
            }
            ids.set(i, JSON.getNodeFactory().textNode(next));
        }
    }

    private static String resource(VisualNode node) {
        if (node == null) {
            return null;
        }
        return switch (node) {
            case EVENT, STATE, PROPERTY, INFO -> "source";
            case ALARM, ALARM_STATE -> "alarm";
            case NOTIFY -> "channel";
            default -> node.fields.contains("resource") ? "resource" : null;
        };
    }

    Mono<Created> create(String actor, Import request) {
        if (request.flows() == null || request.digest() == null || !request.digest().matches("[a-f0-9]{64}")
            || request.requestId() == null || !request.requestId().matches("[a-zA-Z0-9_-]{1,64}")) {
            return Mono.error(invalid("请先预检，再携带摘要和请求 ID 导入"));
        }
        String key = digest(actor, request.requestId());
        String fingerprint = digest(request.name(), request.description(), request.digest(), request.flows().toString(),
            request.format(), Objects.toString(request.contract(), null),
            JSON.valueToTree(new TreeMap<>(request.mappings() == null ? Map.<String, String>of() : request.mappings())).toString());
        Mono<Created> previous = imports.findById(key).map(row -> {
            if (!row.getActorId().equals(actor) || !row.getFingerprint().equals(fingerprint)) {
                throw conflict();
            }
            return new Created(row.getInstanceId(), row.getRev(), row.getControlRev());
        });
        return previous.switchIfEmpty(Mono.defer(() -> inspect(actor, request).flatMap(candidate -> {
            if (!candidate.report.valid()) {
                throw invalid("预检不通过，请核对节点和资源");
            }
            if (!request.digest().equals(candidate.report.digest())) {
                throw new BusinessException("文件或资源映射已变更，请重新预检", 409);
            }
            var copied = store.parser.remap(candidate.content, "imported", false);
            return flows.create(actor, new Metadata(request.name(), request.description(), null), copied)
                .delayUntil(created -> {
                    var row = new VisualImport();
                    row.setId(key);
                    row.setActorId(actor);
                    row.setFingerprint(fingerprint);
                    row.setInstanceId(created.id());
                    row.setRev(created.rev());
                    row.setControlRev(created.controlRev());
                    row.setCreatedAt(System.currentTimeMillis());
                    return changed(imports.insert(row));
                }).as(store.transactions::transactional);
        }).onErrorResume(error -> previous.switchIfEmpty(Mono.error(error)))));
    }

    Export export(ArrayNode flows) {
        var sanitized = store.parser.remap(flows, "sheet", true);
        Map<String, String> placeholders = new HashMap<>();
        for (var raw : sanitized) {
            var node = (ObjectNode) raw;
            node.remove("info");
            var kind = VisualNode.of(node.path("type").asText(""));
            var field = resource(kind);
            if (field != null && (kind != VisualNode.INFO || !node.path(field).asText("").isEmpty())) {
                normalizeResource(kind, node);
                if (kind == VisualNode.DATABASE) node.remove("table");
                for (String additional : List.of("deviceIds", "pointIds")) {
                    if (node.get(additional) instanceof ArrayNode ids) {
                        for (int i = 0; i < ids.size(); i++) {
                            ids.set(i, JSON.getNodeFactory().textNode("resource-" + (i + 1)));
                        }
                    }
                }
                String prefix = kind == VisualNode.EVENT ? "event" : field;
                String key = prefix + ":" + node.path(field).asText("");
                node.put(field, placeholders.computeIfAbsent(key, unused -> prefix + "-" + (placeholders.size() + 1)));
            }
        }
        return new Export(FORMAT, CONTRACT, sanitized);
    }
}
