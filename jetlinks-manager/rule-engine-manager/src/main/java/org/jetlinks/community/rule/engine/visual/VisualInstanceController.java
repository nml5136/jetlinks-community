package org.jetlinks.community.rule.engine.visual;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.api.crud.entity.PagerResult;
import org.hswebframework.web.api.crud.entity.QueryParamEntity;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.DeleteAction;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.ResourceAction;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.jetlinks.community.rule.engine.visual.VisualDeploymentService.Action;
import org.jetlinks.community.rule.engine.visual.store.VisualOperation;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;

@RestController
@Authorize
@Resource(id = VisualAccess.RESOURCE, name = "规则编排")
@Tag(name = "规则编排")
@RequestMapping("/rule-engine/instance")
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
@RequiredArgsConstructor
public class VisualInstanceController {
    private final VisualFlowService flows;
    private final VisualVersionService versions;
    private final VisualImports imports;
    private final VisualDeploymentService deployments;

    @PostMapping("/_query")
    @QueryAction
    public Mono<PagerResult<Summary>> query(@RequestBody QueryParamEntity request) {
        return flows.query(request);
    }

    @GetMapping("/{id}")
    @QueryAction
    public Mono<Summary> describe(@PathVariable String id) {
        return flows.describe(id);
    }

    @PutMapping("/{id}")
    @SaveAction
    public Mono<Revision> update(@PathVariable String id, @RequestBody Metadata request) {
        return VisualAccess.actor().flatMap(actor -> flows.rename(id, actor, request));
    }

    @DeleteMapping("/{id}")
    @DeleteAction
    public Mono<Void> delete(@PathVariable String id, @RequestParam String controlRev, @RequestParam String rev) {
        return flows.delete(id, controlRev, rev);
    }

    @PostMapping("/{id}/_validate")
    @ResourceAction(id = "validate", name = "流程校验")
    public Mono<Validation> validate(@PathVariable String id, @RequestBody Revision request) {
        return flows.validate(id, request.rev());
    }

    @PostMapping("/{id}/_simulate")
    @ResourceAction(id = "simulate", name = "样本模拟")
    public Mono<List<VisualSimulation.Step>> simulate(@PathVariable String id, @RequestBody Replay request) {
        return flows.simulate(id, request);
    }

    @PostMapping("/{id}/_submit")
    @ResourceAction(id = "submit", name = "提交审核")
    public Mono<Version> submit(@PathVariable String id, @RequestBody Submission request) {
        return VisualAccess.actor().flatMap(actor -> versions.submit(id, actor, request));
    }

    @PostMapping("/{id}/_review")
    @ResourceAction(id = "review", name = "版本审核")
    public Mono<Version> review(@PathVariable String id, @RequestBody Review request) {
        return VisualAccess.actor().flatMap(actor -> versions.review(id, actor, request));
    }

    @GetMapping("/{id}/versions")
    @QueryAction
    public Flux<Version> versions(@PathVariable String id) {
        return VisualAccess.current().flatMapMany(auth -> versions.list(id, VisualAccess.canSeeCandidates(auth)));
    }

    @GetMapping("/{id}/versions/{version}")
    @QueryAction
    public Mono<VersionDetail> detail(@PathVariable String id, @PathVariable int version) {
        return VisualAccess.current().flatMap(auth -> versions.detail(id, version, VisualAccess.canSeeCandidates(auth)));
    }

    @GetMapping("/{id}/_export")
    @ResourceAction(id = "export", name = "导出已发布版本")
    public Mono<Export> export(@PathVariable String id, @RequestParam int version) {
        return versions.detail(id, version, false).map(flow -> imports.export(flow.flows()));
    }

    @PostMapping("/{id}/_start")
    @ResourceAction(id = "start", name = "启用流程")
    public Mono<VisualOperation> start(@PathVariable String id, @RequestBody Control command) {
        return control(id, Action.start, command);
    }

    @PostMapping("/{id}/nodes/{nodeId}/_inject")
    @ResourceAction(id = "start", name = "启用流程")
    public Mono<Void> inject(@PathVariable String id, @PathVariable String nodeId, @RequestParam int version) {
        return flows.inject(id, nodeId, version);
    }

    @PostMapping("/{id}/_stop")
    @ResourceAction(id = "stop", name = "停用流程")
    public Mono<VisualOperation> stop(@PathVariable String id, @RequestBody Control command) {
        return control(id, Action.stop, command);
    }

    @PostMapping("/{id}/_publish")
    @ResourceAction(id = "publish", name = "发布流程")
    public Mono<VisualOperation> publish(@PathVariable String id, @RequestBody Control command) {
        return control(id, Action.publish, command);
    }

    @PostMapping("/{id}/_rollback")
    @ResourceAction(id = "rollback", name = "回退已审核版本")
    public Mono<VisualOperation> rollback(@PathVariable String id, @RequestBody Control command) {
        return control(id, Action.rollback, command);
    }

    private Mono<VisualOperation> control(String id, Action action, Control command) {
        return VisualAccess.actor().flatMap(actor -> deployments.execute(id, actor, action, command));
    }

    @GetMapping("/{id}/operations/{operationId}")
    @QueryAction
    public Mono<VisualOperation> operation(@PathVariable String id, @PathVariable String operationId) {
        return deployments.operation(id, operationId);
    }

    @GetMapping("/{id}/nodes")
    @QueryAction
    public Mono<List<Node>> nodes(@PathVariable String id) {
        return flows.nodes(id);
    }

    @GetMapping("/{id}/tasks")
    @QueryAction
    public Flux<TaskInfo> tasks(@PathVariable String id) {
        return deployments.tasks(id);
    }

    @GetMapping("/{id}/logs")
    @ResourceAction(id = "debug", name = "执行诊断")
    public Flux<VisualOperation> logs(@PathVariable String id, @RequestParam(defaultValue = "0") int pageIndex,
                                     @RequestParam(defaultValue = "20") int pageSize) {
        return deployments.logs(id, pageIndex, pageSize);
    }

    @GetMapping("/{id}/receipts")
    @ResourceAction(id = "debug", name = "执行诊断")
    public Flux<Receipt> receipts(@PathVariable String id, @RequestParam(defaultValue = "0") int pageIndex,
                                  @RequestParam(defaultValue = "20") int pageSize) {
        return deployments.receipts(id, pageIndex, pageSize);
    }

    @GetMapping("/{id}/events")
    @ResourceAction(id = "debug", name = "执行诊断")
    public Mono<List<VisualRunRegistry.Result>> events(@PathVariable String id,
                                                       @RequestParam(defaultValue = "0") int pageIndex,
                                                       @RequestParam(defaultValue = "20") int pageSize) {
        return deployments.events(id, pageIndex, pageSize);
    }
}
