package org.jetlinks.community.rule.engine.visual;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.hswebframework.web.authorization.annotation.Authorize;
import org.hswebframework.web.authorization.annotation.QueryAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.authorization.annotation.ResourceAction;
import org.hswebframework.web.authorization.annotation.SaveAction;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.rule.engine.executor.TimerTaskExecutorProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Date;

import static org.jetlinks.community.rule.engine.visual.VisualContracts.*;

@RestController
@Authorize
@Resource(id = VisualAccess.RESOURCE, name = "规则编排")
@Tag(name = "规则编排画布")
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
@RequiredArgsConstructor
public class VisualEditorController {
    private final VisualFlowService service;
    private final VisualImports imports;

    @PostMapping("/rule-editor/flows/_create")
    @SaveAction
    public Mono<Created> create(@RequestBody Metadata request) {
        return VisualAccess.actor().flatMap(actor -> service.create(actor, request, null));
    }

    @PostMapping("/rule-editor/flows/_preflight")
    @ResourceAction(id = "import", name = "导入流程")
    public Mono<Preflight> preflight(@RequestBody Import request) {
        return VisualAccess.actor().flatMap(actor -> imports.preview(actor, request));
    }

    @PostMapping("/rule-editor/flows/_import")
    @ResourceAction(id = "import", name = "导入流程")
    public Mono<Created> importFlow(@RequestBody Import request) {
        return VisualAccess.actor().flatMap(actor -> imports.create(actor, request));
    }

    @GetMapping(value = "/rule-editor/flows", produces = MediaType.APPLICATION_JSON_VALUE)
    @QueryAction
    public Mono<ResponseEntity<Flow>> read(@RequestParam String id, @RequestParam(required = false) String view) {
        return VisualAccess.current().flatMap(auth -> {
            boolean edit = auth.hasPermission(VisualAccess.RESOURCE, "save");
            if ("draft".equals(view) && !edit) {
                return Mono.error(new BusinessException("无草稿访问权限", 403));
            }
            return service.flow(id, edit && !"published".equals(view))
                          .map(data -> ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(data));
        });
    }

    @PostMapping(value = "/rule-editor/flows", produces = MediaType.APPLICATION_JSON_VALUE)
    @SaveAction
    public Mono<ResponseEntity<Revision>> save(@RequestParam String id, @RequestBody Flow request,
            @RequestHeader(name = "Node-RED-Deployment-Type", defaultValue = "draft") String intent) {
        if (!"draft".equals(intent) || request.rev() == null || request.rev().isBlank()) {
            return Mono.error(new BusinessException("此接口只允许携带修订号保存草稿，请刷新编辑器", 400));
        }
        return VisualAccess.actor().flatMap(actor -> service.save(id, actor, request))
                           .map(data -> ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(data));
    }

    @RequestMapping(value = "/rule-engine/utils/cron/times", method = {RequestMethod.GET, RequestMethod.POST})
    @QueryAction
    public Flux<Long> preview(@RequestParam String cron, @RequestParam(defaultValue = "10") int times) {
        if (times < 1 || times > 20) {
            throw VisualFlowStore.invalid("预览次数必须为 1 到 20");
        }
        NodeRedRuleModelParserStrategy.cron(null, cron);
        return TimerTaskExecutorProvider.getLastExecuteTimes(cron, new Date(), times)
                                        .map(time -> time.toInstant().toEpochMilli())
                                        .onErrorMap(error -> VisualFlowStore.invalid("无法计算后续执行时间"));
    }
}
