package org.jetlinks.community.standalone.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.system.authorization.api.entity.UserEntity;
import org.jetlinks.community.notify.NotifierManager;
import org.jetlinks.community.notify.NotifyType;
import org.jetlinks.community.notify.template.TemplateManager;
import org.jetlinks.community.notify.manager.entity.NotifyTemplateEntity;
import org.jetlinks.community.notify.manager.service.NotifyConfigService;
import org.jetlinks.community.notify.manager.service.NotifyTemplateService;
import org.jetlinks.community.rule.engine.visual.*;
import org.jetlinks.core.Values;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.springframework.beans.factory.ObjectProvider;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.Set;

import static org.jetlinks.community.rule.engine.visual.VisualResourceProvider.allow;

@RequiredArgsConstructor
final class VisualNotificationResources implements VisualResourceProvider, VisualConnector {
    private final ObjectProvider<NotifyConfigService> configs;
    private final ObjectProvider<NotifyTemplateService> templates;
    private final ObjectProvider<NotifierManager> notifiers;
    private final ObjectProvider<TemplateManager> templateManager;
    private final ReactiveRepository<UserEntity, String> users;

    public Set<String> kinds() {
        return Set.of("notifiers", "templates", "recipients", "template-variables");
    }

    public Set<VisualNode> nodes() {
        return Set.of(VisualNode.NOTIFY);
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        allow(auth, "notifier", "send");
        if ("recipients".equals(query.kind())) {
            allow(auth, "user", "query");
            return query.fetch(users.createQuery().select("id", "name").where(UserEntity::getStatus, UserEntity.STATUS_ENABLED))
                .map(user -> new Option(user.getId(), user.getName(), "@n:" + user.getId()));
        }
        allow(auth, "notifier", "query");
        allow(auth, "template", "query");
        if ("template-variables".equals(query.kind())) {
            String[] parent = query.parents(2);
            return configs.getObject().findById(parent[0]).flatMap(config -> templates.getObject().findById(parent[1])
                .filter(template -> config.getType().equals(template.getType()) && config.getProvider().equals(template.getProvider())
                    && (template.getConfigId() == null || template.getConfigId().isBlank() || parent[0].equals(template.getConfigId())))
                .flatMap(template -> templateManager.getObject().createTemplate(NotifyType.of(config.getType()), template.toTemplateProperties())))
                .flatMapMany(template -> query.page(Flux.fromIterable(template.getVariables().values())
                    .map(variable -> new Option(variable.getId(), variable.getName()))));
        }
        if ("notifiers".equals(query.kind())) {
            return query.fetch(configs.getObject().createQuery())
                .map(row -> new Option(row.getId(), row.getName() + " · " + row.getType()));
        }
        String config = query.parents(1)[0];
        return configs.getObject().findById(config).flatMapMany(row -> query.fetch(
            templates.getObject().createQuery()
                .where(NotifyTemplateEntity::getType, row.getType())
                .and(NotifyTemplateEntity::getProvider, row.getProvider())
                .and().nest().isNull(NotifyTemplateEntity::getConfigId)
                .or("configId", "").or("configId", config).end())
            .map(template -> new Option(template.getId(), template.getName(), "@t:" + config + ":" + template.getId())));
    }

    @Override
    public Mono<Map<String, Object>> apply(VisualNode type, ScheduleJob job, Map<String, Object> data) {
        var ref = VisualRef.parts((String) job.getConfiguration().get("channel"), "t", 3, job.getNodeId(), "channel");
        return configs.getObject().findById(ref[1])
            .flatMap(row -> notifiers.getObject().getNotifier(NotifyType.of(row.getType()), ref[1]))
            .switchIfEmpty(Mono.error(() -> new IllegalStateException("通知器未启用")))
            .flatMap(notifier -> {
                var values = VisualTransforms.publicData(data);
                values.putAll(VisualPayload.render(job.getConfiguration(), "variables", data));
                return notifier.send(ref[2], Values.of(values));
            })
            .thenReturn(data);
    }
}
