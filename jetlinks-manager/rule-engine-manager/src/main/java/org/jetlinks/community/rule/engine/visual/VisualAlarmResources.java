package org.jetlinks.community.rule.engine.visual;

import lombok.RequiredArgsConstructor;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.authorization.Authentication;
import org.jetlinks.community.rule.engine.entity.AlarmConfigEntity;
import org.jetlinks.community.rule.engine.enums.AlarmState;
import reactor.core.publisher.Flux;

import java.util.Set;

@RequiredArgsConstructor
final class VisualAlarmResources implements VisualResourceProvider {
    private final ReactiveRepository<AlarmConfigEntity, String> alarms;

    public Set<String> kinds() {
        return Set.of("alarms", "alarm-inputs");
    }

    public Flux<Option> list(Authentication auth, Lookup query) {
        boolean write = query.kind().equals("alarms");
        VisualResourceProvider.allow(auth, "alarm-config", "query");
        if (write) {
            VisualResourceProvider.allow(auth, "alarm-config", "save");
        }
        // Apply eligibility before paging so that a page of scene alarms cannot hide later options.
        var eligible = alarms.createQuery().where(AlarmConfigEntity::getState, AlarmState.enabled)
            .and(AlarmConfigEntity::getTargetType, "device")
            .and().notNull(AlarmConfigEntity::getLevel).and().notNull(AlarmConfigEntity::getName);
        if (write) {
            eligible.and().nest().isNull(AlarmConfigEntity::getSceneId).or("sceneId", "").end();
        }
        return query.fetch(eligible)
            .map(row -> new Option(row.getId(), row.getName(), "@a:" + row.getId()));
    }
}
