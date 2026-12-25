package org.jetlinks.community.notify.manager.configuration;

import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.hswebframework.web.api.crud.entity.QueryParamEntity;
import org.hswebframework.web.authorization.ReactiveAuthenticationManager;
import org.hswebframework.web.exception.BusinessException;
import org.hswebframework.web.system.authorization.api.entity.UserEntity;
import org.hswebframework.web.system.authorization.api.service.reactive.ReactiveUserService;
import org.jetlinks.community.notify.manager.entity.Notification;
import org.jetlinks.community.notify.manager.entity.NotificationEntity;
import org.jetlinks.community.notify.manager.entity.NotifySubscriberEntity;
import org.jetlinks.community.notify.manager.enums.SubscribeState;
import org.jetlinks.community.notify.manager.subscriber.channel.InsideMailChannelProvider;
import org.jetlinks.community.notify.manager.subscriber.providers.AlarmDeviceProvider;
import org.jetlinks.community.notify.manager.subscriber.providers.AlarmProvider;
import org.jetlinks.community.rule.engine.visual.VisualNotificationChannel;
import org.jetlinks.community.rule.engine.visual.VisualRuleProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Objects;

/** The station channel owns delivery. The graph only contains an administrator-defined alias. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass(name = {"org.jetlinks.community.rule.engine.visual.VisualNotificationChannel",
    "org.hswebframework.web.system.authorization.api.service.reactive.ReactiveUserService"})
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualInboxConfiguration {
    @Bean
    VisualNotificationChannel visualInbox(InsideMailChannelProvider inbox, ReactiveAuthenticationManager authorizations,
                                           ObjectProvider<ReactiveUserService> users,
                                           ReactiveRepository<NotifySubscriberEntity, String> subscriptions,
                                           ReactiveRepository<NotificationEntity, String> notifications) {
        return new VisualNotificationChannel() {
            @Override
            public Mono<Void> check(VisualRuleProperties.Channel channel, String alarmId) {
                if (!InsideMailChannelProvider.provider.equals(channel.notifyType())
                    || !"temperature-v1".equals(channel.templateId())) {
                    return Mono.error(new BusinessException("不支持的通知渠道或模板", 422));
                }
                String user = channel.notifierId();
                // An authentication cache entry may outlive the account. Check current status without loading credentials.
                var enabled = QueryParamEntity.newQuery().where("id", user)
                    .and("status", UserEntity.STATUS_ENABLED).getParam();
                return Mono.justOrEmpty(users.getIfUnique())
                    .flatMap(service -> service.countUser(enabled))
                    .filter(count -> count == 1)
                    .flatMap(ignore -> authorizations.getByUserId(user))
                    .filter(auth -> auth.getUser() != null && user.equals(auth.getUser().getId()))
                    .switchIfEmpty(Mono.error(() -> new BusinessException("站内信接收人不可用", 422)))
                    .flatMap(auth -> subscriptions.createQuery()
                        .where(NotifySubscriberEntity::getSubscriberType, "user")
                        .and(NotifySubscriberEntity::getSubscriber, user)
                        .and(NotifySubscriberEntity::getState, SubscribeState.enabled)
                        .and().in(NotifySubscriberEntity::getTopicProvider, List.of(AlarmProvider.provider, AlarmDeviceProvider.provider))
                        .fetch().any(row -> {
                            var topics = row.getTopicConfig();
                            String filter = topics == null ? "*" : Objects.toString(topics.get("alarmConfigId"), "*");
                            return (filter.equals("*") || filter.equals(alarmId))
                                && (row.getNotifyChannels() == null || row.getNotifyChannels().contains(InsideMailChannelProvider.provider));
                        }))
                    .flatMap(overlap -> overlap ? Mono.error(new BusinessException("接收人已有同一告警的站内信订阅", 422)) : Mono.empty());
            }

            @Override
            public Mono<Submission> send(Delivery delivery) {
                var notice = new Notification();
                notice.setId(delivery.id());
                notice.setSubscribeId("visual-rule");
                notice.setSubscriberType("user");
                notice.setSubscriber(delivery.channel().notifierId());
                notice.setTopicProvider("visual-rule");
                notice.setTopicName("规则编排");
                notice.setCode("visual-alarm");
                notice.setDataId(delivery.id());
                notice.setNotifyTime(System.currentTimeMillis());
                notice.setMessage(String.format("设备「%s」触发「%s」，测量值 %s%s。",
                    delivery.deviceName(), delivery.alarmName(), delivery.value(), Objects.toString(delivery.unit(), "")));
                return inbox.sendNotifyWithCount(notice)
                    .map(count -> count > 0 ? Submission.accepted : Submission.failed);
            }

            @Override
            public Mono<Boolean> delivered(String id) {
                return notifications.findById(id)
                    .map(row -> "visual-alarm".equals(row.getCode()) && id.equals(row.getDataId()))
                    .defaultIfEmpty(false);
            }
        };
    }
}
