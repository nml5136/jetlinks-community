package org.jetlinks.community.rule.engine.visual;

import reactor.core.publisher.Mono;

/** Optional local channel. A positive acknowledgement does not imply durable delivery. */
public interface VisualNotificationChannel {
    enum Submission { accepted, failed }

    record Delivery(String id, String alarmId, String alarmName, String deviceName, Number value, String unit,
                    long alarmTime, VisualRuleProperties.Channel channel) {}

    Mono<Void> check(VisualRuleProperties.Channel channel, String alarmId);

    Mono<Submission> send(Delivery delivery);

    Mono<Boolean> delivered(String id);
}
