package org.jetlinks.community.rule.engine.visual;

import org.jetlinks.reactor.ql.ReactorQL;
import reactor.core.publisher.Flux;

import java.util.Map;

/** The same validated single-message query powers live jobs and preview. Never use EventBus as a table source. */
public final class VisualQuery {
    private VisualQuery() {}

    static ReactorQL create(String node, String sql) {
        try {
            return ReactorQL.builder().sql(sql).build();
        } catch (RuntimeException | StackOverflowError ex) {
            throw new VisualFlowException(node, "sql", "ReactorQL 不支持此查询，请检查字段与函数");
        }
    }

    public static Flux<Map<String, Object>> project(ReactorQL query, Map<String, Object> input) {
        return query.start(Flux.just(VisualTransforms.values(input)))
            .map(row -> VisualTransforms.result(input, row));
    }
}
