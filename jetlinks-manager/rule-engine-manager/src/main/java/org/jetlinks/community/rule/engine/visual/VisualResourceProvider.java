package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.ezorm.rdb.mapping.ReactiveQuery;
import org.hswebframework.ezorm.rdb.operator.dml.query.SortOrder;
import org.hswebframework.web.exception.BusinessException;
import reactor.core.publisher.Flux;

import java.util.Locale;
import java.util.Set;

/** Resource owners expose small projections. Entity configuration, credentials and recipients never leave the service. */
public interface VisualResourceProvider {
    int SIZE = 40;

    record Option(String id, String label, String value) {
        public Option(String id, String label) {
            this(id, label, id);
        }
        public Option {
            if (label == null || label.isBlank()) {
                label = id;
            }
        }
    }

    record Lookup(String kind, String parent, String id, String search, int page) {
        public Lookup {
            if (!kind.matches("[a-z-]{1,32}") || parent.length() > 360 ||
                !parent.isEmpty() && !parent.matches("[a-zA-Z0-9_.-]+(?::[a-zA-Z0-9_.-]+){0,4}") ||
                !id.isEmpty() && !validId(kind, id) || search.length() > 64 ||
                search.chars().anyMatch(Character::isISOControl) || page < 0 || page > 999) {
                throw new BusinessException("无效的资源查询条件", 400);
            }
        }

        // A structured event option combines two independently validated metadata identifiers.
        static boolean validId(String kind, String id) {
            if (VisualRuleProperties.segment(id)) return true;
            if (!"events".equals(kind) || id == null || id.length() > 129) return false;
            for (int i = id.indexOf('.'); i >= 0; i = id.indexOf('.', i + 1)) {
                if (VisualRuleProperties.segment(id.substring(0, i)) &&
                    VisualRuleProperties.segment(id.substring(i + 1))) return true;
            }
            return false;
        }

        public String[] parents(int count) {
            String[] parts = parent.split(":", -1);
            if (parts.length != count) {
                throw new BusinessException("请先选择上级资源", 400);
            }
            for (String part : parts) {
                if (!VisualRuleProperties.segment(part)) {
                    throw new BusinessException("上级资源无效", 400);
                }
            }
            return parts;
        }

        /** For bounded lists such as a single device's metadata. Database providers page before loading. */
        public Flux<Option> page(Flux<Option> options) {
            String term = search.toLowerCase(Locale.ROOT);
            return options.filter(o -> validId(kind, o.id()) && (id.isEmpty() || id.equals(o.id())))
                .filter(o -> term.isBlank() || o.id().toLowerCase(Locale.ROOT).contains(term)
                    || o.label().toLowerCase(Locale.ROOT).contains(term))
                .skip((long) page * SIZE).take(SIZE);
        }

        public <T> Flux<T> fetch(ReactiveQuery<T> query) {
            if (!id.isEmpty()) {
                query.and("id", id);
            } else if (!search.isBlank()) {
                String term = "%" + search + "%";
                query.and().nest().like("name", term).or().like("id", term).end();
            }
            return query.orderBy(SortOrder.asc("id")).paging(page, SIZE).fetch();
        }
    }

    static void allow(Authentication auth, String resource, String action) {
        if (!auth.hasPermission(resource, action)) {
            throw new BusinessException("无权访问所选资源", 403);
        }
    }

    Set<String> kinds();

    Flux<Option> list(Authentication auth, Lookup query);
}
