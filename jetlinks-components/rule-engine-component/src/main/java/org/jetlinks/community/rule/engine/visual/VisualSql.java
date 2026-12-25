package org.jetlinks.community.rule.engine.visual;

import net.sf.jsqlparser.expression.*;
import net.sf.jsqlparser.expression.operators.relational.*;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.delete.Delete;
import net.sf.jsqlparser.statement.insert.Insert;
import net.sf.jsqlparser.statement.select.*;
import net.sf.jsqlparser.statement.update.Update;

import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Compile a single-table statement. No input SQL fragment is executed verbatim. Rebuild the supported
 * syntax from the AST, bind literals and message fields separately and supply the table at the adapter.
 */
public final class VisualSql {
    private static final Set<String> OPERATORS = Set.of("+", "-", "*", "/", "%", "||", "=", "<>", "!=", "<",
        "<=", ">", ">=", "AND", "OR");
    private static final Set<String> FUNCTIONS = Set.of("avg", "max", "min", "sum", "count", "abs", "round",
        "ceil", "floor", "lower", "upper", "length", "coalesce", "nullif", "greatest", "least", "now",
        "date_trunc", "to_timestamp", "concat", "trim", "substring");
    private static final String FIELD = "(?:msg\\.)?[\\p{L}][\\p{L}\\p{N}_]{0,62}(?:\\.[\\p{L}][\\p{L}\\p{N}_]{0,62}){0,4}";
    private static final Pattern PARAMETER = Pattern.compile("'[#$]\\{(" + FIELD + ")}'|'(?:''|[^'])*+'|[#$]\\{("
        + FIELD + ")}|:(" + FIELD + ")");
    private static final String TABLE = "{target}";
    private final String node;
    private final List<String> paths = new ArrayList<>();
    private final List<Argument> arguments = new ArrayList<>();
    private String table;
    private String alias;
    private String statement;
    private boolean query;
    private boolean returning;
    private boolean conflict;
    private boolean local;
    private int columnCount;

    private record Argument(String path, String literal) {}

    private VisualSql(String node) {
        this.node = node;
    }

    public static boolean identifier(String value) {
        return value != null && value.matches("[a-zA-Z_][a-zA-Z0-9_]{0,62}");
    }

    public static VisualSql compile(String node, String input) {
        return compile(node, input, false);
    }

    static String messageQuery(String node, String input) {
        var plan = compile(node, input, true);
        if (!plan.query || !"this".equals(plan.table) || !plan.paths.isEmpty()) {
            throw new VisualFlowException(node, "sql", "数据过滤只能从当前消息 this 查询");
        }
        return plan.statement;
    }

    private static VisualSql compile(String node, String input, boolean local) {
        try {
            VisualSql plan = new VisualSql(node);
            plan.local = local;
            return plan.parse(input.strip());
        } catch (VisualFlowException e) {
            throw e;
        } catch (Exception | StackOverflowError e) {
            throw new VisualFlowException(node, "sql", "SQL 语法无效，请使用单条、单表的查询或写入语句");
        }
    }

    public boolean query() {
        return query;
    }

    public boolean returnsRows() {
        return query || returning;
    }

    public String sql(String allowed) {
        if (!identifier(allowed) || !("this".equals(table) || allowed.equals(table))) {
            throw new VisualFlowException(node, "sql", "SQL 表名与已授权的目标表不一致");
        }
        return statement.replace(TABLE, "public.\"" + allowed + "\"");
    }

    public Map<String, Object> bind(Map<String, Object> message) {
        var data = VisualTransforms.values(message);
        var bindings = new LinkedHashMap<String, Object>();
        for (var arg : arguments) {
            Object value = arg.path == null ? arg.literal : VisualTransforms.resolve(data, arg.path);
            if (!VisualSamples.scalar(value) && !(value instanceof String text && text.length() <= 4096)) {
                throw new VisualFlowException(node, "sql", "SQL 参数缺失或不是标量值");
            }
            bindings.put("v" + bindings.size(), value);
        }
        return bindings;
    }

    private VisualFlowException unsupported() {
        if (local) return new VisualFlowException(node, "sql", "请使用单条 SELECT 从 this 查询消息字段");
        return new VisualFlowException(node, "sql", "只支持目标表的 SELECT、INSERT、UPDATE 和 DELETE，修改或删除需要限定字段");
    }

    private VisualSql parse(String sql) throws Exception {
        if (sql.endsWith(";")) sql = sql.substring(0, sql.length() - 1);
        if (sql.isBlank() || sql.length() > 8192 || sql.contains(";") || sql.contains("--") || sql.contains("/*")
            || sql.contains("\\") || sql.contains("::") || sql.contains("\0")) throw unsupported();
        String prepared = PARAMETER.matcher(sql).replaceAll(match -> {
            for (int i = 1; i <= 3; ++i) {
                if (match.group(i) != null) {
                    var field = match.group(i).replaceFirst("^msg\\.", "");
                    paths.add(field);
                    return ":param" + paths.size();
                }
            }
            return java.util.regex.Matcher.quoteReplacement(match.group());
        });
        var ast = CCJSqlParserUtil.newParser(prepared).Statement();
        if (ast instanceof Select select && select.getWithItemsList() == null &&
            select.getSelectBody() instanceof PlainSelect plain) {
            query = true;
            statement = select(plain);
        } else if (ast instanceof Insert insert && insert.getWithItemsList() == null && insert.getColumns() != null
            && insert.getItemsList() instanceof ExpressionList values && !insert.isUseDuplicate() && !insert.isUseSet()) {
            String target = table(insert.getTable());
            if (values.getExpressions().size() != insert.getColumns().size()) throw unsupported();
            statement = "INSERT INTO " + target + " (" + expressions(insert.getColumns()) + ") VALUES (" +
                expressions(values.getExpressions()) + ")" + conflict(insert) + returning(insert.getReturningExpressionList());
        } else if (ast instanceof Update update && update.getWithItemsList() == null && update.getFromItem() == null
            && update.getJoins() == null && (update.getStartJoins() == null || update.getStartJoins().isEmpty()) && update.getLimit() == null
            && update.getOrderByElements() == null) {
            String target = table(update.getTable());
            statement = "UPDATE " + target + " SET " + assignments(update.getUpdateSets()) + condition(update.getWhere())
                + returning(update.getReturningExpressionList());
        } else if (ast instanceof Delete delete && delete.getWithItemsList() == null && delete.getLimit() == null
            && delete.getOrderByElements() == null && delete.getJoins() == null
            && (delete.getUsingList() == null || delete.getUsingList().isEmpty())
            && (delete.getTables() == null || delete.getTables().isEmpty())) {
            statement = "DELETE FROM " + table(delete.getTable()) + condition(delete.getWhere())
                + returning(delete.getReturningExpressionList());
        } else throw unsupported();
        if (arguments.size() > 128) throw unsupported();
        return this;
    }

    private String assignments(List<net.sf.jsqlparser.statement.update.UpdateSet> updates) {
        if (updates == null || updates.isEmpty() || updates.size() > 128) throw unsupported();
        var sets = new StringJoiner(", ");
        for (var set : updates) {
            if (set.getColumns().size() != 1 || set.getExpressions().size() != 1 || set.getColumns().get(0).getTable() != null) {
                throw unsupported();
            }
            sets.add(quote(name(set.getColumns().get(0).getColumnName())) + " = " + expression(set.getExpressions().get(0)));
        }
        return sets.toString();
    }

    private String conflict(Insert insert) {
        var action = insert.getConflictAction();
        var target = insert.getConflictTarget();
        if (action == null && target == null) return "";
        if (action == null || local) throw unsupported();
        String prefix = " ON CONFLICT";
        if (target != null) {
            if (target.getIndexColumnName() == null || target.getWhereExpression() != null ||
                target.getConstraintName() != null || target.getIndexExpression() != null) throw unsupported();
            prefix += " (" + quote(name(target.getIndexColumnName())) + ")";
        }
        if (action.getConflictActionType() == net.sf.jsqlparser.statement.insert.ConflictActionType.DO_NOTHING) {
            return prefix + " DO NOTHING";
        }
        if (target == null) throw unsupported();
        conflict = true;
        String result = prefix + " DO UPDATE SET " + assignments(action.getUpdateSets());
        if (action.getWhereExpression() != null) result += condition(action.getWhereExpression());
        conflict = false;
        return result;
    }

    private String returning(List<SelectItem> items) {
        if (items == null) return "";
        returning = true;
        return " RETURNING " + projection(items);
    }

    private String condition(Expression where) {
        int before = columnCount;
        String value = expression(where);
        if (before == columnCount) throw unsupported();
        return " WHERE " + value;
    }

    private String table(Table from) {
        if (from.getSchemaName() != null && !"public".equalsIgnoreCase(from.getSchemaName()) ||
            from.getNameParts().size() > 2) throw unsupported();
        table = name(from.getName());
        if (local) {
            if (from.getAlias() != null || from.getSchemaName() != null) throw unsupported();
            return "this";
        }
        if (from.getAlias() == null) return TABLE;
        alias = name(from.getAlias().getName());
        return TABLE + " AS " + quote(alias);
    }

    private String name(String name) {
        String id = name.startsWith("\"") && name.endsWith("\"") ? name.substring(1, name.length() - 1)
            : local ? name : name.toLowerCase(Locale.ROOT);
        if (!identifier(id)) throw unsupported();
        return id;
    }

    private String quote(String identifier) {
        return local ? identifier : "\"" + identifier + "\"";
    }

    private String select(PlainSelect select) {
        if (!(select.getFromItem() instanceof Table from) || select.getIntoTables() != null || select.getJoins() != null
            || select.isForUpdate() || select.getTop() != null || select.getFetch() != null || select.getOffset() != null
            || select.getSkip() != null || select.getFirst() != null || select.getOracleHierarchical() != null
            || select.getDistinct() != null && select.getDistinct().getOnSelectItems() != null) throw unsupported();
        String target = table(from);
        String columns = projection(select.getSelectItems());
        StringBuilder sb = new StringBuilder("SELECT ");
        if (select.getDistinct() != null) sb.append("DISTINCT ");
        sb.append(columns).append(" FROM ").append(target);
        if (select.getWhere() != null) sb.append(" WHERE ").append(expression(select.getWhere()));
        if (select.getGroupBy() != null) sb.append(" GROUP BY ").append(expressions(select.getGroupBy().getGroupByExpressions()));
        if (select.getHaving() != null) sb.append(" HAVING ").append(expression(select.getHaving()));
        if (select.getOrderByElements() != null) {
            var order = new StringJoiner(", ");
            for (var part : select.getOrderByElements()) {
                order.add(expression(part.getExpression()) + (part.isAsc() ? " ASC" : " DESC"));
            }
            sb.append(" ORDER BY ").append(order);
        }
        long rows = 100;
        if (select.getLimit() != null) {
            if (select.getLimit().getOffset() != null || !(select.getLimit().getRowCount() instanceof LongValue n)
                || n.getValue() < 1 || n.getValue() > 100) throw unsupported();
            rows = n.getValue();
        }
        return local && select.getLimit() == null ? sb.toString() : sb.append(" LIMIT ").append(rows).toString();
    }

    private String projection(List<SelectItem> items) {
        if (items == null || items.isEmpty() || items.size() > 128) throw unsupported();
        var columns = new StringJoiner(", ");
        for (SelectItem item : items) {
            if (item instanceof AllColumns) columns.add("*");
            else if (item instanceof SelectExpressionItem column) {
                String value = expression(column.getExpression());
                if (column.getAlias() != null) value += " AS " + quote(name(column.getAlias().getName()));
                columns.add(value);
            } else throw unsupported();
        }
        return columns.toString();
    }

    private String expressions(List<? extends Expression> items) {
        if (items == null || items.size() > 128) throw unsupported();
        return items.stream().map(this::expression).collect(Collectors.joining(", "));
    }

    private String argument(Argument arg) {
        String key = ":v" + arguments.size();
        arguments.add(arg);
        return key;
    }

    private String expression(Expression value) {
        if (value instanceof JdbcNamedParameter p && p.getName().matches("param[0-9]+")) {
            return argument(new Argument(paths.get(Integer.parseInt(p.getName().substring(5)) - 1), null));
        }
        if (value instanceof Column column) {
            if (local) {
                String path = column.getFullyQualifiedName();
                if (!VisualTransforms.path(path)) throw unsupported();
                return path;
            }
            if (column.getTable() != null) {
                String qualifier = name(column.getTable().getFullyQualifiedName());
                if (conflict && "excluded".equals(qualifier)) {
                    columnCount++;
                    return "EXCLUDED." + quote(name(column.getColumnName()));
                }
                if (!qualifier.equals(alias)) throw unsupported();
            }
            if ("true".equalsIgnoreCase(column.getColumnName()) || "false".equalsIgnoreCase(column.getColumnName())) {
                return Boolean.toString(Boolean.parseBoolean(column.getColumnName()));
            }
            columnCount++;
            return quote(name(column.getColumnName()));
        }
        if (value instanceof StringValue literal) {
            String text = literal.getNotExcapedValue();
            return local ? "'" + text.replace("'", "''") + "'" : argument(new Argument(null, text));
        }
        if (value instanceof LongValue number) return number.getBigIntegerValue().toString();
        if (value instanceof DoubleValue number && Double.isFinite(number.getValue())) return Double.toString(number.getValue());
        if (value instanceof NullValue) return "NULL";
        if (!local && value instanceof CastExpression cast && cast.getType() != null) {
            String type = cast.getType().getDataType().toLowerCase(Locale.ROOT);
            if (!Set.of("int", "integer", "bigint", "numeric", "real", "text", "date", "timestamp", "timestamptz",
                "boolean", "uuid").contains(type) || cast.getType().getArgumentsStringList() != null ||
                cast.getType().getArrayData() != null && !cast.getType().getArrayData().isEmpty()) throw unsupported();
            return "CAST(" + expression(cast.getLeftExpression()) + " AS " + type + ")";
        }
        if (value instanceof CaseExpression test && test.getWhenClauses().size() <= 16) {
            StringBuilder sql = new StringBuilder("CASE");
            if (test.getSwitchExpression() != null) sql.append(" ").append(expression(test.getSwitchExpression()));
            for (var branch : test.getWhenClauses()) {
                sql.append(" WHEN ").append(expression(branch.getWhenExpression()))
                    .append(" THEN ").append(expression(branch.getThenExpression()));
            }
            if (test.getElseExpression() != null) sql.append(" ELSE ").append(expression(test.getElseExpression()));
            return sql.append(" END").toString();
        }
        if (value instanceof AllColumns) return "*";
        if (value instanceof Parenthesis p) return "(" + expression(p.getExpression()) + ")";
        if (value instanceof SignedExpression signed && (signed.getSign() == '-' || signed.getSign() == '+')) {
            return signed.getSign() + "(" + expression(signed.getExpression()) + ")";
        }
        if (value instanceof NotExpression not) return "NOT (" + expression(not.getExpression()) + ")";
        if (value instanceof IsNullExpression check) return expression(check.getLeftExpression()) +
            (check.isNot() ? " IS NOT NULL" : " IS NULL");
        if (value instanceof Between between) return "(" + expression(between.getLeftExpression()) +
            (between.isNot() ? " NOT BETWEEN " : " BETWEEN ") + expression(between.getBetweenExpressionStart()) +
            " AND " + expression(between.getBetweenExpressionEnd()) + ")";
        if (value instanceof InExpression in && in.getRightItemsList() instanceof ExpressionList list) {
            return expression(in.getLeftExpression()) + (in.isNot() ? " NOT IN (" : " IN (") + expressions(list.getExpressions()) + ")";
        }
        if (value instanceof LikeExpression like && like.getEscape() == null) {
            return expression(like.getLeftExpression()) + (like.isNot() ? " NOT " : " ") +
                (like.isCaseInsensitive() ? "ILIKE " : "LIKE ") + expression(like.getRightExpression());
        }
        if (value instanceof BinaryExpression binary && OPERATORS.contains(binary.getStringExpression().toUpperCase(Locale.ROOT))) {
            return "(" + expression(binary.getLeftExpression()) + " " + binary.getStringExpression().toUpperCase(Locale.ROOT)
                + " " + expression(binary.getRightExpression()) + ")";
        }
        if (value instanceof Function fn && FUNCTIONS.contains(fn.getName().toLowerCase(Locale.ROOT))
            && fn.getMultipartName().size() == 1 && fn.getNamedParameters() == null && fn.getAttribute() == null
            && fn.getOrderByElements() == null && fn.getKeep() == null) {
            return fn.getName().toLowerCase(Locale.ROOT) + "(" + (fn.isDistinct() ? "DISTINCT " : "") +
                (fn.getParameters() == null ? "" : expressions(fn.getParameters().getExpressions())) + ")";
        }
        throw unsupported();
    }
}
