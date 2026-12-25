package org.jetlinks.community.rule.engine.visual;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.Map;
import java.util.function.Function;

/** Small arithmetic grammar. No access to classes, methods, variables outside the message or eval. */
final class VisualExpression {
    private static final MathContext PRECISION = MathContext.DECIMAL64;
    private final String node;
    private final String text;
    private int pos;

    private VisualExpression(String node, String text) {
        this.node = node;
        this.text = text;
    }

    interface Expr extends Function<Map<String, Object>, BigDecimal> {}

    static Expr parse(String node, String source) {
        String code = source.trim().replaceFirst("^return\\s+", "").replaceFirst(";$", "");
        if (code.length() > 256) {
            throw new VisualFlowException(node, "func", "表达式最多 256 个字符");
        }
        var parser = new VisualExpression(node, code);
        var result = parser.sum(0);
        if (parser.skip() != code.length()) {
            throw parser.error();
        }
        return result;
    }

    private VisualFlowException error() {
        return new VisualFlowException(node, "func", "请使用数值字段、四则运算和括号，第 " + (pos + 1) + " 位无效");
    }

    private int skip() {
        while (pos < text.length() && Character.isWhitespace(text.charAt(pos))) {
            pos++;
        }
        return pos;
    }

    private boolean take(char token) {
        if (skip() < text.length() && text.charAt(pos) == token) {
            pos++;
            return true;
        }
        return false;
    }

    private Expr sum(int depth) {
        Expr result = term(depth);
        while (take('+') || take('-')) {
            boolean add = text.charAt(pos - 1) == '+';
            Expr left = result, right = term(depth);
            result = m -> add ? left.apply(m).add(right.apply(m), PRECISION)
                              : left.apply(m).subtract(right.apply(m), PRECISION);
        }
        return result;
    }

    private Expr term(int depth) {
        Expr result = atom(depth);
        while (take('*') || take('/') || take('%')) {
            char op = text.charAt(pos - 1);
            Expr left = result, right = atom(depth);
            result = m -> switch (op) {
                case '*' -> left.apply(m).multiply(right.apply(m), PRECISION);
                case '/' -> left.apply(m).divide(right.apply(m), PRECISION);
                default -> left.apply(m).remainder(right.apply(m), PRECISION);
            };
        }
        return result;
    }

    private Expr atom(int depth) {
        if (depth > 16 || skip() >= text.length()) {
            throw error();
        }
        if (take('-')) {
            Expr expr = atom(depth + 1);
            return m -> expr.apply(m).negate();
        }
        if (take('(')) {
            Expr expr = sum(depth + 1);
            if (!take(')')) {
                throw error();
            }
            return expr;
        }
        int start = pos;
        while (pos < text.length() && (Character.isLetterOrDigit(text.charAt(pos)) || "._".indexOf(text.charAt(pos)) >= 0)) {
            pos++;
        }
        String token = text.substring(start, pos);
        if (token.matches("[0-9]{1,18}(?:\\.[0-9]{1,12})?")) {
            BigDecimal literal = new BigDecimal(token);
            return m -> literal;
        }
        String field = token.replaceFirst("^msg\\.", "");
        if (!VisualTransforms.readable(field)) {
            throw error();
        }
        return m -> {
            Object value = m.get(field);
            if (!(value instanceof Number number) || !Double.isFinite(number.doubleValue())) {
                throw new VisualFlowException(node, "func", "缺少数值字段 " + field);
            }
            return new BigDecimal(number.toString(), PRECISION);
        };
    }
}
