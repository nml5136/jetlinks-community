package org.jetlinks.community.collector.spi;

import java.math.BigDecimal;
import java.math.RoundingMode;

/** Numeric conversion shared by tag-based drivers. Preserve exact integer values and reject non-finite samples. */
public final class NumericValue {
    private NumericValue() {
    }

    public static void validate(PointConfig.Kind kind, BigDecimal factor, Integer scale) {
        if (kind != PointConfig.Kind.NUMBER && (factor != null || scale != null)) {
            throw new IllegalArgumentException("仅数值点位可设置缩放和小数位");
        }
        if (factor != null && (!Double.isFinite(factor.doubleValue()) || factor.doubleValue() == 0)
            || scale != null && (scale < 0 || scale > 16)) {
            throw new IllegalArgumentException("倍率必须为有限非零数，小数位范围为 0–16");
        }
    }

    public static BigDecimal convert(Object value, BigDecimal factor, Integer scale) {
        if (!(value instanceof Number number) || !Double.isFinite(number.doubleValue())) {
            throw new IllegalArgumentException("数值类型不匹配或数值无效");
        }
        BigDecimal result = new BigDecimal(number.toString());
        if (factor != null) {
            result = result.multiply(factor);
        }
        if (!Double.isFinite(result.doubleValue())) {
            throw new IllegalArgumentException("缩放结果超出范围");
        }
        return scale == null ? result : result.setScale(scale, RoundingMode.HALF_UP);
    }
}
