package org.jetlinks.community.collector;

import java.math.BigDecimal;
import org.jetlinks.community.collector.spi.PointReading;

/** HTTP view only. Keep 64-bit integers and precise decimal values intact in the browser. */
public record CollectorDiagnostic(String collectorId, String pointId, String raw, Object value, long timestamp,
                               String quality, String error, Long lastGoodTime) {

    static CollectorDiagnostic of(String collectorId, PointReading reading, Long lastGoodTime) {
        Object value = reading.value();
        if (value instanceof Long || value instanceof BigDecimal) {
            value = value.toString();
        }
        return new CollectorDiagnostic(collectorId, reading.pointId(), reading.raw(), value, reading.timestamp(),
                                    reading.quality(), reading.error(), lastGoodTime);
    }

    CollectorDiagnostic asOf(long now, long validity) {
        if ("GOOD".equals(quality) && now - timestamp > validity) {
            return new CollectorDiagnostic(collectorId, pointId, raw, null, timestamp,
                                        "STALE", "已超过轮询周期和请求超时", lastGoodTime);
        }
        return this;
    }
}
