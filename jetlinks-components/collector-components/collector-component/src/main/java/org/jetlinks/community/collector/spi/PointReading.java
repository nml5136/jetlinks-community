package org.jetlinks.community.collector.spi;

/** The driver defines the raw representation. Invalid samples must never substitute zero. */
public record PointReading(String pointId, String raw, Object value, long timestamp, String quality, String error) {
}
