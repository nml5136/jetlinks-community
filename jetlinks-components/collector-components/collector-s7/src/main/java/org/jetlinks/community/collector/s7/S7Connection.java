package org.jetlinks.community.collector.s7;

import org.apache.plc4x.java.api.PlcConnection;
import org.apache.plc4x.java.api.messages.PlcReadResponse;
import org.apache.plc4x.java.api.model.PlcTag;
import org.apache.plc4x.java.api.types.PlcResponseCode;
import org.apache.plc4x.java.s7light.readwrite.S7LightDriver;
import org.jetlinks.community.collector.spi.CollectorConfig;
import org.jetlinks.community.collector.spi.PointConfig;
import org.jetlinks.community.collector.spi.PointReading;
import org.jetlinks.community.collector.spi.SerialCollectorConnection;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;

final class S7Connection extends SerialCollectorConnection<PlcConnection> {
    private final String url;

    S7Connection(S7Channel config) {
        super(config);
        url = "s7-light:tcp://" + config.host() + ":" + config.port()
            + "?remote-rack=" + config.rack() + "&remote-slot=" + config.slot()
            + "&controller-type=" + config.controller() + "&default-timeout=" + config.requestTimeout();
    }

    @Override
    protected Mono<PlcConnection> create() {
        return Mono.fromCallable(() -> new S7LightDriver().getConnection(url))
                   .subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    protected Mono<Void> connect(PlcConnection client) {
        return Mono.<Void>fromCallable(() -> {
            client.connect();
            return null;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    protected Mono<Void> disconnect(PlcConnection client) {
        return Mono.<Void>fromCallable(() -> {
            client.close();
            return null;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private record Tag(S7Point point, PlcTag tag) {
        PointReading read(PlcReadResponse response, long now) {
            try {
                PlcResponseCode status = response.getResponseCode(point.id());
                if (status != PlcResponseCode.OK) {
                    return new PointReading(point.id(), null, null, now, "IO_ERROR", "S7 读失败：" + status);
                }
                return point.decode(response.getObject(point.id()), now);
            } catch (RuntimeException error) {
                return new PointReading(point.id(), null, null, now, "DECODE_ERROR", "请检查 S7 地址和数据类型");
            }
        }
    }

    @Override
    public Flux<List<PointReading>> readBlocks(CollectorConfig collector, List<? extends PointConfig> points) {
        List<Tag> tags = points.stream().map(S7Point.class::cast).map(p -> new Tag(p, p.tag())).toList();
        // PLC4X splits these bounded requests further according to the negotiated PDU.
        return Flux.fromIterable(tags).buffer(16).concatMap(batch -> exchange(client -> {
            var builder = client.readRequestBuilder();
            batch.forEach(tag -> builder.addTag(tag.point().id(), tag.tag()));
            return Mono.fromFuture(builder.build().execute()).map(response -> {
                long now = System.currentTimeMillis();
                return batch.stream().map(tag -> tag.read(response, now)).toList();
            });
        }), 0);
    }
}
