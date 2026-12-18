package org.jetlinks.community.collector;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.collector.spi.ChannelConfig;
import org.jetlinks.community.collector.spi.CollectorConnection;
import org.jetlinks.community.collector.spi.CollectorProvider;
import org.jetlinks.community.collector.spi.DriverDescriptor;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.TreeMap;

/** The provider ID is resolved only against trusted startup registrations, never a client-supplied class. */
@Component
public final class CollectorRegistry {
    private final Map<String, CollectorProvider<?>> providers = new TreeMap<>();
    private final ObjectMapper mapper;

    public CollectorRegistry(ObjectMapper mapper, List<CollectorProvider<?>> beans) {
        this.mapper = mapper;
        beans.forEach(this::register);
        ServiceLoader.load(CollectorProvider.class).forEach(this::register);
    }

    private void register(CollectorProvider<?> provider) {
        String id = provider.descriptor().id();
        if (id == null || !id.matches("[a-zA-Z0-9_-]{1,64}") || providers.putIfAbsent(id, provider) != null) {
            throw new IllegalStateException("采集驱动 ID 非法或重复：" + id);
        }
    }

    public List<DriverDescriptor> descriptors() {
        return providers.values().stream().map(CollectorProvider::descriptor).toList();
    }

    private CollectorProvider<?> require(String id) {
        CollectorProvider<?> provider = providers.get(id);
        if (provider == null) {
            throw new BusinessException("未安装采集驱动：" + id, 400);
        }
        return provider;
    }

    ChannelConfig parse(JsonNode body, String restrictedProvider) {
        if (!(body instanceof ObjectNode object)) {
            throw new BusinessException("请提交完整的采集通道配置", 400);
        }
        ObjectNode payload = object.deepCopy();
        JsonNode field = payload.remove("provider");
        String id = field == null ? restrictedProvider : field.textValue();
        if (id == null || id.isBlank() || restrictedProvider != null && !restrictedProvider.equals(id)) {
            throw new BusinessException("请检查通道的采集驱动", 400);
        }
        try {
            ChannelConfig config = mapper.readerFor(require(id).configType())
                .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .with(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .readValue(payload);
            if (!id.equals(config.provider())) {
                throw new BusinessException("驱动 ID 与通道类型不匹配", 400);
            }
            return config;
        } catch (IOException e) {
            throw new BusinessException("请检查通道、采集器与点表字段及其类型", 400);
        }
    }

    ObjectNode view(ChannelConfig config) {
        return mapper.<ObjectNode>valueToTree(config).put("provider", config.provider());
    }

    void validate(ChannelConfig config) {
        try {
            validate(require(config.provider()), config);
        } catch (IllegalArgumentException e) {
            throw new BusinessException(e.getMessage(), 400);
        }
    }

    private static <C extends ChannelConfig> void validate(CollectorProvider<C> driver, ChannelConfig config) {
        driver.validate(driver.configType().cast(config));
    }

    CollectorConnection open(ChannelConfig config) {
        return open(require(config.provider()), config);
    }

    private static <C extends ChannelConfig> CollectorConnection open(CollectorProvider<C> driver, ChannelConfig config) {
        return driver.open(driver.configType().cast(config));
    }
}
