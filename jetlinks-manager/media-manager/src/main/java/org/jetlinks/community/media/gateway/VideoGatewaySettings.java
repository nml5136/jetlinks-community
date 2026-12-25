package org.jetlinks.community.media.gateway;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.netty.util.NetUtil;
import lombok.Getter;
import lombok.Setter;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.media.onvif.OnvifClient;
import org.jetlinks.community.media.zlm.ZlmClient;
import org.jetlinks.community.media.zlm.ZlmProperties;
import org.springframework.util.StringUtils;

import java.util.*;

import static com.fasterxml.jackson.annotation.JsonProperty.Access.READ_ONLY;
import static com.fasterxml.jackson.annotation.JsonProperty.Access.WRITE_ONLY;

/** Page form and validated runtime settings. Passwords are input-only on the HTTP contract. */
public final class VideoGatewaySettings {
    public static final String GB = "gb28181-2016";
    public static final String ONVIF = "onvif";

    private VideoGatewaySettings() {}

    @Getter
    @Setter
    public static class Profile {
        private String id;
        private String provider;
        private String name;
        private String description;
        private String version;
        private String bindIp;
        private int port = 5060;
        private String platformId;
        private String domain;
        private String advertisedIp;
        private int advertisedPort;
        private String mediaIp;
        private int keepaliveSeconds = 180;
        private int refreshSeconds = 120;
        private MediaServer zlm;
        private List<Endpoint> devices = List.of();

        /** Merge only secrets belonging to the same device and destination, then validate the entire change. */
        void prepare(Profile previous) {
            require(validId(id) && (GB.equals(provider) || ONVIF.equals(provider)), "请检查网关 ID 和接入方式");
            require(StringUtils.hasText(name) && name.length() <= 64 && (description == null || description.length() <= 255),
                    "网关名称不能为空且不超过 64 字，说明不超过 255 字");
            require(refreshSeconds >= 5 && refreshSeconds <= 86400, "目录同步间隔应为 5 至 86400 秒");
            boolean gb = GB.equals(provider);
            bindIp = optional(bindIp);
            if (gb) {
                require(validIp(bindIp) && validIp(advertisedIp) && validIp(mediaIp), "请填写正确的 SIP 和媒体 IPv4 地址");
                require(port > 0 && port <= 65535 && advertisedPort >= 0 && advertisedPort <= 65535, "SIP 端口无效");
                require(code(platformId) && domain != null && domain.matches("[a-zA-Z0-9.-]{1,128}"),
                        "请检查 SIP 域和 20 位 SIP ID");
                require(keepaliveSeconds > 0 && keepaliveSeconds <= 86400, "保活超时应为 1 至 86400 秒");
            } else {
                require(bindIp == null || validIp(bindIp), "ONVIF 发现网卡必须使用本机 IPv4 地址");
            }
            MediaServer oldServer = previous == null ? null : previous.zlm;
            if (zlm != null) {
                zlm.prepare(oldServer);
            }
            boolean sameServer = Objects.equals(zlm == null ? null : zlm.baseUrl,
                                                oldServer == null ? null : oldServer.baseUrl);
            Map<String, Endpoint> known = new HashMap<>();
            if (previous != null) {
                previous.devices.forEach(device -> known.put(device.deviceId, device));
            }
            require(devices != null, "设备列表无效");
            Set<String> parents = new HashSet<>();
            Set<String> external = new HashSet<>();
            Set<String> children = new HashSet<>();
            for (Endpoint device : devices) {
                require(device != null && validId(device.deviceId) && parents.add(device.deviceId),
                        "设备 ID 无效或重复");
                device.prepare(gb, known.get(device.deviceId), sameServer);
                require(external.add(gb ? device.externalId : device.endpoint), "设备注册编码或 ONVIF 地址重复");
                require(device.children.values().stream().allMatch(children::add), "同一子设备不能指定给多个通道");
            }
            require(Collections.disjoint(parents, children), "接入设备不能同时指定为子设备");
        }
    }

    @Getter
    @Setter
    public static class Endpoint {
        private String deviceId;
        private String externalId;
        private String endpoint;
        private String username;
        @JsonProperty(access = WRITE_ONLY)
        private String password;
        @JsonProperty(access = WRITE_ONLY)
        private boolean clearPassword;
        private String childProductId;
        private Map<String, String> children = Map.of();
        private boolean autoCreate = true;

        @JsonProperty(access = READ_ONLY)
        public boolean isPasswordSet() { return StringUtils.hasLength(password); }

        public boolean nvr() { return StringUtils.hasText(childProductId); }

        private void prepare(boolean gb, Endpoint old, boolean sameServer) {
            username = optional(username);
            childProductId = optional(childProductId);
            require(children != null && (nvr() ? validId(childProductId) : children.isEmpty()),
                    "请检查 NVR 子产品 ID，直连摄像头不能指定子设备");
            children.forEach((channel, child) -> require(channel != null
                && (gb ? code(channel) : channel.matches("[a-zA-Z0-9_.:-]{1,64}")) && validId(child),
                "通道编号或映射的子设备 ID 无效"));
            if (gb) {
                require(code(externalId), "国标设备注册编码应为 20 位数字");
                endpoint = null;
                username = null;
            } else {
                externalId = null;
                try {
                    endpoint = OnvifClient.service(endpoint).normalize().toASCIIString();
                } catch (IllegalArgumentException error) {
                    throw invalid("ONVIF 设备服务地址须为 HTTP(S)，不能包含账号、查询参数或片段");
                }
                require(username == null || (!username.contains(":") && username.chars().noneMatch(Character::isISOControl)),
                        "ONVIF 用户名无效");
            }
            require(!clearPassword || !isPasswordSet(), "不能同时清除密码和设置新密码");
            if (clearPassword) {
                password = null;
            } else if (!isPasswordSet() && old != null && old.isPasswordSet()) {
                boolean sameDevice = gb ? externalId.equals(old.externalId)
                    : sameServer && endpoint.equals(old.endpoint) && Objects.equals(username, old.username);
                require(sameDevice, "设备身份、用户名或服务地址已变更，请重新输入密码或明确清除密码");
                password = old.password;
            }
            clearPassword = false;
            require(!gb || StringUtils.hasText(password), "请填写国标设备接入密码");
            require(gb || username != null || !isPasswordSet(), "请填写 ONVIF 用户名");
        }
    }

    @Getter
    @Setter
    public static class MediaServer {
        private String baseUrl;
        private String app = "jetlinks";
        @JsonProperty(access = WRITE_ONLY)
        private String secret;

        @JsonProperty(access = READ_ONLY)
        public boolean isSecretSet() { return StringUtils.hasText(secret); }

        private void prepare(MediaServer old) {
            require(StringUtils.hasText(baseUrl), "请填写媒体服务地址");
            baseUrl = baseUrl.replaceFirst("/+$", "");
            if (!isSecretSet() && old != null && baseUrl.equals(old.baseUrl)) {
                secret = old.secret;
            }
            require(isSecretSet() && ZlmClient.validServer(baseUrl, app), "请检查媒体服务地址、应用名和密钥");
        }

        ZlmClient client() {
            ZlmProperties properties = new ZlmProperties();
            properties.setBaseUrl(baseUrl);
            properties.setSecret(secret);
            properties.setApp(app);
            return new ZlmClient(properties);
        }
    }

    private static String optional(String value) {
        return StringUtils.hasText(value) ? value : null;
    }

    private static boolean validIp(String ip) {
        return ip != null && NetUtil.isValidIpV4Address(ip);
    }

    private static boolean code(String id) {
        return id != null && id.matches("[0-9]{20}");
    }

    static boolean validId(String id) {
        return id != null && id.matches("[a-zA-Z0-9_-]{1,64}");
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw invalid(message);
        }
    }

    private static BusinessException invalid(String reason) {
        return new BusinessException(reason, 400);
    }
}
