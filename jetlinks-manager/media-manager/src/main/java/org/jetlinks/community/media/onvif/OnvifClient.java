package org.jetlinks.community.media.onvif;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.springframework.http.HttpHeaders;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.w3c.dom.Element;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.netty.http.client.HttpClient;

import java.net.URI;
import java.net.URLEncoder;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.jetlinks.community.media.onvif.OnvifXml.*;

/** ONVIF Device + Media 1 client. Addresses and credentials come only from station configuration. */
@Component
public class OnvifClient {

    private final WebClient web = WebClient.builder()
        .clientConnector(new ReactorClientHttpConnector(HttpClient.create().followRedirect(false)))
        .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(2 * 1024 * 1024))
        .build();

    /** id is the physical VideoSource token, not a profile or encoder token. The URL is server-only. */
    public record Channel(String id, String name, @JsonIgnore String rtspUrl) {
        @Override
        public String toString() {
            return "Channel[id=" + id + "]";
        }
    }

    /** One explicit WS-Discovery probe on the configured IPv4 interface. Never connects to discovered hosts. */
    public Mono<List<String>> discover(String localIp) {
        return OnvifDiscovery.discover(localIp);
    }

    /** Require a complete profile list. An individual unavailable input retains its source ID and a null URI. */
    public Mono<List<Channel>> catalog(String endpoint, String username, String password) {
        return Mono.defer(() -> {
            URI device = service(endpoint);
            var auth = new OnvifAuth(username, password);
            return adjustClock(device, auth)
                .then(Mono.defer(() -> call(device, auth, DEVICE, "GetCapabilities",
                                            "<tds:Category>Media</tds:Category>", true)))
                .map(body -> mediaAddress(device, body))
                .flatMap(media -> call(media, auth, MEDIA, "GetProfiles", "", true)
                    .map(OnvifClient::profiles)
                    // Many embedded NVRs serialize SOAP requests and digest nonce counts.
                    .flatMapMany(Flux::fromIterable)
                    .concatMap(profile -> call(media, auth, MEDIA, "GetStreamUri", profile.request(), true)
                        // An NVR can return a SOAP fault for an unplugged input. Do not drop its healthy peers.
                        // Validate successful replies outside the fallback so unsafe URI responses reject the snapshot.
                        .onErrorResume(error -> Mono.empty())
                        .map(body -> new Channel(profile.id(), profile.name(), streamUri(device,
                            text(child(body, "MediaUri"), "Uri"), username, password)))
                        .defaultIfEmpty(new Channel(profile.id(), profile.name(), null)), 1)
                    .collectList());
        }).timeout(Duration.ofMinutes(2), Mono.error(new IllegalStateException("ONVIF 通道同步超时")));
    }

    private Mono<Void> adjustClock(URI device, OnvifAuth auth) {
        long start = System.currentTimeMillis();
        return call(device, auth, DEVICE, "GetSystemDateAndTime", "", true)
            .doOnNext(body -> {
                Element utc = child(child(body, "SystemDateAndTime"), "UTCDateTime");
                Element date = child(utc, "Date");
                Element time = child(utc, "Time");
                long millis = LocalDateTime.of(Integer.parseInt(text(date, "Year")), Integer.parseInt(text(date, "Month")),
                                               Integer.parseInt(text(date, "Day")), Integer.parseInt(text(time, "Hour")),
                                               Integer.parseInt(text(time, "Minute")), Integer.parseInt(text(time, "Second")))
                    .toInstant(ZoneOffset.UTC).toEpochMilli();
                auth.clockOffset(millis - (start + System.currentTimeMillis()) / 2);
            })
            // Older devices may omit UTC or restrict this pre-auth operation. Only clock sync is optional.
            .onErrorResume(error -> Mono.empty())
            .then();
    }

    private Mono<Element> call(URI endpoint, OnvifAuth auth, String service, String operation,
                               String content, boolean retryDigest) {
        String action = service + "/" + operation;
        String prefix = DEVICE.equals(service) ? "tds" : "trt";
        String security = operation.equals("GetSystemDateAndTime") ? "" : auth.security();
        String envelope = """
            <s:Envelope xmlns:s="%s" xmlns:tds="%s" xmlns:trt="%s" xmlns:tt="http://www.onvif.org/ver10/schema">
              <s:Header>%s</s:Header>
              <s:Body><%s:%s>%s</%s:%s></s:Body>
            </s:Envelope>
            """.formatted(SOAP, DEVICE, MEDIA, security, prefix, operation, content, prefix, operation);
        String authorization = auth.authorization(endpoint);
        return web.post().uri(endpoint)
            .header(HttpHeaders.CONTENT_TYPE, "application/soap+xml; charset=utf-8; action=\"" + action + "\"")
            .header("SOAPAction", "\"" + action + "\"")
            .headers(headers -> {
                if (authorization != null) {
                    headers.set(HttpHeaders.AUTHORIZATION, authorization);
                }
            })
            .bodyValue(envelope.getBytes(UTF_8))
            .exchangeToMono(response -> {
                if (response.statusCode().value() == 401 && retryDigest
                    && auth.challenge(response.headers().header(HttpHeaders.WWW_AUTHENTICATE))) {
                    return response.releaseBody().then(Mono.defer(() ->
                        call(endpoint, auth, service, operation, content, false)));
                }
                if (!response.statusCode().is2xxSuccessful()) {
                    return Mono.error(new IllegalStateException());
                }
                return response.bodyToMono(byte[].class)
                    .publishOn(Schedulers.boundedElastic())
                    .map(bytes -> {
                        Element body = child(envelope(bytes), "Body");
                        Element result = child(body, operation + "Response");
                        if (result == null || child(body, "Fault") != null) {
                            throw new IllegalStateException();
                        }
                        return result;
                    });
            })
            .switchIfEmpty(Mono.error(new IllegalStateException()))
            .timeout(Duration.ofSeconds(8))
            .onErrorMap(error -> new IllegalStateException("ONVIF " + operation + " 请求失败，请检查设备、认证和时钟"));
    }

    private static URI mediaAddress(URI device, Element response) {
        String address = text(child(child(response, "Capabilities"), "Media"), "XAddr");
        URI media = service(address);
        if (!device.getScheme().equalsIgnoreCase(media.getScheme())
            || !device.getHost().equalsIgnoreCase(media.getHost()) || port(device) != port(media)) {
            throw new IllegalStateException("ONVIF 媒体服务与配置的设备地址不同源");
        }
        return media;
    }

    private static int port(URI uri) {
        return uri.getPort() >= 0 ? uri.getPort() : "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    public static URI service(String value) {
        URI uri = address(value);
        if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
            || uri.getUserInfo() != null || uri.getRawQuery() != null) {
            throw new IllegalArgumentException("ONVIF 服务地址无效");
        }
        return uri;
    }

    private static URI address(String value) {
        try {
            URI uri = URI.create(value);
            if (uri.getHost() != null && uri.getFragment() == null && uri.getPort() != 0 && uri.getPort() <= 65535) {
                return uri;
            }
        } catch (IllegalArgumentException | NullPointerException ignored) {
            // URI syntax exceptions include the complete credential-bearing input.
        }
        throw new IllegalArgumentException("ONVIF 地址无效");
    }

    private static String streamUri(URI device, String value, String username, String password) {
        URI uri = address(value);
        if (!("rtsp".equalsIgnoreCase(uri.getScheme()) || "rtsps".equalsIgnoreCase(uri.getScheme()))
            || !device.getHost().equalsIgnoreCase(uri.getHost())) {
            throw new IllegalStateException("ONVIF 流地址必须是同一设备的 RTSP 地址");
        }
        String userInfo = username == null || username.isBlank() ? ""
            : encoded(username) + ":" + encoded(password == null ? "" : password) + "@";
        return uri.getScheme() + "://" + userInfo + uri.getHost() + (uri.getPort() < 0 ? "" : ":" + uri.getPort())
            + uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
    }

    private static String encoded(String value) {
        return URLEncoder.encode(value, UTF_8).replace("+", "%20");
    }

    private record Profile(String id, String name, String token, boolean h264, long pixels) {
        String request() {
            return """
                <trt:StreamSetup><tt:Stream>RTP-Unicast</tt:Stream>
                  <tt:Transport><tt:Protocol>RTSP</tt:Protocol></tt:Transport>
                </trt:StreamSetup><trt:ProfileToken>%s</trt:ProfileToken>
                """.formatted(escape(token));
        }

        Profile preferred(Profile other) {
            if (h264 != other.h264) {
                return h264 ? this : other;
            }
            return pixels >= other.pixels ? this : other;
        }
    }

    private static List<Profile> profiles(Element response) {
        Map<String, Profile> profiles = new LinkedHashMap<>();
        for (Element profile : children(response, "Profiles")) {
            Element source = child(profile, "VideoSourceConfiguration");
            Element encoder = child(profile, "VideoEncoderConfiguration");
            if (source == null && encoder == null) {
                continue; // e.g. an audio-only profile
            }
            String id = text(source, "SourceToken");
            String token = profile.getAttribute("token");
            if (id.isBlank() || token.isBlank()) {
                throw new IllegalStateException("ONVIF 视频配置缺少通道或码流标识");
            }
            String name = text(source, "Name");
            if (name.isBlank()) {
                name = text(profile, "Name");
            }
            boolean h264 = "H264".equalsIgnoreCase(text(encoder, "Encoding"));
            Element resolution = child(encoder, "Resolution");
            long pixels = 0;
            if (resolution != null) {
                try {
                    pixels = (long) Integer.parseInt(text(resolution, "Width")) * Integer.parseInt(text(resolution, "Height"));
                } catch (NumberFormatException ignored) {
                    throw new IllegalStateException("ONVIF 码流分辨率无效");
                }
            }
            profiles.merge(id, new Profile(id, name.isBlank() ? id : name, token, h264, pixels), Profile::preferred);
        }
        if (profiles.isEmpty()) {
            throw new IllegalStateException("ONVIF 未返回视频通道");
        }
        return List.copyOf(profiles.values());
    }
}
