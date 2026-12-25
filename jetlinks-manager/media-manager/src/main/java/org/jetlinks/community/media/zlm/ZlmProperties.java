package org.jetlinks.community.media.zlm;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Map;

/**
 * Station-side settings only. Reserve a distinct app per station on a shared media server.
 * Never expose this object, its secret or the RTSP locations to a browser.
 */
@Getter
@Setter
@ConfigurationProperties(prefix = "media.zlm")
public class ZlmProperties {

    private String baseUrl;
    private String secret;
    private String app = "jetlinks";
    private Map<String, String> sources = Map.of();

}
