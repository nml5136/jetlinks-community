package org.jetlinks.community.media.analytics;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import org.hswebframework.web.crud.annotation.EnableEasyormRepository;
import org.hswebframework.web.crud.configuration.EasyormConfiguration;
import org.hswebframework.web.crud.configuration.EntityFactoryConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Configuration
@EnableEasyormRepository("org.jetlinks.community.media.analytics.entity")
@Import({EntityFactoryConfiguration.class, EasyormConfiguration.class})
class AnalysisDatabase {
    @Bean
    ConnectionFactory connectionFactory() {
        return ConnectionFactories.get("r2dbc:h2:mem:///" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    }

    @Bean
    R2dbcTransactionManager transactionManager(ConnectionFactory factory) {
        return new R2dbcTransactionManager(factory);
    }

    @Bean
    AnalysisChannels channels() {
        return new AnalysisChannels() {
            public Flux<Channel> list() {
                return Flux.empty();
            }
            public Mono<Route> streamRoute(String source) {
                return Mono.error(new AssertionError("no live source in the lab"));
            }
            public Mono<Void> retain(String id, long version, boolean wait) {
                return Mono.error(new AssertionError("no live source in the lab"));
            }
        };
    }
}
