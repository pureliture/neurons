package com.local.ragingressqueue.common.config;
import com.local.ragingressqueue.adapter.infra.nats.SubjectRouter;
import com.local.ragingressqueue.adapter.infra.nats.IngestJobMessageCodec;

import io.nats.client.Connection;
import io.nats.client.ConnectionListener;
import io.nats.client.ErrorListener;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.Nats;
import io.nats.client.Options;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;

import java.io.IOException;
import java.time.Duration;

@Configuration
@Profile({"api", "worker"})
public class NatsJetStreamConfiguration {
    private static final Logger LOG = LoggerFactory.getLogger(NatsJetStreamConfiguration.class);

    /**
     * Default to unlimited reconnects: a long upstream outage must not permanently
     * kill the shared connection (jnats default maxReconnects of 60 is exhausted
     * within minutes, after which every publish fails until pod restart).
     */
    static final int DEFAULT_MAX_RECONNECTS = -1;
    static final Duration DEFAULT_RECONNECT_WAIT = Duration.ofSeconds(2);

    @Bean(destroyMethod = "close")
    Connection natsConnection(
        @Value("${rag-ingress.nats.url}") String natsUrl,
        @Value("${rag-ingress.nats.max-reconnects:-1}") int maxReconnects,
        @Value("${rag-ingress.nats.reconnect-wait-ms:2000}") long reconnectWaitMs,
        Environment environment
    ) throws IOException, InterruptedException {
        Options options = buildOptions(natsUrl, maxReconnects, Duration.ofMillis(reconnectWaitMs),
            environment.acceptsProfiles(Profiles.of("api")));
        return Nats.connect(options);
    }

    static Options buildOptions(String natsUrl, int maxReconnects, Duration reconnectWait, boolean apiProfile) {
        Options.Builder builder = new Options.Builder()
            .server(natsUrl)
            .maxReconnects(maxReconnects)
            .reconnectWait(reconnectWait)
            .connectionListener(connectionEventLogger())
            .errorListener(errorEventLogger());
        if (apiProfile) {
            // Reject new ingress publishes while disconnected instead of sending them on reconnect.
            builder.reconnectBufferSize(0);
        }
        return builder.build();
    }

    static ConnectionListener connectionEventLogger() {
        return (connection, type) -> {
            switch (type) {
                case CLOSED ->
                    LOG.error("nats_connection_event type=CLOSED; connection terminally closed; publishes will fail until restart or recreation");
                case DISCONNECTED -> LOG.warn("nats_connection_event type=DISCONNECTED");
                case RECONNECTED -> LOG.info("nats_connection_event type=RECONNECTED");
                case CONNECTED -> LOG.info("nats_connection_event type=CONNECTED");
                default -> LOG.debug("nats_connection_event type={}", type);
            }
        };
    }

    static ErrorListener errorEventLogger() {
        return new ErrorListener() {
            @Override
            public void errorOccurred(Connection conn, String error) {
                LOG.warn("nats_error event=errorOccurred");
            }

            @Override
            public void exceptionOccurred(Connection conn, Exception exp) {
                LOG.warn("nats_error event=exceptionOccurred class={}",
                    exp == null ? "unknown" : exp.getClass().getSimpleName());
            }
        };
    }

    @Bean
    JetStreamManagement jetStreamManagement(Connection connection) throws IOException {
        return connection.jetStreamManagement();
    }

    @Bean
    JetStream jetStream(JetStreamManagement jetStreamManagement) {
        return jetStreamManagement.jetStream();
    }

    @Bean
    SubjectRouter subjectRouter() {
        return new SubjectRouter();
    }

    @Bean
    IngestJobMessageCodec ingestJobMessageCodec() {
        return new IngestJobMessageCodec();
    }
}
