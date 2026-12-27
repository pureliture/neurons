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
        @Value("${rag-ingress.nats.reconnect-wait-ms:2000}") long reconnectWaitMs
    ) throws IOException, InterruptedException {
        Options options = buildOptions(natsUrl, maxReconnects, Duration.ofMillis(reconnectWaitMs));
        return Nats.connect(options);
    }

    static Options buildOptions(String natsUrl, int maxReconnects, Duration reconnectWait) {
        return new Options.Builder()
            .server(natsUrl)
            .maxReconnects(maxReconnects)
            .reconnectWait(reconnectWait)
            .connectionListener(connectionEventLogger())
            .errorListener(errorEventLogger())
            .build();
    }

    static ConnectionListener connectionEventLogger() {
        return (connection, type) -> {
            String server = connection == null ? "unknown" : connection.getConnectedUrl();
            switch (type) {
                case CLOSED ->
                    LOG.error("nats_connection_event type=CLOSED server={} — connection terminally closed; publishes will fail until restart or recreation", server);
                case DISCONNECTED ->
                    LOG.warn("nats_connection_event type=DISCONNECTED server={}", server);
                case RECONNECTED ->
                    LOG.info("nats_connection_event type=RECONNECTED server={}", server);
                case CONNECTED ->
                    LOG.info("nats_connection_event type=CONNECTED server={}", server);
                default ->
                    LOG.debug("nats_connection_event type={} server={}", type, server);
            }
        };
    }

    static ErrorListener errorEventLogger() {
        return new ErrorListener() {
            @Override
            public void errorOccurred(Connection conn, String error) {
                LOG.warn("nats_error event=errorOccurred detail={}", error);
            }

            @Override
            public void exceptionOccurred(Connection conn, Exception exp) {
                LOG.warn("nats_error event=exceptionOccurred class={} detail={}",
                    exp == null ? "unknown" : exp.getClass().getSimpleName(),
                    exp == null ? "" : exp.getMessage());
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
