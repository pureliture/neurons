package com.local.ragingressqueue.common.config;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.nats.client.Connection;
import io.nats.client.ConnectionListener;
import io.nats.client.ErrorListener;
import io.nats.client.Options;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class NatsJetStreamConfigurationTest {
    private static final String SENSITIVE_URL = "nats://synthetic-user:synthetic-secret@private-test.invalid:4222";

    @Test
    void defaultReconnectPolicyIsUnlimitedSoLongOutagesDoNotKillTheConnection() {
        // PK-1236 regression: jnats default maxReconnects (60) is exhausted within
        // minutes of an outage, after which the connection is terminally closed and
        // every publish fails until pod restart. The fix must default to unlimited.
        Options options = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", NatsJetStreamConfiguration.DEFAULT_MAX_RECONNECTS,
            NatsJetStreamConfiguration.DEFAULT_RECONNECT_WAIT, true);

        assertThat(NatsJetStreamConfiguration.DEFAULT_MAX_RECONNECTS).isEqualTo(-1);
        assertThat(options.getMaxReconnect()).isEqualTo(-1);
        assertThat(options.getReconnectWait()).isEqualTo(Duration.ofSeconds(2));
    }

    @Test
    void reconnectPolicyIsConfigurableForOperators() {
        Options options = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", 120, Duration.ofMillis(500), true);

        assertThat(options.getMaxReconnect()).isEqualTo(120);
        assertThat(options.getReconnectWait()).isEqualTo(Duration.ofMillis(500));
    }

    @Test
    void apiProfileDisablesReconnectBufferingButWorkerProfileKeepsTheDefault() {
        Options apiOptions = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", -1, Duration.ofSeconds(2), true);
        Options workerOptions = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", -1, Duration.ofSeconds(2), false);

        assertThat(apiOptions.getReconnectBufferSize()).isZero();
        assertThat(workerOptions.getReconnectBufferSize()).isEqualTo(Options.DEFAULT_RECONNECT_BUF_SIZE);
    }

    @Test
    void connectionAndErrorListenersAreWiredSoFailuresAreNotSilent() {
        Options options = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", -1, Duration.ofSeconds(2), true);

        assertThat(options.getConnectionListener()).isNotNull();
        assertThat(options.getErrorListener()).isNotNull();
    }

    @Test
    @SuppressWarnings("deprecation")
    void listenersEmitSafeOrderedEventsWithoutHostCredentialsOrThrowableDetails() {
        Connection connection = connectionReturningSensitiveUrl();
        ConnectionListener connectionListener = NatsJetStreamConfiguration.connectionEventLogger();
        ErrorListener errorListener = NatsJetStreamConfiguration.errorEventLogger();

        Logger logger = (Logger) LoggerFactory.getLogger(NatsJetStreamConfiguration.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            connectionListener.connectionEvent(connection, ConnectionListener.Events.CONNECTED);
            connectionListener.connectionEvent(connection, ConnectionListener.Events.DISCONNECTED);
            connectionListener.connectionEvent(connection, ConnectionListener.Events.RECONNECTED);
            connectionListener.connectionEvent(connection, ConnectionListener.Events.CLOSED);
            errorListener.errorOccurred(connection, SENSITIVE_URL);
            errorListener.exceptionOccurred(connection, new IOException(SENSITIVE_URL));
        } finally {
            logger.detachAppender(appender);
        }

        assertThat(appender.list)
            .extracting(ILoggingEvent::getFormattedMessage)
            .containsExactly(
                "nats_connection_event type=CONNECTED",
                "nats_connection_event type=DISCONNECTED",
                "nats_connection_event type=RECONNECTED",
                "nats_connection_event type=CLOSED; connection terminally closed; publishes will fail until restart or recreation",
                "nats_error event=errorOccurred",
                "nats_error event=exceptionOccurred class=IOException");
        assertThat(appender.list)
            .extracting(ILoggingEvent::getLevel)
            .containsExactly(Level.INFO, Level.WARN, Level.INFO, Level.ERROR, Level.WARN, Level.WARN);
        assertThat(appender.list).allSatisfy(event -> {
            assertThat(event.getThrowableProxy()).isNull();
            assertThat(event.getFormattedMessage()).doesNotContain(SENSITIVE_URL)
                .doesNotContain("synthetic-secret")
                .doesNotContain("private-test.invalid");
        });
    }

    private static Connection connectionReturningSensitiveUrl() {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
                if (method.getDeclaringClass() == Object.class) {
                    return switch (method.getName()) {
                        case "equals" -> proxy == args[0];
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "toString" -> "sensitive-url-Connection";
                        default -> throw new AssertionError("unexpected Object method " + method);
                    };
                }
                if (method.getName().equals("getConnectedUrl")) {
                    return SENSITIVE_URL;
                }
                throw new AssertionError("unexpected connection call in listener test: " + method);
            });
    }
}
