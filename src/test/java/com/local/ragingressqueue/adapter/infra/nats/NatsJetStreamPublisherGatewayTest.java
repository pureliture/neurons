package com.local.ragingressqueue.adapter.infra.nats;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.nats.client.JetStream;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NatsJetStreamPublisherGatewayTest {
    @Test
    void publishFailureIsLoggedWithSubjectAndErrorClass() {
        // PK-1236 regression: publishes failed for 26+ hours with zero log lines.
        // The failure path must emit a warn log that carries subject and error class
        // (never payload or messageId).
        JetStream failingJetStream = failingJetStream();
        NatsJetStreamPublisherGateway gateway = new NatsJetStreamPublisherGateway(failingJetStream);

        Logger logger = (Logger) LoggerFactory.getLogger(NatsJetStreamPublisherGateway.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            assertThatThrownBy(() -> gateway.publish("rag.ingress.transcript", new byte[] {1}, "msg-id-secret"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("nats publish failed");
        } finally {
            logger.detachAppender(appender);
        }

        assertThat(appender.list).isNotEmpty();
        ILoggingEvent event = appender.list.get(0);
        assertThat(event.getLevel()).isEqualTo(Level.WARN);
        assertThat(event.getFormattedMessage()).contains("nats_publish_failed")
            .contains("rag.ingress.transcript")
            .contains("IOException");
        assertThat(event.getFormattedMessage()).doesNotContain("msg-id-secret");
    }

    private static JetStream failingJetStream() {
        return (JetStream) Proxy.newProxyInstance(JetStream.class.getClassLoader(), new Class<?>[] {JetStream.class},
            (proxy, method, args) -> {
                if (method.getDeclaringClass() == Object.class) {
                    return switch (method.getName()) {
                        case "equals" -> proxy == args[0];
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "toString" -> "failing-JetStream";
                        default -> throw new AssertionError("unexpected Object method " + method);
                    };
                }
                if (method.getName().equals("publish")) {
                    throw new IOException("io.nats.client: connection is closed");
                }
                throw new AssertionError("unexpected jetstream call: " + method);
            });
    }
}
