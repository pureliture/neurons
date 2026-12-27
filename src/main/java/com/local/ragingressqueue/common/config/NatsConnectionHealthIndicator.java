package com.local.ragingressqueue.common.config;

import io.nats.client.Connection;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Readiness signal for the NATS publish/consume path: reports UP only while the
 * shared connection is CONNECTED. Without this the pod stays Ready while every
 * publish fails (the zombie state behind PK-1236), because neither /healthz nor
 * the default actuator health reflect the connection.
 */
@Component
@Profile({"api", "worker"})
public class NatsConnectionHealthIndicator implements HealthIndicator {
    private final Connection connection;

    public NatsConnectionHealthIndicator(Connection connection) {
        this.connection = connection;
    }

    @Override
    public Health health() {
        Connection.Status status = connection.getStatus();
        Health.Builder builder = status == Connection.Status.CONNECTED ? Health.up() : Health.down();
        return builder
            .withDetail("natsStatus", status.name())
            .withDetail("connectedUrl", safeUrl())
            .build();
    }

    private String safeUrl() {
        try {
            String url = connection.getConnectedUrl();
            return url == null ? "none" : url;
        } catch (RuntimeException error) {
            return "unavailable";
        }
    }
}
