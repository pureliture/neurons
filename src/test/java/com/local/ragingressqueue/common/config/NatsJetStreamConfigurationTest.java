package com.local.ragingressqueue.common.config;

import io.nats.client.Options;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class NatsJetStreamConfigurationTest {
    @Test
    void defaultReconnectPolicyIsUnlimitedSoLongOutagesDoNotKillTheConnection() {
        // PK-1236 regression: jnats default maxReconnects (60) is exhausted within
        // minutes of an outage, after which the connection is terminally closed and
        // every publish fails until pod restart. The fix must default to unlimited.
        Options options = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", NatsJetStreamConfiguration.DEFAULT_MAX_RECONNECTS,
            NatsJetStreamConfiguration.DEFAULT_RECONNECT_WAIT);

        assertThat(NatsJetStreamConfiguration.DEFAULT_MAX_RECONNECTS).isEqualTo(-1);
        assertThat(options.getMaxReconnect()).isEqualTo(-1);
        assertThat(options.getReconnectWait()).isEqualTo(Duration.ofSeconds(2));
    }

    @Test
    void reconnectPolicyIsConfigurableForOperators() {
        Options options = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", 120, Duration.ofMillis(500));

        assertThat(options.getMaxReconnect()).isEqualTo(120);
        assertThat(options.getReconnectWait()).isEqualTo(Duration.ofMillis(500));
    }

    @Test
    void connectionAndErrorListenersAreWiredSoFailuresAreNotSilent() {
        Options options = NatsJetStreamConfiguration.buildOptions(
            "nats://example:4222", -1, Duration.ofSeconds(2));

        assertThat(options.getConnectionListener()).isNotNull();
        assertThat(options.getErrorListener()).isNotNull();
    }
}
