package com.local.ragingressqueue.common.config;

import io.nats.client.Connection;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class NatsConnectionHealthIndicatorTest {
    @Test
    void healthIsUpOnlyWhileConnected() {
        AtomicReference<Connection.Status> status = new AtomicReference<>(Connection.Status.CONNECTED);
        NatsConnectionHealthIndicator indicator = new NatsConnectionHealthIndicator(connectionWithStatus(status));

        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
        assertThat(indicator.health().getDetails()).containsEntry("natsStatus", "CONNECTED")
            .containsOnlyKeys("natsStatus");
    }

    @Test
    void healthIsDownDuringOutageAndRecoversWithoutRestart() {
        // 장애→복구 전이 회귀: 연결 상태가 끊기면 즉시 DOWN, 재연결되면 다시 UP.
        AtomicReference<Connection.Status> status = new AtomicReference<>(Connection.Status.CONNECTED);
        NatsConnectionHealthIndicator indicator = new NatsConnectionHealthIndicator(connectionWithStatus(status));

        status.set(Connection.Status.DISCONNECTED);
        Health duringOutage = indicator.health();
        assertThat(duringOutage.getStatus()).isEqualTo(Status.DOWN);
        assertThat(duringOutage.getDetails()).containsEntry("natsStatus", "DISCONNECTED")
            .containsOnlyKeys("natsStatus");

        status.set(Connection.Status.RECONNECTING);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);

        status.set(Connection.Status.CONNECTED);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
    }

    @Test
    void terminallyClosedConnectionIsReportedDown() {
        // 장기 단절로 maxReconnect를 소진해 CLOSED가 되는 최악 상태도 DOWN으로 보고돼야
        // 좀비 Ready(준비됐지만 publish 불가)가 더 이상 발생하지 않는다.
        AtomicReference<Connection.Status> status = new AtomicReference<>(Connection.Status.CLOSED);
        NatsConnectionHealthIndicator indicator = new NatsConnectionHealthIndicator(connectionWithStatus(status));

        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
        assertThat(indicator.health().getDetails()).containsEntry("natsStatus", "CLOSED")
            .containsOnlyKeys("natsStatus");
    }

    private static Connection connectionWithStatus(AtomicReference<Connection.Status> status) {
        InvocationHandler handler = (proxy, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "equals" -> proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "toString" -> "fake-Connection";
                    default -> throw new AssertionError("unexpected Object method " + method);
                };
            }
            if (method.getName().equals("getStatus")) {
                return status.get();
            }
            if (method.getName().equals("getConnectedUrl")) {
                throw new AssertionError("getConnectedUrl must not be called by health indicator");
            }
            throw new AssertionError("unexpected connection call in health indicator test: " + method);
        };
        Object proxy = Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, handler);
        return Connection.class.cast(proxy);
    }
}
