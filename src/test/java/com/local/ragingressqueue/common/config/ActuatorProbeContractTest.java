package com.local.ragingressqueue.common.config;

import io.nats.client.Connection;
import io.nats.client.Options;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import static org.assertj.core.api.Assertions.assertThat;

/** Probe contract: readiness must gate on NATS, liveness must not. Uses a fake Connection bean. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"spring.profiles.active=api", "rag-ingress.nats.url=nats://localhost:4222",
                  "rag-ingress.nats.provision-on-startup=false", "spring.main.allow-bean-definition-overriding=true"})
class ActuatorProbeContractTest {
    static final AtomicReference<Connection.Status> ST = new AtomicReference<>(Connection.Status.CONNECTED);

    @LocalServerPort int port;
    @org.springframework.beans.factory.annotation.Autowired org.springframework.context.ApplicationContext ctx;
    private final RestTemplate rt = new RestTemplate(); {
        rt.setErrorHandler(new org.springframework.web.client.DefaultResponseErrorHandler() {
            @Override public boolean hasError(org.springframework.http.client.ClientHttpResponse r) { return false; }
        });
    }

    @Test
    void readinessReflectsNatsWhileLivenessStaysUp() {
        ST.set(Connection.Status.CONNECTED);
        assertThat(rt.getForEntity(url("/actuator/health/readiness"), Map.class).getStatusCode().value()).isEqualTo(200);
        assertThat(rt.getForEntity(url("/actuator/health/liveness"), Map.class).getStatusCode().value()).isEqualTo(200);
        ST.set(Connection.Status.DISCONNECTED);
        assertThat(rt.getForEntity(url("/actuator/health/readiness"), Map.class).getStatusCode().value()).isEqualTo(503);
        assertThat(rt.getForEntity(url("/actuator/health/liveness"), Map.class).getStatusCode().value()).isEqualTo(200);
        ST.set(Connection.Status.CONNECTED);
        assertThat(rt.getForEntity(url("/actuator/health/readiness"), Map.class).getStatusCode().value()).isEqualTo(200);
    }

    @Test
    void gracefulShutdownRefusalGatesReadinessEvenWhenNatsConnected() {
        // Readiness must keep readinessState: REFUSING_TRAFFIC (shutdown drain) => 503
        // even with NATS CONNECTED; liveness stays 200; ACCEPTING_TRAFFIC recovers.
        ST.set(Connection.Status.CONNECTED);
        assertThat(rt.getForEntity(url("/actuator/health/readiness"), Map.class).getStatusCode().value()).isEqualTo(200);
        AvailabilityChangeEvent.publish(ctx, ReadinessState.REFUSING_TRAFFIC);
        assertThat(rt.getForEntity(url("/actuator/health/readiness"), Map.class).getStatusCode().value()).isEqualTo(503);
        assertThat(rt.getForEntity(url("/actuator/health/liveness"), Map.class).getStatusCode().value()).isEqualTo(200);
        AvailabilityChangeEvent.publish(ctx, ReadinessState.ACCEPTING_TRAFFIC);
        assertThat(rt.getForEntity(url("/actuator/health/readiness"), Map.class).getStatusCode().value()).isEqualTo(200);
    }

    private String url(String p) { return "http://localhost:" + port + p; }

    @org.springframework.boot.test.context.TestConfiguration
    static class FakeConfig {
        @org.springframework.context.annotation.Bean
        Connection natsConnection() {
            return TestSupport.fakeConnection(ST);
        }
        @org.springframework.context.annotation.Bean
        io.nats.client.JetStreamManagement jetStreamManagement() {
            return TestSupport.fakeMgmt();
        }
        @org.springframework.context.annotation.Bean
        io.nats.client.JetStream jetStream() {
            return TestSupport.fakeJs();
        }
    }
    static final class TestSupport {
        static io.nats.client.JetStreamManagement fakeMgmt() {
            return (io.nats.client.JetStreamManagement) anyProxy(io.nats.client.JetStreamManagement.class, (m, a) -> {
                if (m.getName().equals("jetStream")) return fakeJs();
                return def(m);
            });
        }
        static io.nats.client.JetStream fakeJs() {
            return (io.nats.client.JetStream) anyProxy(io.nats.client.JetStream.class, (m, a) -> def(m));
        }
        static Object def(java.lang.reflect.Method m) {
            Class<?> r = m.getReturnType();
            if (r == boolean.class) return false;
            if (r.isPrimitive()) return 0;
            return null;
        }
        static Object anyProxy(Class<?> iface, java.util.function.BiFunction<java.lang.reflect.Method, Object[], Object> fn) {
            java.lang.reflect.InvocationHandler h = (proxy, m, a) -> {
                if (m.getDeclaringClass() == Object.class) {
                    return switch (m.getName()) {
                        case "equals" -> proxy == a[0];
                        case "hashCode" -> System.identityHashCode(proxy);
                        default -> "fake";
                    };
                }
                return fn.apply(m, a);
            };
            return java.lang.reflect.Proxy.newProxyInstance(ActuatorProbeContractTest.class.getClassLoader(), new Class<?>[]{iface}, h);
        }
        static Connection fakeConnection(AtomicReference<Connection.Status> st) {
            java.lang.reflect.InvocationHandler h = (proxy, m, a) -> {
                if (m.getName().equals("getStatus")) return st.get();
                if (m.getName().equals("getConnectedUrl")) return "nats://fake:4222";
                if (m.getName().equals("getOptions")) return new Options.Builder().build();
                if (m.getName().equals("toString")) return "fake";
                Class<?> r = m.getReturnType();
                if (r == boolean.class) return false;
                if (r.isPrimitive()) return 0;
                return null;
            };
            return (Connection) java.lang.reflect.Proxy.newProxyInstance(
                ActuatorProbeContractTest.class.getClassLoader(), new Class<?>[]{Connection.class}, h);
        }
    }
}
