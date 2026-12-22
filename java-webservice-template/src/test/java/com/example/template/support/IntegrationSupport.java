package com.example.template.support;

import io.micronaut.test.support.TestPropertyProvider;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.testcontainers.clickhouse.ClickHouseContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Shared singleton containers (Postgres + ClickHouse + Redis-Stack) for integration tests. Started
 * once per JVM and reused across test classes (Testcontainers' Ryuk stops them at JVM exit), so the
 * whole suite pays one startup per dependency. Every test runs against real dependencies.
 *
 * <p>Subclasses are {@code @MicronautTest} classes. Override {@link #getProperties()} and merge
 * with {@code super.getProperties()} to add test-specific properties.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@ResourceLock(value = LogCapture.LOGBACK, mode = ResourceAccessMode.READ)
public abstract class IntegrationSupport implements TestPropertyProvider {

    protected static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(
                    DockerImageName.parse("pgvector/pgvector:1.0.0-pg18")
                            .asCompatibleSubstituteFor("postgres"));
    protected static final ClickHouseContainer CLICKHOUSE =
            new ClickHouseContainer(
                    DockerImageName.parse("clickhouse/clickhouse-server:26.11.20.21"));
    protected static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis/redis-stack-server:7.4.0-v8"))
                    .withExposedPorts(6379);

    static {
        POSTGRES.start();
        CLICKHOUSE.start();
        REDIS.start();
    }

    /** A per-call unique key so tests never collide on the shared stores, even when concurrent. */
    protected static String unique(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 12);
    }

    @Override
    public Map<String, String> getProperties() {
        Map<String, String> props = new HashMap<>();
        props.put("datasources.default.url", POSTGRES.getJdbcUrl());
        props.put("datasources.default.username", POSTGRES.getUsername());
        props.put("datasources.default.password", POSTGRES.getPassword());
        props.put(
                "datasources.clickhouse.url",
                "jdbc:ch://"
                        + CLICKHOUSE.getHost()
                        + ":"
                        + CLICKHOUSE.getMappedPort(8123)
                        + "/default");
        props.put("datasources.clickhouse.username", CLICKHOUSE.getUsername());
        props.put("datasources.clickhouse.password", CLICKHOUSE.getPassword());
        props.put(
                "redis.uri", "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379) + "/0");
        // No real stream transport in integration tests: the ingest service runs with
        // an idle no-op consumer, and the disconnect/failure shutdown triggers are off.
        props.put("template.ingest.transport", "noop");
        props.put("template.ingest.max-disconnect-seconds", "0");
        props.put("template.ingest.max-consecutive-failures", "0");
        return props;
    }
}
