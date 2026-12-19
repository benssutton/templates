package com.example.template.dto;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.template.support.LogCapture;
import io.micronaut.context.annotation.Property;
import io.micronaut.json.JsonMapper;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

// This context-only test needs no database; disable both datasources so neither
// Hikari pool nor its startup schema-init runs (DB-backed tests provide real
// datasources via Testcontainers instead).
@Property(name = "datasources.default.enabled", value = "false")
@Property(name = "datasources.clickhouse.enabled", value = "false")
@Property(name = "template.ingest.transport", value = "noop")
@MicronautTest(startApplication = false)
@ResourceLock(value = LogCapture.LOGBACK, mode = ResourceAccessMode.READ)
class ConfigDtoSerdeTest {

    @Inject JsonMapper json;

    @Test
    void configEntryRoundTrips() throws Exception {
        ConfigEntry entry = new ConfigEntry("featureX", "on");
        String encoded = new String(json.writeValueAsBytes(entry));
        assertThat(encoded).contains("\"key\":\"featureX\"").contains("\"value\":\"on\"");
        ConfigEntry decoded = json.readValue(encoded, ConfigEntry.class);
        assertThat(decoded).isEqualTo(entry);
    }

    @Test
    void configSetRequestDecodes() throws Exception {
        ConfigSetRequest req =
                json.readValue("{\"key\":\"k\",\"value\":\"v\"}", ConfigSetRequest.class);
        assertThat(req.key()).isEqualTo("k");
        assertThat(req.value()).isEqualTo("v");
    }
}
