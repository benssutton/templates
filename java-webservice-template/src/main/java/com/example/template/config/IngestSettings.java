package com.example.template.config;

import io.micronaut.context.annotation.ConfigurationProperties;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import java.time.Duration;
import java.util.List;

/**
 * Immutable ingest/transport configuration ({@code template.ingest.*}); defaults in
 * application.yml.
 *
 * @param transport {@code noop} (default: HTTP ingest only) or {@code solace}
 * @param maxBatchBytes largest accepted batch: the encoded payload of a Solace message, the decoded
 *     Arrow buffers of each HTTP batch
 * @param maxDisconnectSeconds the watchdog exits the process when the transport has been
 *     disconnected this long; 0 disables the watchdog
 * @param maxConsecutiveFailures the ingest loop exits the process after this many transport
 *     failures in a row without a successful bind; 0 disables it
 * @param staleFailsReadiness when true, a stale ingest (see {@code stalenessThresholdSeconds})
 *     makes {@code /health/ready} report not ready
 * @param lsmMaxRows cap on rows held (dead rows included); a message over it is refused whole and
 *     the store freezes until it is rebuilt
 * @param lsmLayers L, the number of layers; the top layer never merges
 * @param lsmPartsPerLayer P: a layer below the top merges once it holds this many parts
 * @param lsmKeyColumns merge key; only {@code id} is supported
 * @param decoderMemoryBytes bound on direct memory held by all concurrent Arrow decodes
 * @param retryBaseDelaySeconds first transport/settlement backoff, doubled per failure
 * @param retryMaxDelaySeconds backoff ceiling
 */
@ConfigurationProperties("template.ingest")
public record IngestSettings(
        @NotNull @Pattern(regexp = "noop|solace") String transport,
        @Positive long maxBatchBytes,
        @PositiveOrZero long maxDisconnectSeconds,
        @PositiveOrZero int maxConsecutiveFailures,
        @PositiveOrZero double stalenessThresholdSeconds,
        boolean staleFailsReadiness,
        @Min(1) int lsmMaxRows,
        @Min(2) int lsmLayers,
        @Min(2) int lsmPartsPerLayer,
        @NotEmpty
                List<@Pattern(regexp = "id", message = "the Java store is keyed by id only") String>
                        lsmKeyColumns,
        @Positive long decoderMemoryBytes,
        @Positive double retryBaseDelaySeconds,
        @Positive double retryMaxDelaySeconds,
        @NotNull @Valid Solace solace) {

    // Float-seconds env vars as Durations (see AppSettings); code uses these accessors only.

    public Duration maxDisconnect() {
        return Duration.ofSeconds(maxDisconnectSeconds);
    }

    public Duration stalenessThreshold() {
        return Seconds.of(stalenessThresholdSeconds);
    }

    public Duration retryBaseDelay() {
        return Seconds.of(retryBaseDelaySeconds);
    }

    public Duration retryMaxDelay() {
        return Seconds.of(retryMaxDelaySeconds);
    }

    /**
     * @param queue durable exclusive queue the consumer binds, created on start with the topic
     *     subscription added. One queue per replica: the LSM store is a per-instance cache.
     */
    @ConfigurationProperties("solace")
    public record Solace(
            @NotBlank String host,
            @Min(1) @Max(65535) int port,
            @NotBlank String vpn,
            @NotBlank String username,
            @NotNull String password,
            @NotBlank String topic,
            @NotBlank String queue) {}
}
