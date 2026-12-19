package com.example.template.controller;

import static com.example.template.support.ArrowBatches.row;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.template.support.ArrowBatches;
import com.example.template.support.IntegrationSupport;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A store capped at two rows: the first message fills it, and from then on it is frozen. This class
 * has its own Micronaut context, so its store starts empty.
 */
@MicronautTest
class FullStoreHttpTest extends IntegrationSupport {

    @Inject
    @Client("/")
    HttpClient client;

    @Override
    public Map<String, String> getProperties() {
        Map<String, String> props = super.getProperties();
        props.put("template.ingest.lsm-max-rows", "2");
        return props;
    }

    private Object[] postIngest(byte[] body) {
        try {
            var res =
                    client.toBlocking()
                            .exchange(
                                    HttpRequest.POST("/data/ingest", body)
                                            .contentType(MediaType.APPLICATION_OCTET_STREAM),
                                    String.class);
            return new Object[] {res.getStatus(), res.getBody().orElse("")};
        } catch (HttpClientResponseException e) {
            return new Object[] {e.getStatus(), e.getResponse().getBody(String.class).orElse("")};
        }
    }

    /** Every refused message is 507 with the usual body; reads, readiness and metrics carry on. */
    @Test
    void aFullStoreAnswers507AndKeepsServing() {
        assertThat(postIngest(ArrowBatches.encode(List.of(row(1, "upsert"), row(2, "upsert"))))[0])
                .isEqualTo((Object) HttpStatus.ACCEPTED);
        for (int i = 0; i < 2; i++) {
            Object[] res = postIngest(ArrowBatches.encode(List.of(row(3, "upsert"))));
            assertThat(res[0]).isEqualTo((Object) HttpStatus.INSUFFICIENT_STORAGE);
            assertThat((String) res[1]).contains("\"detail\":\"stream store full: 2 rows held");
        }
        String cache = client.toBlocking().retrieve(HttpRequest.GET("/data/cache?limit=100"));
        assertThat(cache).contains("\"total\":2");
        Object ready = client.toBlocking().exchange(HttpRequest.GET("/health/ready")).getStatus();
        assertThat(ready).isEqualTo(HttpStatus.OK);
        String status = client.toBlocking().retrieve(HttpRequest.GET("/health/status"));
        assertThat(status).contains("\"full\":true").contains("\"refused_batches_total\":2");
        String metrics = client.toBlocking().retrieve(HttpRequest.GET("/metrics"));
        assertThat(metrics)
                .contains("lsm_full 1.0")
                .contains("lsm_refused_batches_total 2.0")
                .contains("ingest_outcomes_total{outcome=\"rejected\"} 2.0");
    }
}
