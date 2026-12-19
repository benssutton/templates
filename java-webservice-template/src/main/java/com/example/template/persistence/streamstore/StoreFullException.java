package com.example.template.persistence.streamstore;

/**
 * The store holds max-rows rows, or this message would take it over, and it refuses every new
 * message until it is rebuilt. Redelivery cannot succeed, so transports reject the message; HTTP
 * answers 507. The message holds only counts, so it is safe to return to a client.
 */
public final class StoreFullException extends RuntimeException {

    private final long held;
    private final long maxRows;

    public StoreFullException(long held, long maxRows) {
        super(
                "stream store full: %d rows held, max_rows %d; message discarded"
                        .formatted(held, maxRows));
        this.held = held;
        this.maxRows = maxRows;
    }

    public long held() {
        return held;
    }

    public long maxRows() {
        return maxRows;
    }
}
