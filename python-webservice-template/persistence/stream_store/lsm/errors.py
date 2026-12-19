"""Why the stream store refused a write; each maps to one ingest outcome."""


class InvalidBatchError(ValueError):
    """The batch can never be merged (missing key or op column, a schema that
    conflicts with the store's, a key the kernels cannot order). Retrying cannot
    succeed, so transports reject it; HTTP answers 422."""


class StoreFullError(RuntimeError):
    """The store holds max_rows rows, or this message would take it over, and it
    refuses every new message until it is rebuilt. Redelivery cannot succeed,
    so transports reject it; HTTP answers 507."""

    def __init__(self, held: int, max_rows: int) -> None:
        super().__init__(
            f"stream store full: {held} rows held, max_rows {max_rows}; message discarded"
        )
        self.held = held
        self.max_rows = max_rows


class StorePoisonedError(RuntimeError):
    """A write failed after it began changing the store, so every later write is
    refused. Not the message's fault: transports fail it for redelivery (and the
    readiness check goes down); HTTP answers 500."""
