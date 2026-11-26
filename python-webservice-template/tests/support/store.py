"""A layered LSM store for tests: the production defaults unless overridden."""

from typing import Any

from persistence.stream_store.lsm import LsmConfig, LSMStore


def lsm_store(**config: Any) -> LSMStore:
    return LSMStore(LsmConfig(**config))
