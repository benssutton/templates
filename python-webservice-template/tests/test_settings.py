import pytest
from pydantic import ValidationError

from persistence.stream_store.lsm.kernels import RESERVED_KEY_COLUMNS
from settings import RESERVED_LSM_KEY_COLUMNS, Settings


@pytest.mark.parametrize(
    "overrides",
    [
        {"lsm_layers": 1},
        {"lsm_parts_per_layer": 1},
        {"lsm_max_rows": 0},
        {"lsm_key_columns": []},
        {"lsm_key_columns": ["id", "op"]},
        {"lsm_key_columns": ["seqno"]},
        {"lsm_key_columns": ["_live"]},
        {"health_check_timeout_seconds": 0},
        {"ingest_retry_base_delay": 10, "ingest_retry_max_delay": 5},
    ],
)
def test_settings_reject_unworkable_values(overrides):
    with pytest.raises(ValidationError):
        Settings(**overrides)


def test_compression_defaults() -> None:
    s = Settings()
    assert s.compression_enabled is True
    assert s.compression_min_bytes == 1024
    assert s.compression_zstd_level == 3
    assert s.compression_require_zstd is False


@pytest.mark.parametrize("level", [0, 20])
def test_zstd_level_outside_1_to_19_fails(level: int) -> None:
    with pytest.raises(ValidationError, match="compression_zstd_level"):
        Settings(compression_zstd_level=level)


def test_negative_min_bytes_fails() -> None:
    with pytest.raises(ValidationError, match="compression_min_bytes"):
        Settings(compression_min_bytes=-1)


def test_strict_mode_needs_compression_enabled() -> None:
    with pytest.raises(ValidationError, match="compression_require_zstd"):
        Settings(compression_require_zstd=True, compression_enabled=False)


def test_lsm_defaults() -> None:
    s = Settings()
    assert (s.lsm_layers, s.lsm_parts_per_layer, s.lsm_max_rows) == (4, 8, 1_000_000)
    assert s.lsm_key_columns == ["id"]


def test_settings_reserve_the_same_key_columns_as_the_store() -> None:
    # Settings keep their own copy so they import nothing from the store.
    assert RESERVED_LSM_KEY_COLUMNS == RESERVED_KEY_COLUMNS
