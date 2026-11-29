"""Runtime configuration read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _positive_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be > 0, got {value}")
    return value


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    tape_capacity: int = 1_048_576
    fragment_size: int = 65_536
    max_file_bytes: int = 67_108_864
    # Drill-only: interrupt the process after this many fragments have been
    # landed by the current upload, but before they are registered.  Use 0
    # or a negative value to disable.
    drill_interrupt_after_fragment: int = 0

    @classmethod
    def from_env(cls) -> Settings:
        data_dir = Path(os.environ.get("ARCHIVE_DATA_DIR", "/data"))
        max_file = _positive_int("MAX_FILE_BYTES", 67_108_864)
        fragment = _positive_int("FRAGMENT_SIZE_BYTES", 65_536)
        if fragment > max_file:
            raise ValueError("FRAGMENT_SIZE_BYTES must not exceed MAX_FILE_BYTES")
        return cls(
            data_dir=data_dir,
            tape_capacity=_positive_int("TAPE_CAPACITY_BYTES", 1_048_576),
            fragment_size=fragment,
            max_file_bytes=max_file,
            drill_interrupt_after_fragment=int(
                os.environ.get("DRILL_INTERRUPT_AFTER_FRAGMENT", "0") or 0
            ),
        )
