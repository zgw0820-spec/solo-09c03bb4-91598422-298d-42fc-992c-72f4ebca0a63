"""Tape volume model: fixed-capacity, append-only local files.

A tape is a file that may only grow by appending.  Its logical position is
tracked separately from the physical file size so that a crash in the middle
of a write (a torn append) can be detected and truncated away on recovery:
bytes beyond the last committed position are never part of any archived
fragment.
"""

from __future__ import annotations

import os
from pathlib import Path


class TapeFull(Exception):
    """Raised when an append does not fit in the remaining capacity."""


class TapeCorrupt(Exception):
    """Raised when on-disk tape content disagrees with the registry."""


class TapeVolume:
    """One append-only tape file with a fixed capacity."""

    def __init__(self, tape_id: str, path: Path, capacity: int) -> None:
        self.tape_id = tape_id
        self.path = path
        self.capacity = capacity

    @property
    def size(self) -> int:
        """Physical size of the backing file."""
        try:
            return self.path.stat().st_size
        except FileNotFoundError:
            return 0

    def remaining(self, committed: int) -> int:
        return self.capacity - committed

    def ensure_created(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            # Create empty (do not truncate if it somehow exists).
            with open(self.path, "ab"):
                pass

    def append(self, data: bytes, committed: int) -> int:
        """Append ``data`` after ``committed`` bytes and return the new size.

        Bytes past ``committed`` (a torn write from a crashed request) are
        discarded first so that retries reuse the committed prefix rather
        than leaving a gap.
        """
        if committed + len(data) > self.capacity:
            raise TapeFull(
                f"tape {self.tape_id} needs {len(data)} bytes but has "
                f"{max(self.capacity - committed, 0)} free"
            )
        self.ensure_created()
        size = self.size
        if size < committed:
            raise TapeCorrupt(
                f"tape {self.tape_id} is shorter ({size}) than its committed"
                f" position ({committed})"
            )
        if size > committed:
            with open(self.path, "r+b") as fh:
                fh.truncate(committed)
        with open(self.path, "ab") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        return committed + len(data)

    def read(self, offset: int, length: int) -> bytes:
        """Read ``length`` bytes at ``offset``, verifying the tape file."""
        try:
            with open(self.path, "rb") as fh:
                fh.seek(offset)
                data = fh.read(length)
        except FileNotFoundError as exc:
            raise TapeCorrupt(f"tape {self.tape_id} is missing") from exc
        if len(data) != length:
            raise TapeCorrupt(
                f"tape {self.tape_id} shorter than expected at offset {offset}"
            )
        return data
