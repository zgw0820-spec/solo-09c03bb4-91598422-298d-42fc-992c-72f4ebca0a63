"""SQLite-backed catalog for tapes, archives and fragment placements.

The catalog is the authority for *where* each fragment lives.  A fragment is
registered in two steps:

1. ``intent``  - written and committed *before* bytes are appended to the
   tape.  This records the exact tape id, offset and length the bytes will
   occupy, so a crash between the append and the registration can be
   recovered without appending the fragment a second time.
2. ``landed``  - written in the same transaction that advances the tape's
   committed length, after the append has been fsynced.

Bytes beyond ``committed_bytes`` on a tape are never referenced by the
catalog and are treated as a torn append.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path


def utcnow() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


SCHEMA = """
CREATE TABLE IF NOT EXISTS tapes (
    tape_id         TEXT PRIMARY KEY,
    capacity_bytes  INTEGER NOT NULL CHECK (capacity_bytes > 0),
    committed_bytes INTEGER NOT NULL DEFAULT 0 CHECK (committed_bytes >= 0),
    state           TEXT NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'full')),
    created_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS archives (
    archive_no      TEXT PRIMARY KEY,
    filename        TEXT NOT NULL,
    total_size      INTEGER NOT NULL CHECK (total_size >= 0),
    sha256          TEXT NOT NULL,
    fragment_size   INTEGER NOT NULL CHECK (fragment_size > 0),
    fragment_count  INTEGER NOT NULL CHECK (fragment_count >= 0),
    status          TEXT NOT NULL CHECK (status IN ('receiving', 'published')),
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fragments (
    archive_no  TEXT NOT NULL REFERENCES archives(archive_no),
    idx         INTEGER NOT NULL,
    length      INTEGER NOT NULL CHECK (length > 0),
    sha256      TEXT NOT NULL,
    tape_id     TEXT NOT NULL REFERENCES tapes(tape_id),
    offset      INTEGER NOT NULL CHECK (offset >= 0),
    state       TEXT NOT NULL CHECK (state IN ('intent', 'landed')),
    landed_at   TEXT,
    PRIMARY KEY (archive_no, idx)
);
"""


class CatalogError(Exception):
    """Catalog invariants were violated."""


class Store:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(
            str(db_path), check_same_thread=False, isolation_level=None
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=5000")

    def init_schema(self) -> None:
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    @contextmanager
    def txn(self) -> Iterator[sqlite3.Connection]:
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")

    # ------------------------------------------------------------------ tapes

    def add_tape(self, tape_id: str, capacity_bytes: int) -> sqlite3.Row | None:
        """Insert an empty tape.  Returns None if it already exists."""
        with self.txn() as conn:
            try:
                conn.execute(
                    "INSERT INTO tapes (tape_id, capacity_bytes, committed_bytes,"
                    " state, created_at) VALUES (?, ?, 0, 'open', ?)",
                    (tape_id, capacity_bytes, utcnow()),
                )
            except sqlite3.IntegrityError:
                return None
            return conn.execute(
                "SELECT * FROM tapes WHERE tape_id = ?", (tape_id,)
            ).fetchone()

    def get_tape(self, tape_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM tapes WHERE tape_id = ?", (tape_id,)
        ).fetchone()

    def list_tapes(self) -> list[sqlite3.Row]:
        return list(
            self.conn.execute(
                "SELECT * FROM tapes ORDER BY created_at, tape_id"
            ).fetchall()
        )

    def choose_tape(self, preferred_tape_id: str | None, length: int) -> sqlite3.Row | None:
        """Pick an open tape with room for ``length`` bytes.

        The tape used by the archive's previous fragment is preferred so that
        consecutive fragments stay together when possible.
        """
        return self.conn.execute(
            "SELECT * FROM tapes"
            " WHERE state = 'open' AND capacity_bytes - committed_bytes >= ?"
            " ORDER BY CASE WHEN tape_id = ? THEN 0 ELSE 1 END, created_at, tape_id"
            " LIMIT 1",
            (length, preferred_tape_id),
        ).fetchone()

    def land_fragment(self, archive_no: str, idx: int, new_committed: int) -> None:
        """Atomically mark a fragment landed and advance its tape."""
        with self.txn() as conn:
            frag = conn.execute(
                "SELECT tape_id, offset, length, state FROM fragments"
                " WHERE archive_no = ? AND idx = ?",
                (archive_no, idx),
            ).fetchone()
            if frag is None:
                raise CatalogError(f"fragment {archive_no}/{idx} has no intent")
            tape = conn.execute(
                "SELECT capacity_bytes, committed_bytes FROM tapes WHERE tape_id = ?",
                (frag["tape_id"],),
            ).fetchone()
            if tape is None:
                raise CatalogError(f"tape {frag['tape_id']} disappeared")
            expected = frag["offset"] + frag["length"]
            if new_committed != expected:
                raise CatalogError(
                    f"fragment {archive_no}/{idx}: tape position {new_committed}"
                    f" != offset+length {expected}"
                )
            if new_committed > tape["capacity_bytes"]:
                raise CatalogError(
                    f"fragment {archive_no}/{idx} overflows tape {frag['tape_id']}"
                )
            if tape["committed_bytes"] == frag["offset"]:
                # Normal path: advance the tape.
                state = "full" if new_committed == tape["capacity_bytes"] else "open"
                conn.execute(
                    "UPDATE tapes SET committed_bytes = ?, state = ? WHERE tape_id = ?",
                    (new_committed, state, frag["tape_id"]),
                )
            elif tape["committed_bytes"] != new_committed:
                raise CatalogError(
                    f"tape {frag['tape_id']} committed {tape['committed_bytes']}"
                    f" cannot register fragment at offset {frag['offset']}"
                )
            # else: recovery adoption, bytes were already counted by a prior
            # landing that committed the tape position; just flip the state.
            conn.execute(
                "UPDATE fragments SET state = 'landed', landed_at = ?"
                " WHERE archive_no = ? AND idx = ?",
                (utcnow(), archive_no, idx),
            )

    # --------------------------------------------------------------- archives

    def get_archive(self, archive_no: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM archives WHERE archive_no = ?", (archive_no,)
        ).fetchone()

    def create_archive(
        self,
        archive_no: str,
        filename: str,
        total_size: int,
        sha256: str,
        fragment_size: int,
        fragment_count: int,
    ) -> sqlite3.Row:
        now = utcnow()
        with self.txn() as conn:
            conn.execute(
                "INSERT INTO archives (archive_no, filename, total_size, sha256,"
                " fragment_size, fragment_count, status, created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, 'receiving', ?, ?)",
                (
                    archive_no,
                    filename,
                    total_size,
                    sha256,
                    fragment_size,
                    fragment_count,
                    now,
                    now,
                ),
            )
        row = self.get_archive(archive_no)
        if row is None:  # pragma: no cover - defensive
            raise CatalogError(f"archive {archive_no} vanished after insert")
        return row

    def mark_published(self, archive_no: str) -> None:
        with self.txn() as conn:
            conn.execute(
                "UPDATE archives SET status = 'published', updated_at = ?"
                " WHERE archive_no = ?",
                (utcnow(), archive_no),
            )

    def list_published(self) -> list[sqlite3.Row]:
        return list(
            self.conn.execute(
                "SELECT * FROM archives WHERE status = 'published'"
            ).fetchall()
        )

    # -------------------------------------------------------------- fragments

    def get_fragment(self, archive_no: str, idx: int) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM fragments WHERE archive_no = ? AND idx = ?",
            (archive_no, idx),
        ).fetchone()

    def list_fragments(self, archive_no: str) -> list[sqlite3.Row]:
        return list(
            self.conn.execute(
                "SELECT * FROM fragments WHERE archive_no = ? ORDER BY idx",
                (archive_no,),
            ).fetchall()
        )

    def last_fragment(self, archive_no: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM fragments WHERE archive_no = ? ORDER BY idx DESC LIMIT 1",
            (archive_no,),
        ).fetchone()

    def list_intents(self) -> list[sqlite3.Row]:
        return list(
            self.conn.execute(
                "SELECT * FROM fragments WHERE state = 'intent'"
                " ORDER BY archive_no, idx"
            ).fetchall()
        )

    def delete_fragment(self, archive_no: str, idx: int) -> None:
        with self.txn() as conn:
            conn.execute(
                "DELETE FROM fragments WHERE archive_no = ? AND idx = ?",
                (archive_no, idx),
            )

    def landed_count(self, archive_no: str) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS n FROM fragments"
            " WHERE archive_no = ? AND state = 'landed'",
            (archive_no,),
        ).fetchone()
        return int(row["n"])

    def create_intent(
        self,
        archive_no: str,
        idx: int,
        length: int,
        sha256: str,
        tape_id: str,
        offset: int,
    ) -> None:
        """Durably record the placement before any bytes are appended."""
        with self.txn() as conn:
            conn.execute(
                "INSERT INTO fragments (archive_no, idx, length, sha256, tape_id,"
                " offset, state, landed_at) VALUES (?, ?, ?, ?, ?, ?, 'intent', NULL)",
                (archive_no, idx, length, sha256, tape_id, offset),
            )
