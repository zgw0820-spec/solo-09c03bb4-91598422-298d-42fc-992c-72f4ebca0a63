"""Archive service: placement, retry-safe landing and publication."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import tempfile
import threading
import uuid
from pathlib import Path
from typing import Any

from .config import Settings
from .store import CatalogError, Store, utcnow
from .tape import TapeCorrupt, TapeFull, TapeVolume

log = logging.getLogger("archive.service")

ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _fragment_count(total_size: int, fragment_size: int) -> int:
    return (total_size + fragment_size - 1) // fragment_size


def _fragment_length(idx: int, total_size: int, fragment_size: int) -> int:
    return min(fragment_size, total_size - idx * fragment_size)


def validate_id(value: str, kind: str) -> str:
    if not isinstance(value, str) or not ID_RE.match(value):
        raise BadRequest(
            f"invalid {kind} {value!r}: use 1-64 characters [A-Za-z0-9._-],"
            " starting with a letter or digit"
        )
    return value


# --------------------------------------------------------------------- errors


class ServiceError(Exception):
    status_code = 500
    code = "internal_error"

    def payload(self) -> dict[str, Any]:
        return {"error": self.code, "detail": str(self)}


class BadRequest(ServiceError):
    status_code = 400
    code = "bad_request"


class NotFound(ServiceError):
    status_code = 404
    code = "not_found"


class Conflict(ServiceError):
    status_code = 409
    code = "conflict"


class NotPublished(ServiceError):
    status_code = 409
    code = "not_published"


class IntegrityFailure(ServiceError):
    status_code = 500
    code = "integrity_failure"


class AwaitingTape(ServiceError):
    status_code = 409
    code = "awaiting_tape"

    def __init__(self, payload: dict[str, Any]) -> None:
        self._payload = payload
        super().__init__(payload.get("detail", "waiting for a tape"))

    def payload(self) -> dict[str, Any]:
        return self._payload


# -------------------------------------------------------------------- service


class ArchiveService:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.data_dir = settings.data_dir
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.tapes_dir = self.data_dir / "tapes"
        self.staging_dir = self.data_dir / "staging"
        self.archives_dir = self.data_dir / "archives"
        for directory in (self.tapes_dir, self.staging_dir, self.archives_dir):
            directory.mkdir(parents=True, exist_ok=True)
        self.store = Store(self.data_dir / "catalog.sqlite3")
        # Every catalog access happens while holding this lock; SQLite
        # connections are shared across FastAPI worker threads.
        self._lock = threading.RLock()
        self._drill_landed = 0
        self._drill_marker = self.data_dir / "drill" / ".interrupted"
        self._drill_disarmed = False

    # ----------------------------------------------------------- lifecycle

    def initialize(self) -> None:
        with self._lock:
            self.store.init_schema()
            interrupted = self._drill_marker.exists()
            self._reconcile_locked()
            for tape in self.store.list_tapes():
                self._ensure_tape_file(tape)
            # A published archive is fully on tape and read-back verified;
            # its staging copy is no longer needed.  Any other leftover
            # staging file (published archive, crashed upload, request that
            # never reached ingest) is cleaned too.
            self._clean_staging_locked()
            # The interruption drill fires once per container start.  The
            # marker records that it has fired, so a restart serves normally
            # even when the drill knob is still present in the environment.
            if interrupted:
                self._drill_disarmed = True
                self._drill_marker.unlink()
                log.warning("drill marker consumed; archive service resumed")

    def _discard_staging(self, archive_no: str) -> None:
        try:
            self.canonical_staging_path(archive_no).unlink()
        except FileNotFoundError:
            pass

    def _clean_staging_locked(self) -> None:
        """Remove startup garbage: half-received uploads and orphan copies."""
        for path in self.staging_dir.iterdir():
            if not path.is_file():
                continue
            if path.name.startswith(".in-"):
                # The HTTP request that streamed this file is long gone.
                path.unlink(missing_ok=True)
                continue
            if path.suffix != ".part":
                continue
            archive_no = path.stem
            archive = self.store.get_archive(archive_no)
            if archive is None or archive["status"] == "published":
                path.unlink(missing_ok=True)

    def close(self) -> None:
        with self._lock:
            self.store.close()

    def _ensure_tape_file(self, tape: Any) -> None:
        volume = self._volume(tape)
        volume.ensure_created()
        committed = int(tape["committed_bytes"])
        size = volume.size
        if size < committed:
            log.error(
                "tape %s is shorter (%d) than its committed position (%d)",
                tape["tape_id"],
                size,
                committed,
            )
        elif size > committed:
            # Unregistered bytes are a torn append.  They are not referenced
            # by the catalog and must never be preserved.
            with open(volume.path, "r+b") as fh:
                fh.truncate(committed)
            log.warning(
                "truncated %d uncommitted bytes from tape %s",
                size - committed,
                tape["tape_id"],
            )

    def _reconcile_locked(self) -> None:
        """Adopt fragments appended before a crash, discard torn appends."""
        for intent in self.store.list_intents():
            tape = self.store.get_tape(intent["tape_id"])
            archive = self.store.get_archive(intent["archive_no"])
            if tape is None or archive is None:
                self.store.delete_fragment(intent["archive_no"], intent["idx"])
                continue
            volume = self._volume(tape)
            adopted = False
            try:
                if (
                    archive["status"] == "receiving"
                    and int(intent["offset"]) == int(tape["committed_bytes"])
                    and volume.size >= int(intent["offset"]) + int(intent["length"])
                ):
                    data = volume.read(int(intent["offset"]), int(intent["length"]))
                    if _sha256(data) == intent["sha256"]:
                        self.store.land_fragment(
                            intent["archive_no"],
                            int(intent["idx"]),
                            int(intent["offset"]) + int(intent["length"]),
                        )
                        adopted = True
                        log.info(
                            "adopted landed fragment %s/%s on tape %s at %d",
                            intent["archive_no"],
                            intent["idx"],
                            intent["tape_id"],
                            intent["offset"],
                        )
            except (TapeCorrupt, CatalogError) as exc:
                log.warning(
                    "cannot adopt fragment %s/%s: %s",
                    intent["archive_no"],
                    intent["idx"],
                    exc,
                )
            if not adopted:
                self.store.delete_fragment(intent["archive_no"], intent["idx"])
                log.warning(
                    "discarded unlanded intent %s/%s",
                    intent["archive_no"],
                    intent["idx"],
                )
        for tape in self.store.list_tapes():
            self._ensure_tape_file(tape)

    # ---------------------------------------------------------------- tapes

    def add_tape(self, tape_id: str | None, capacity_bytes: int | None) -> dict[str, Any]:
        if tape_id is None or tape_id == "":
            tape_id = f"tape-{uuid.uuid4().hex[:8]}"
        validate_id(tape_id, "tape_id")
        capacity = self.settings.tape_capacity if capacity_bytes is None else capacity_bytes
        if capacity <= 0:
            raise BadRequest("capacity_bytes must be > 0")
        with self._lock:
            row = self.store.add_tape(tape_id, capacity)
            if row is None:
                raise Conflict(f"tape {tape_id} already exists")
            self._ensure_tape_file(row)
            return self._tape_view(row)

    def list_tapes(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self._tape_view(row) for row in self.store.list_tapes()]

    def _tape_view(self, row: Any) -> dict[str, Any]:
        committed = int(row["committed_bytes"])
        capacity = int(row["capacity_bytes"])
        return {
            "tape_id": row["tape_id"],
            "capacity_bytes": capacity,
            "committed_bytes": committed,
            "remaining_bytes": capacity - committed,
            "state": row["state"],
            "created_at": row["created_at"],
        }

    def _volume(self, tape: Any) -> TapeVolume:
        return TapeVolume(
            tape_id=tape["tape_id"],
            path=self.tapes_dir / f"{tape['tape_id']}.tape",
            capacity=int(tape["capacity_bytes"]),
        )

    # -------------------------------------------------------------- uploads

    def canonical_staging_path(self, archive_no: str) -> Path:
        return self.staging_dir / f"{archive_no}.part"

    def ingest(
        self,
        archive_no: str,
        staged_path: Path,
        filename: str,
        size: int,
        sha256: str,
        expected_sha256: str | None,
    ) -> tuple[int, dict[str, Any]]:
        """Land all missing fragments, verify, publish.

        Returns ``(http_status, body)`` where 201 means newly published and
        200 means the archive was already published.
        """
        validate_id(archive_no, "archive_no")
        if expected_sha256 and expected_sha256.lower() != sha256:
            raise BadRequest("expected_sha256 does not match the uploaded file")
        filename = Path(filename or "upload.bin").name or "upload.bin"

        with self._lock:
            self._reconcile_locked()
            existing = self.store.get_archive(archive_no)
            if existing is not None:
                if (
                    int(existing["total_size"]) != size
                    or existing["sha256"] != sha256
                ):
                    raise Conflict(
                        f"archive {archive_no} already holds a different file"
                    )
                if existing["status"] == "published":
                    if staged_path.exists():
                        staged_path.unlink()
                    return 200, self._body_for(existing, already_published=True)

            canonical = self.canonical_staging_path(archive_no)
            os.replace(staged_path, canonical)

            if existing is None:
                fragment_size = self.settings.fragment_size
                fragment_count = _fragment_count(size, fragment_size)
                archive = self.store.create_archive(
                    archive_no,
                    filename,
                    size,
                    sha256,
                    fragment_size,
                    fragment_count,
                )
            else:
                archive = existing
                fragment_size = int(archive["fragment_size"])
                fragment_count = int(archive["fragment_count"])
                expected_count = _fragment_count(size, fragment_size)
                if fragment_count != expected_count:
                    raise IntegrityFailure(
                        f"catalog fragment count {fragment_count} disagrees with"
                        f" file size ({expected_count})"
                    )

            # Any failure here (including awaiting_tape) retains the
            # canonical staging copy so a retry can resume from it.
            self._land_missing_locked(
                archive, canonical, size, fragment_size, fragment_count
            )

            manifest = self._verify_and_publish(archive, canonical)
            try:
                canonical.unlink()
            except FileNotFoundError:
                pass
            fresh = self.store.get_archive(archive_no)
            if fresh is None:  # pragma: no cover
                raise IntegrityFailure("archive disappeared during publication")
            body = self._body_for(fresh)
            body["manifest"] = manifest
            return 201, body

    def _land_missing_locked(
        self,
        archive: Any,
        staged_path: Path,
        size: int,
        fragment_size: int,
        fragment_count: int,
    ) -> None:
        archive_no = archive["archive_no"]
        with open(staged_path, "rb") as source:
            for idx in range(fragment_count):
                existing = self.store.get_fragment(archive_no, idx)
                length = _fragment_length(idx, size, fragment_size)
                if existing is not None and existing["state"] == "landed":
                    if int(existing["length"]) != length:
                        raise IntegrityFailure(
                            f"fragment {archive_no}/{idx} length mismatch"
                        )
                    continue

                source.seek(idx * fragment_size)
                data = source.read(length)
                if len(data) != length:
                    raise IntegrityFailure(
                        f"staging file for {archive_no} is shorter than expected"
                    )
                digest = _sha256(data)

                if existing is not None:
                    # An intent the append loop created for this fragment but
                    # did not land (e.g. the tape was full).  It must describe
                    # exactly the same bytes, and it currently reserves no
                    # tape position, so a corrected placement is recorded.
                    if (
                        existing["state"] != "intent"
                        or existing["sha256"] != digest
                        or int(existing["length"]) != length
                    ):
                        raise IntegrityFailure(
                            f"fragment {archive_no}/{idx} has an inconsistent"
                            " catalog entry"
                        )
                    self.store.delete_fragment(archive_no, idx)

                preferred = self._preferred_tape(archive_no)
                tape = self.store.choose_tape(preferred, length)
                if tape is None:
                    raise self._awaiting_tape(archive_no, length)
                committed = int(tape["committed_bytes"])
                self.store.create_intent(
                    archive_no, idx, length, digest, tape["tape_id"], committed
                )
                volume = self._volume(tape)
                try:
                    new_committed = volume.append(data, committed)
                except TapeFull as exc:
                    # The intent is left in place; it will be reconciled on
                    # the next ingest or restart and describes no tape bytes.
                    raise self._awaiting_tape(archive_no, length) from exc
                except TapeCorrupt as exc:
                    raise IntegrityFailure(str(exc)) from exc

                self._drill_landed += 1
                drill_limit = self.settings.drill_interrupt_after_fragment
                if (
                    drill_limit > 0
                    and not self._drill_disarmed
                    and self._drill_landed >= drill_limit
                ):
                    # Drill: bytes are on tape and fsynced, but the catalog
                    # still holds only the intent.  Drop a marker so the
                    # restarted process ignores the drill knob, then die
                    # before registration.
                    log.warning(
                        "drill interrupt after landing fragment %s/%s",
                        archive_no,
                        idx,
                    )
                    self._drill_marker.parent.mkdir(parents=True, exist_ok=True)
                    self._drill_marker.write_text(utcnow(), encoding="utf-8")
                    os._exit(75)

                try:
                    self.store.land_fragment(archive_no, idx, new_committed)
                except CatalogError as exc:
                    raise IntegrityFailure(str(exc)) from exc

    def _preferred_tape(self, archive_no: str) -> str | None:
        row = self.store.last_fragment(archive_no)
        if row is not None and row["state"] == "landed":
            return row["tape_id"]
        return None

    def _awaiting_tape(self, archive_no: str, needed: int) -> AwaitingTape:
        archive = self.store.get_archive(archive_no)
        landed = self.store.landed_count(archive_no)
        body = self._body_for(archive)
        body.update(
            {
                "status": "awaiting_tape",
                "awaiting_tape": True,
                "required_bytes": needed,
                "detail": (
                    f"no open tape has {needed} free bytes; add a tape and resubmit"
                    f" the same file under archive number {archive_no}"
                ),
            }
        )
        body["landed_fragments"] = landed
        return AwaitingTape(body)

    # ---------------------------------------------------------- publication

    def _verify_and_publish(self, archive: Any, staged_path: Path) -> dict[str, Any]:
        archive_no = archive["archive_no"]
        fragments = self.store.list_fragments(archive_no)
        expected = int(archive["fragment_count"])
        if len(fragments) != expected:
            raise IntegrityFailure(
                f"archive {archive_no} has {len(fragments)} fragment rows,"
                f" expected {expected}"
            )
        if any(fragment["state"] != "landed" for fragment in fragments):
            raise IntegrityFailure(
                f"archive {archive_no} still has unlanded fragments"
            )

        self._validate_placements(fragments)

        whole = hashlib.sha256()
        total = 0
        for fragment in fragments:
            tape = self.store.get_tape(fragment["tape_id"])
            if tape is None:
                raise IntegrityFailure(
                    f"tape {fragment['tape_id']} referenced by {archive_no} is gone"
                )
            try:
                data = self._volume(tape).read(
                    int(fragment["offset"]), int(fragment["length"])
                )
            except TapeCorrupt as exc:
                raise IntegrityFailure(
                    f"read-back failed for {archive_no}/"
                    f"{fragment['idx']}: {exc}"
                ) from exc
            if _sha256(data) != fragment["sha256"]:
                raise IntegrityFailure(
                    f"read-back hash mismatch for {archive_no}/{fragment['idx']}"
                    " on tape"
                    f" {fragment['tape_id']} at {fragment['offset']}"
                )
            whole.update(data)
            total += len(data)

        if total != int(archive["total_size"]):
            raise IntegrityFailure(
                f"read-back produced {total} bytes, expected {archive['total_size']}"
            )
        actual = whole.hexdigest()
        if actual != archive["sha256"]:
            raise IntegrityFailure(
                f"read-back digest {actual} does not match"
                f" {archive['sha256']}"
            )

        # The staging copy is still on disk at this point: only a complete,
        # verified tape copy may trigger its cleanup.
        manifest = {
            "manifest_version": 1,
            "archive_no": archive_no,
            "filename": archive["filename"],
            "size_bytes": int(archive["total_size"]),
            "sha256": archive["sha256"],
            "fragment_size_bytes": int(archive["fragment_size"]),
            "fragment_count": expected,
            "fragments": [
                {
                    "index": int(fragment["idx"]),
                    "tape_id": fragment["tape_id"],
                    "offset": int(fragment["offset"]),
                    "length": int(fragment["length"]),
                    "sha256": fragment["sha256"],
                }
                for fragment in fragments
            ],
            "read_back_verified": True,
            "published_at": utcnow(),
        }
        self._write_manifest(archive_no, manifest)
        self.store.mark_published(archive_no)
        return manifest

    def _validate_placements(self, fragments: list[Any]) -> None:
        by_tape: dict[str, list[Any]] = {}
        for fragment in fragments:
            by_tape.setdefault(fragment["tape_id"], []).append(fragment)
        for tape_id, placed in by_tape.items():
            tape = self.store.get_tape(tape_id)
            if tape is None:
                raise IntegrityFailure(f"tape {tape_id} is missing from catalog")
            placed.sort(key=lambda row: int(row["offset"]))
            cursor = 0
            for fragment in placed:
                offset = int(fragment["offset"])
                length = int(fragment["length"])
                if offset < cursor:
                    raise IntegrityFailure(
                        f"fragments overlap on tape {tape_id} at {offset}"
                    )
                cursor = offset + length
                if cursor > int(tape["capacity_bytes"]):
                    raise IntegrityFailure(
                        f"fragment on tape {tape_id} exceeds capacity"
                    )

    def _manifest_path(self, archive_no: str) -> Path:
        return self.archives_dir / archive_no / "manifest.json"

    def _write_manifest(self, archive_no: str, manifest: dict[str, Any]) -> None:
        target = self._manifest_path(archive_no)
        target.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(
            manifest, ensure_ascii=False, indent=2, sort_keys=False
        ).encode("utf-8") + b"\n"
        fd, tmp_name = tempfile.mkstemp(
            dir=str(target.parent), prefix=".manifest-", suffix=".tmp"
        )
        tmp = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, target)
            dir_fd = os.open(target.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            if tmp.exists():
                tmp.unlink()

    def read_manifest(self, archive_no: str) -> dict[str, Any]:
        validate_id(archive_no, "archive_no")
        with self._lock:
            archive = self.store.get_archive(archive_no)
            if archive is None:
                raise NotFound(f"archive {archive_no} not found")
            if archive["status"] != "published":
                raise NotPublished(f"archive {archive_no} is not published yet")
            path = self._manifest_path(archive_no)
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    return json.load(fh)
            except FileNotFoundError as exc:
                raise IntegrityFailure(
                    f"archive {archive_no} is published but its manifest is missing"
                ) from exc

    # --------------------------------------------------------------- status

    def archive_status(self, archive_no: str) -> dict[str, Any]:
        validate_id(archive_no, "archive_no")
        with self._lock:
            archive = self.store.get_archive(archive_no)
            if archive is None:
                raise NotFound(f"archive {archive_no} not found")
            body = self._body_for(archive)
            if archive["status"] == "published":
                try:
                    body["manifest"] = self.read_manifest(archive_no)
                except ServiceError:
                    body["manifest"] = None
            return body

    def _body_for(
        self, archive: Any, already_published: bool = False
    ) -> dict[str, Any]:
        archive_no = archive["archive_no"]
        fragments = self.store.list_fragments(archive_no)
        landed = [f for f in fragments if f["state"] == "landed"]
        landed.sort(key=lambda row: int(row["idx"]))
        count = int(archive["fragment_count"])
        fragment_size = int(archive["fragment_size"])
        total_size = int(archive["total_size"])
        landed_count = len(landed)

        if archive["status"] == "published":
            status = "published"
            awaiting = False
            needed = None
        elif landed_count >= count:
            status = "ready_to_publish"
            awaiting = False
            needed = None
        else:
            needed = _fragment_length(landed_count, total_size, fragment_size)
            preferred = landed[-1]["tape_id"] if landed else None
            awaiting = self.store.choose_tape(preferred, needed) is None
            status = "awaiting_tape" if awaiting else "receiving"

        body: dict[str, Any] = {
            "archive_no": archive_no,
            "filename": archive["filename"],
            "size_bytes": total_size,
            "sha256": archive["sha256"],
            "fragment_size_bytes": fragment_size,
            "fragment_count": count,
            "status": status,
            "awaiting_tape": awaiting,
            "landed_fragments": landed_count,
            "fragments": [
                {
                    "index": int(fragment["idx"]),
                    "tape_id": fragment["tape_id"],
                    "offset": int(fragment["offset"]),
                    "length": int(fragment["length"]),
                    "sha256": fragment["sha256"],
                    "landed_at": fragment["landed_at"],
                }
                for fragment in landed
            ],
            "created_at": archive["created_at"],
            "updated_at": archive["updated_at"],
        }
        if needed is not None:
            body["next_fragment_bytes"] = needed
        if already_published:
            body["already_published"] = True
        return body
