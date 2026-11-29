"""FastAPI application exposing the single-drive archive API."""

from __future__ import annotations

import hashlib
import logging
import os
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Form, Request, UploadFile
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from .config import Settings
from .service import (
    ArchiveService,
    BadRequest,
    ServiceError,
    validate_id,
)
from .store import CatalogError
from .tape import TapeCorrupt, TapeFull

log = logging.getLogger("archive.api")


def create_app(settings: Settings | None = None) -> FastAPI:
    resolved = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        service = ArchiveService(resolved)
        service.initialize()
        app.state.service = service
        try:
            yield
        finally:
            service.close()

    app = FastAPI(
        title="Single-Drive Tape Archive",
        version="1.0.0",
        description=(
            "Archive files onto append-only tape volumes under a caller-chosen"
            " archive number. Re-submitting the same file under the same number"
            " after an outage resumes from the last landed fragment."
        ),
        lifespan=lifespan,
    )

    def svc(request: Request) -> ArchiveService:
        return request.app.state.service

    @app.exception_handler(ServiceError)
    async def handle_service_error(request: Request, exc: ServiceError):
        return JSONResponse(status_code=exc.status_code, content=exc.payload())

    @app.exception_handler(CatalogError)
    async def handle_catalog_error(request: Request, exc: CatalogError):
        return JSONResponse(
            status_code=500,
            content={"error": "integrity_failure", "detail": str(exc)},
        )

    @app.exception_handler(TapeCorrupt)
    async def handle_tape_corrupt(request: Request, exc: TapeCorrupt):
        return JSONResponse(
            status_code=500,
            content={"error": "integrity_failure", "detail": str(exc)},
        )

    @app.exception_handler(TapeFull)
    async def handle_tape_full(request: Request, exc: TapeFull):
        return JSONResponse(
            status_code=409,
            content={"error": "awaiting_tape", "detail": str(exc)},
        )

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    # ------------------------------------------------------------------ tapes

    @app.post("/tapes", status_code=201)
    def create_tape(request: Request, payload: dict[str, Any] | None = None):
        body = payload or {}
        tape_id = body.get("tape_id")
        capacity = body.get("capacity_bytes")
        if tape_id is not None and not isinstance(tape_id, str):
            raise BadRequest("tape_id must be a string")
        if capacity is not None and (
            not isinstance(capacity, int) or isinstance(capacity, bool)
        ):
            raise BadRequest("capacity_bytes must be an integer")
        return svc(request).add_tape(tape_id, capacity)

    @app.get("/tapes")
    def list_tapes(request: Request):
        return {"tapes": svc(request).list_tapes()}

    # --------------------------------------------------------------- archives

    @app.post("/archives/{archive_no}")
    async def submit_archive(
        archive_no: str,
        request: Request,
        file: UploadFile,
        sha256: str | None = Form(default=None),
    ):
        validate_id(archive_no, "archive_no")
        service = svc(request)
        staged, size, digest = await _receive_upload(file, service)
        try:
            status, body = await run_in_threadpool(
                service.ingest,
                archive_no,
                staged,
                file.filename or "upload.bin",
                size,
                digest,
                sha256,
            )
        except BaseException:
            # If ingest moved the temp file into canonical staging it no
            # longer exists here; the canonical copy is kept so a retry can
            # resume.  Otherwise the request failed before ingestion and the
            # temporary copy is discarded.
            _discard(staged)
            raise
        return JSONResponse(status_code=status, content=body)

    @app.get("/archives/{archive_no}")
    def archive_status(archive_no: str, request: Request):
        return svc(request).archive_status(archive_no)

    @app.get("/archives/{archive_no}/manifest")
    def archive_manifest(archive_no: str, request: Request):
        return svc(request).read_manifest(archive_no)

    return app


def _discard(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        pass


async def _receive_upload(
    upload: UploadFile, service: ArchiveService
) -> tuple[Path, int, str]:
    """Stream the upload to a temporary staging file and hash it.

    The temporary file is moved into canonical staging by the service once
    the archive number is known to be valid and not conflicting.
    """
    size = 0
    digest = hashlib.sha256()
    fd, tmp_name = tempfile.mkstemp(dir=str(service.staging_dir), prefix=".in-")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as out:
            while True:
                chunk = await upload.read(1 << 20)
                if not chunk:
                    break
                size += len(chunk)
                if size > service.settings.max_file_bytes:
                    raise BadRequest(
                        f"upload exceeds MAX_FILE_BYTES="
                        f"{service.settings.max_file_bytes}"
                    )
                digest.update(chunk)
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())
    except BaseException:
        _discard(tmp)
        raise
    finally:
        await upload.close()
    return tmp, size, digest.hexdigest()


app = create_app()
