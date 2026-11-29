# Single-Drive Tape Archive

FastAPI service that archives files onto simulated single-drive tape volumes.
A tape is an append-only local file with a fixed capacity. When the mounted
tape is full the service asks for the next one; if no open tape has room the
request returns `awaiting_tape` and the caller re-submits the **same original
file under the same archive number** after mounting a replacement tape.

The catalog (SQLite) is the authority for tape/offset/length. A staging copy
of the upload is kept until the tape copy has been read back and verified
fragment by fragment; only then is the manifest published and the staging
copy removed.

## Run with Docker Compose

```bash
docker compose up --build
# API:        http://localhost:8000
# OpenAPI UI: http://localhost:8000/docs
```

Environment (see `docker-compose.yml`):

| Variable | Default | Meaning |
| --- | --- | --- |
| `TAPE_CAPACITY_BYTES` | `1048576` | Capacity of a tape added without an explicit size |
| `FRAGMENT_SIZE_BYTES` | `65536` | Fragment size; a file is cut into fragments of this length |
| `MAX_FILE_BYTES` | `67108864` | Upload size limit |
| `DRILL_INTERRUPT_AFTER_FRAGMENT` | `0` | Drill only: exit after N landed fragments (0 = off) |
| `ARCHIVE_DATA_DIR` | `/data` | Volume for tapes, staging, catalog, manifests |

State lives in the `archive-data` named volume, so a container restart resumes
from the catalog.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Liveness |
| `POST` | `/tapes` | Add a tape: `{"tape_id": "...", "capacity_bytes": N}` (both optional) |
| `GET` | `/tapes` | Tape occupancy (`committed_bytes`, `remaining_bytes`, `state`) |
| `POST` | `/archives/{archive_no}` | Multipart submit: `file`, optional `sha256` form field |
| `GET` | `/archives/{archive_no}` | Progress: status, landed fragments, next fragment size |
| `GET` | `/archives/{archive_no}/manifest` | Published layout (409 until published) |

`POST /archives/{archive_no}` returns:

* `201` – newly published; body includes the manifest.
* `200` – the same file was already published (idempotent retry).
* `409` with `"error": "awaiting_tape"` – fragments landed so far were kept;
  add a tape and re-submit the same file.
* `409` – the archive number already holds a *different* file.
* `400` / `404` – invalid identifiers, oversized upload, unknown archive.

Status values on `GET /archives/{archive_no}`: `receiving`, `awaiting_tape`,
`ready_to_publish`, `published`.

### Archive a file

```bash
curl -s -X POST localhost:8000/tapes \
  -H 'content-type: application/json' \
  -d '{"tape_id": "T1", "capacity_bytes": 100}'

curl -s -X POST localhost:8000/archives/ARC-001 \
  -F file=@/path/to/object.bin \
  -F sha256=$(sha256sum /path/to/object.bin | cut -d' ' -f1)
```

### Example: tape full, mount another, resume

```bash
# 250-byte file, 30-byte fragments, 100-byte tapes.
curl -s -X POST localhost:8000/tapes -H 'content-type: application/json' \
  -d '{"tape_id":"T1","capacity_bytes":100}'

curl -s -o resp.json -w '%{http_code}\n' -X POST localhost:8000/archives/ARC-LIVE \
  -F file=@object.bin
# 409
# resp.json: status=awaiting_tape, landed_fragments=3,
#            next_fragment_bytes=30, fragments=[T1@0,T1@30,T1@60]

curl -s -X POST localhost:8000/tapes -H 'content-type: application/json' \
  -d '{"tape_id":"T2","capacity_bytes":100}'

# Same number, same original file.  Already-landed fragments are reused as-is.
curl -s -o resp2.json -w '%{http_code}\n' -X POST localhost:8000/archives/ARC-LIVE \
  -F file=@object.bin
# 409 awaiting_tape again: T2 now holds fragments 3..5 (landed_fragments=6)

curl -s -X POST localhost:8000/tapes -H 'content-type: application/json' \
  -d '{"tape_id":"T3","capacity_bytes":100}'

curl -s -o resp3.json -w '%{http_code}\n' -X POST localhost:8000/archives/ARC-LIVE \
  -F file=@object.bin
# 201: status=published, read_back_verified=true,
#      fragments 6..8 on T3 (last one 10 bytes)

curl -s localhost:8000/archives/ARC-LIVE/manifest
```

### Example: interruption drill (crash between landing and registration)

```bash
DRILL_INTERRUPT_AFTER_FRAGMENT=2 docker compose up --build -d
curl -s -X POST localhost:8000/tapes -H 'content-type: application/json' \
  -d '{"tape_id":"D1","capacity_bytes":200}'
curl -s -X POST localhost:8000/archives/ARC-DRILL -F file=@object.bin
# connection drops; the process exited after fsyncing fragment 1 to D1.
# Catalog has fragment 0 landed and fragment 1 as an "intent".

docker compose restart archive
# On startup the intent is reconciled: bytes at D1 offset 30 hash to the
# recorded digest, so the fragment is adopted (tape committed 60, no bytes
# appended a second time) and the drill marker disarms the drill.

curl -s -X POST localhost:8000/archives/ARC-DRILL -F file=@object.bin
# continues from fragment 2 using the same archive number and file
```

## Design notes

* **Append-only tapes.** `app/tape.py` writes with `O_APPEND` + `fsync` and
  refuses appends past `capacity_bytes`.
* **Intent before append.** The catalog records `(tape, offset, length,
  sha256)` as `intent` and commits it *before* bytes are appended, then flips
  it to `landed` in the same transaction that advances the tape's committed
  length. A crash in between leaves an intent whose bytes can be verified and
  adopted instead of being appended again.
* **Torn appends.** Any tape bytes beyond `committed_bytes` are unregistered;
  startup truncates them.
* **Read-back before publication.** Every fragment is re-read from its tape
  position, hashed, re-assembled and compared with the whole-file digest. The
  manifest is written atomically under `archives/<archive_no>/manifest.json`
  and only then is the staging copy deleted. If verification fails, the
  staging copy stays and the archive is not published.
* **Staging.** Uploads stream to a temp file, are hashed while streaming,
  moved to `staging/<archive_no>.part`, and removed only after publication.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```
