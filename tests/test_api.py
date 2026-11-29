import hashlib
import os

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.service import ArchiveService


def make_settings(tmp_path, **overrides):
    return Settings(
        data_dir=tmp_path / "data",
        tape_capacity=overrides.pop("tape_capacity", 100),
        fragment_size=overrides.pop("fragment_size", 40),
        max_file_bytes=overrides.pop("max_file_bytes", 10_000),
        drill_interrupt_after_fragment=overrides.pop("drill", 0),
    )


def make_client(tmp_path, **overrides):
    return TestClient(create_app(make_settings(tmp_path, **overrides)))


def upload(client, archive_no, data, filename="payload.bin", **form):
    return client.post(
        f"/archives/{archive_no}",
        files={"file": (filename, data)},
        data=form or None,
    )


def read_back(tmp_path, manifest):
    pieces = b""
    for frag in manifest["fragments"]:
        tape = (tmp_path / "data" / "tapes" / f"{frag['tape_id']}.tape").read_bytes()
        pieces += tape[frag["offset"]: frag["offset"] + frag["length"]]
    return pieces


def test_publish_manifest_layout_and_readback(tmp_path):
    payload = bytes(range(200)) * 2  # 400 bytes, ten 40-byte fragments
    with make_client(tmp_path, tape_capacity=1000) as client:
        r = client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 1000})
        assert r.status_code == 201, r.text
        r = upload(client, "ARC-1", payload, sha256=hashlib.sha256(payload).hexdigest())
        assert r.status_code == 201, r.text
        body = r.json()
        assert body["status"] == "published"
        assert body["fragment_count"] == 10
        assert body["landed_fragments"] == 10

        manifest = client.get("/archives/ARC-1/manifest").json()
        assert manifest["read_back_verified"] is True
        assert len(manifest["fragments"]) == 10
        assert all(f["tape_id"] == "T1" for f in manifest["fragments"])
        assert [f["offset"] for f in manifest["fragments"]] == [
            i * 40 for i in range(10)
        ]
        assert read_back(tmp_path, manifest) == payload
        # Staging is only cleaned once the tape copy verified.
        assert not (tmp_path / "data" / "staging" / "ARC-1.part").exists()
        assert client.get("/tapes").json()["tapes"][0]["committed_bytes"] == 400


def test_resubmission_is_idempotent_and_conflicts_are_rejected(tmp_path):
    with make_client(tmp_path, tape_capacity=1000) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 1000})
        payload = b"a" * 80
        assert upload(client, "ARC-1", payload).status_code == 201
        again = upload(client, "ARC-1", payload)
        assert again.status_code == 200
        assert again.json()["already_published"] is True
        assert client.get("/tapes").json()["tapes"][0]["committed_bytes"] == 80

        conflict = upload(client, "ARC-1", b"b" * 80)
        assert conflict.status_code == 409
        assert conflict.json()["error"] == "conflict"


def test_tape_full_reports_awaiting_tape_then_resumes_on_new_tape(tmp_path):
    payload = bytes(range(120))
    with make_client(tmp_path, tape_capacity=100, fragment_size=30) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 100})
        first = upload(client, "ARC-1", payload)
        assert first.status_code == 409, first.text
        body = first.json()
        assert body["status"] == "awaiting_tape"
        assert body["awaiting_tape"] is True
        assert body["landed_fragments"] == 3  # 3 x 30 = 90 <= 100
        assert body["next_fragment_bytes"] == 30
        tapes = client.get("/tapes").json()["tapes"]
        assert tapes[0]["committed_bytes"] == 90
        assert tapes[0]["state"] == "open"

        status = client.get("/archives/ARC-1").json()
        assert status["status"] == "awaiting_tape"
        assert status["landed_fragments"] == 3
        # Not published: manifest must not be visible yet.
        assert client.get("/archives/ARC-1/manifest").status_code == 409

        # "Mount" a fresh tape, then resubmit the original file.
        client.post("/tapes", json={"tape_id": "T2", "capacity_bytes": 100})
        second = upload(client, "ARC-1", payload)
        assert second.status_code == 201, second.text
        manifest = client.get("/archives/ARC-1/manifest").json()
        assert [f["tape_id"] for f in manifest["fragments"]] == [
            "T1",
            "T1",
            "T1",
            "T2",
        ]
        assert manifest["fragments"][3]["offset"] == 0
        assert read_back(tmp_path, manifest) == payload
        assert (
            client.get("/tapes").json()["tapes"][0]["committed_bytes"] == 90
        ), "resubmission must not consume T1 again"


def test_interrupted_landing_is_adopted_without_reusing_capacity(tmp_path, monkeypatch):
    settings = make_settings(
        tmp_path, tape_capacity=1000, fragment_size=30, drill=2
    )
    payload = bytes(range(150))  # 5 fragments of 30
    digest = hashlib.sha256(payload).hexdigest()

    service = ArchiveService(settings)
    service.initialize()
    service.add_tape("T1", 1000)

    staged = tmp_path / "incoming.bin"
    staged.write_bytes(payload)

    calls = {"n": 0}
    real_exit = os._exit

    def fake_exit(code):
        calls["n"] += 1
        raise SystemExit(code)

    monkeypatch.setattr(os, "_exit", fake_exit)
    with pytest.raises(SystemExit):
        service.ingest("ARC-1", staged, "payload.bin", len(payload), digest, None)
    monkeypatch.setattr(os, "_exit", real_exit)
    assert calls["n"] == 1
    assert (tmp_path / "data" / "drill" / ".interrupted").exists()
    service.close()

    # Simulate a restart with the drill knob still in the environment; the
    # marker left by the interruption must disarm it for this process.
    # Initialisation must adopt the appended fragment.
    service2 = ArchiveService(settings)
    service2.initialize()
    tape = service2.store.get_tape("T1")
    assert tape["committed_bytes"] == 60
    frag1 = service2.store.get_fragment("ARC-1", 1)
    assert frag1 is not None and frag1["state"] == "landed"
    assert service2.store.get_archive("ARC-1")["status"] == "receiving"
    assert service2.store.last_fragment("ARC-1")["tape_id"] == "T1"

    # Retry with the same original file.
    staged2 = tmp_path / "incoming2.bin"
    staged2.write_bytes(payload)
    status, body = service2.ingest(
        "ARC-1", staged2, "payload.bin", len(payload), digest, None
    )
    assert status == 201
    assert body["status"] == "published"
    assert service2.store.get_tape("T1")["committed_bytes"] == 150
    assert read_back(tmp_path, body["manifest"]) == payload

    offsets = [(f["index"], f["offset"]) for f in body["manifest"]["fragments"]]
    assert offsets == [(i, i * 30) for i in range(5)]
    service2.close()


def test_torn_append_beyond_committed_is_discarded_on_restart(tmp_path):
    payload = b"q" * 90
    digest = hashlib.sha256(payload).hexdigest()

    service = ArchiveService(
        make_settings(tmp_path, tape_capacity=1000, fragment_size=30)
    )
    service.initialize()
    service.add_tape("T1", 1000)
    staged = tmp_path / "incoming.bin"
    staged.write_bytes(payload)
    status, _ = service.ingest("ARC-1", staged, "payload.bin", len(payload), digest, None)
    assert status == 201
    service.close()

    # Simulate a torn append after a crash: garbage past the committed end.
    tape_path = tmp_path / "data" / "tapes" / "T1.tape"
    with open(tape_path, "ab") as fh:
        fh.write(b"PARTIAL")

    service2 = ArchiveService(
        make_settings(tmp_path, tape_capacity=1000, fragment_size=30)
    )
    service2.initialize()
    assert tape_path.stat().st_size == 90
    manifest = service2.read_manifest("ARC-1")
    assert read_back(tmp_path, manifest) == payload
    service2.close()


def test_reader_holds_until_all_fragments_landed(tmp_path):
    payload = b"w" * 75
    with make_client(tmp_path, tape_capacity=60, fragment_size=30) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 60})
        r = upload(client, "ARC-1", payload)
        assert r.status_code == 409
        assert r.json()["landed_fragments"] == 2
        assert client.get("/archives/ARC-1/manifest").status_code == 409
        assert client.get("/archives/ARC-1").json()["status"] == "awaiting_tape"
        # No tape yet: status must still report the archive, not 404.
        assert client.get("/archives/unknown").status_code == 404


def test_corrupted_tape_blocks_publication_and_keeps_staging(tmp_path):
    # A fresh archive whose first fragment lands on a region of the tape that
    # is damaged after landing must fail read-back verification, keep its
    # staging copy and stay unpublished.
    with make_client(tmp_path, tape_capacity=1000, fragment_size=30) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 1000})
        tape_path = tmp_path / "data" / "tapes" / "T1.tape"

        service = client.app.state.service
        original = service._verify_and_publish

        def corrupt_then_verify(archive, staged):
            if archive["archive_no"] == "ARC-9":
                raw = bytearray(tape_path.read_bytes())
                raw[5] ^= 0xFF
                tape_path.write_bytes(bytes(raw))
            return original(archive, staged)

        service._verify_and_publish = corrupt_then_verify
        r = upload(client, "ARC-9", bytes(range(60)))
        assert r.status_code == 500, r.text
        assert r.json()["error"] == "integrity_failure"
        assert (tmp_path / "data" / "staging" / "ARC-9.part").exists()
        assert client.get("/archives/ARC-9/manifest").status_code == 409
        status = client.get("/archives/ARC-9").json()
        assert status["status"] == "ready_to_publish"
        assert status["landed_fragments"] == 2
        assert status["fragments"][0]["tape_id"] == "T1"


def test_catalog_and_tape_stay_consistent_for_damaged_intent(tmp_path):
    payload = bytes(range(90))
    with make_client(tmp_path, tape_capacity=1000, fragment_size=30) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 1000})
        assert upload(client, "ARC-1", payload).status_code == 201
        # Resubmission after publication is idempotent even if tape bytes
        # changed: it does not re-land or re-consume capacity.
        tape_path = tmp_path / "data" / "tapes" / "T1.tape"
        tape_path.write_bytes(b"\x00" * 90)
        r = upload(client, "ARC-1", payload)
        assert r.status_code == 200
        assert client.get("/tapes").json()["tapes"][0]["committed_bytes"] == 90


def test_small_tail_reuses_remainder_of_nearly_full_tape(tmp_path):
    # Fragments are packed greedily across open tapes; a small final fragment
    # may use the leftover space of a tape that could not take a full one.
    with make_client(tmp_path, tape_capacity=50, fragment_size=20) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 50})
        client.post("/tapes", json={"tape_id": "T2", "capacity_bytes": 50})
        r1 = upload(client, "ARC-SMALL-1", b"a" * 30)
        assert r1.status_code == 201
        r2 = upload(client, "ARC-SMALL-2", b"b" * 30)
        assert r2.status_code == 201

        tapes = {t["tape_id"]: t for t in client.get("/tapes").json()["tapes"]}
        assert tapes["T1"]["committed_bytes"] == 50
        assert tapes["T1"]["state"] == "full"
        assert tapes["T2"]["committed_bytes"] == 10

        assert read_back(tmp_path, r1.json()["manifest"]) == b"a" * 30
        assert read_back(tmp_path, r2.json()["manifest"]) == b"b" * 30
        second = r2.json()["manifest"]["fragments"]
        assert [(f["tape_id"], f["offset"], f["length"]) for f in second] == [
            ("T1", 30, 20),
            ("T2", 0, 10),
        ]


def test_no_tape_at_all_then_add_tape(tmp_path):
    with make_client(tmp_path, tape_capacity=100, fragment_size=40) as client:
        r = upload(client, "ARC-1", b"hello")
        assert r.status_code == 409
        body = r.json()
        assert body["status"] == "awaiting_tape"
        assert body["landed_fragments"] == 0
        assert body["next_fragment_bytes"] == 5
        assert client.get("/archives/ARC-1").json()["fragments"] == []

        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 100})
        r2 = upload(client, "ARC-1", b"hello")
        assert r2.status_code == 201
        assert r2.json()["fragments"][0]["length"] == 5


def test_fragment_larger_than_tape_never_fits(tmp_path):
    with make_client(tmp_path, tape_capacity=10, fragment_size=20) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 10})
        r = upload(client, "ARC-1", b"x" * 50)
        assert r.status_code == 409
        assert r.json()["status"] == "awaiting_tape"
        # A tape that can hold the fragment allows the archive to complete.
        client.post("/tapes", json={"tape_id": "T2", "capacity_bytes": 100})
        r2 = upload(client, "ARC-1", b"x" * 50)
        assert r2.status_code == 201, r2.text
        manifest = r2.json()["manifest"]
        assert [f["length"] for f in manifest["fragments"]] == [20, 20, 10]
        assert all(f["tape_id"] == "T2" for f in manifest["fragments"])
        assert read_back(tmp_path, manifest) == b"x" * 50


def test_expected_sha_mismatch_rejected_before_archive_created(tmp_path):
    with make_client(tmp_path, tape_capacity=100, fragment_size=40) as client:
        client.post("/tapes", json={"tape_id": "T1", "capacity_bytes": 100})
        r = upload(client, "ARC-1", b"data", sha256="0" * 64)
        assert r.status_code == 400
        assert client.get("/archives/ARC-1").status_code == 404
        assert client.get("/tapes").json()["tapes"][0]["committed_bytes"] == 0


def test_validation_and_limits(tmp_path):
    with make_client(tmp_path, tape_capacity=1000, max_file_bytes=50) as client:
        assert client.post("/tapes", json={"tape_id": "bad id"}).status_code == 400
        assert client.post(
            "/tapes", json={"tape_id": "T1", "capacity_bytes": 0}
        ).status_code == 400
        assert upload(client, "../escape", b"x").status_code in (400, 404)
        assert upload(client, "ARC-1", b"x" * 51).status_code == 400
        assert client.get("/archives/ARC-1").status_code == 404
