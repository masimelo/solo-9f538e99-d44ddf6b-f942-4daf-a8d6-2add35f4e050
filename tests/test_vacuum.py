"""End-to-end tests for the VACUUM / repeatable-read snapshot diagnostic.

Same setup as ``test_drill.py``: requires ``TEST_DATABASE_URL`` and provisions a
dedicated role and database.
"""

from __future__ import annotations

import importlib
import os
import re
import sys
import time
from urllib.parse import parse_qs, urlparse

import psycopg
import pytest
from fastapi.testclient import TestClient

ADMIN_URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(
    not ADMIN_URL, reason="TEST_DATABASE_URL not set; real-database tests skipped"
)

ROLE = "vacuum_diag_test"
PASSWORD = "vacuum_diag_test"
DB = "vacuum_diag_test"


def _provision() -> str:
    assert ADMIN_URL
    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        try:
            conn.execute(f"CREATE ROLE {ROLE} LOGIN PASSWORD '{PASSWORD}' SUPERUSER")
        except psycopg.errors.DuplicateObject:
            pass
        conn.execute(f"CREATE DATABASE {DB} OWNER {ROLE}")
    return ADMIN_URL.replace("/postgres", f"/{DB}", 1)


@pytest.fixture(scope="session")
def database_url() -> str:
    return _provision()


@pytest.fixture()
def web(database_url, monkeypatch):
    """Fresh app + stores, mimicking an application restart per test."""
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("DIAG_HEARTBEAT_TIMEOUT_SECONDS", "30")
    monkeypatch.setenv("DIAG_HEARTBEAT_INTERVAL_SECONDS", "5")
    monkeypatch.setenv("DIAG_WATCHDOG_INTERVAL_SECONDS", "0.5")
    for name in list(sys.modules):
        if name.startswith("app."):
            del sys.modules[name]
    import app.config
    import app.db
    import app.drill
    import app.main
    import app.vacuum

    importlib.reload(app.config)
    importlib.reload(app.db)
    app.drill = importlib.reload(app.drill)
    app.vacuum = importlib.reload(app.vacuum)
    app.main = importlib.reload(app.main)
    client = TestClient(app.main.app)
    with client:
        yield client, app.vacuum.store
    app.vacuum.store.shutdown()
    app.drill.store.shutdown()


def _start(client) -> tuple[str, str]:
    res = client.post("/vacuum/start", follow_redirects=False)
    assert res.status_code == 303, res.text
    location = urlparse(res.headers["location"])
    round_id = location.path.rsplit("/", 1)[-1]
    return round_id, parse_qs(location.query)["key"][0]


def _state(client, round_id: str, key: str | None = None) -> dict:
    url = f"/api/vacuum/state?vacuum_id={round_id}"
    if key is not None:
        url += f"&key={key}"
    return client.get(url).json()


def _session_rows(admin_url: str, round_id: str) -> list[tuple]:
    with psycopg.connect(admin_url, autocommit=True) as conn:
        return conn.execute(
            "SELECT application_name, state FROM pg_stat_activity "
            "WHERE pid <> pg_backend_pid() AND application_name LIKE %s",
            (f"%vacuum:%{round_id}",),
        ).fetchall()


def _dead_tuples(admin_url: str) -> int:
    with psycopg.connect(admin_url, autocommit=True) as conn:
        return conn.execute(
            "SELECT pg_stat_get_dead_tuples('vacuum_drill_counter'::regclass)"
        ).fetchone()[0]


def test_first_measurement_retains_version_and_second_recovers_it(web, database_url):
    client, store = web
    round_id, key = _start(client)

    snap = _state(client, round_id, key)
    vacuum = snap["vacuum"]
    assert vacuum["phase"] == "first_measured"
    assert vacuum["isolation"] == "repeatable read"
    assert vacuum["snapshot"]["reading"] == 0
    assert vacuum["current_reading"] == 1
    assert vacuum["snapshot"]["alive"] is True
    first = vacuum["first"]
    # The snapshot pins the version that the committed UPDATE replaced.
    assert first["retained"] == 1
    assert first["removed"] == 0
    assert first["snapshot_reread"] == 0
    assert first["snapshot_pid"] == vacuum["snapshot"]["pid"]
    # The sample table has one old version left in it, as observed directly.
    assert _dead_tuples(database_url) == 1

    res = client.post(
        f"/api/vacuum/{round_id}/end-snapshot", data={"key": key}
    )
    assert res.status_code == 200
    vacuum = res.json()["vacuum"]
    assert vacuum["phase"] == "done"
    assert vacuum["snapshot"]["released"] is True
    assert vacuum["snapshot"]["alive"] is False
    second = vacuum["second"]
    assert second["retained"] == 0
    assert second["removed"] == 1
    assert _dead_tuples(database_url) == 0
    assert vacuum["verdict"]["status"] == "snapshot_retained"
    # Every session this round created is gone from PostgreSQL.
    assert _session_rows(database_url, round_id) == []
    store.shutdown()


def test_sample_table_is_not_updated_between_measurements(web, database_url):
    client, store = web
    round_id, key = _start(client)
    before = _state(client, round_id, key)["vacuum"]
    client.post(f"/api/vacuum/{round_id}/heartbeat", data={"key": key})
    res = client.post(f"/api/vacuum/{round_id}/end-snapshot", data={"key": key})
    after = res.json()["vacuum"]

    # The row version is identical in both measurements: the only change is the
    # one committed UPDATE that happened before the first VACUUM.
    assert before["baseline"]["reading"] == after["baseline"]["reading"] == 1
    assert before["baseline"]["xmin"] == after["baseline"]["xmin"]
    assert before["first"]["row"]["xmin"] == after["second"]["row"]["xmin"]
    assert before["first"]["current_reading"] == after["second"]["current_reading"]
    store.shutdown()


def test_only_initiating_page_can_hold_or_end_snapshot(web):
    client, store = web
    round_id, key = _start(client)

    # A page without the key may look, but is not the initiator and gets no
    # control fields.
    page = client.get(f"/vacuum/{round_id}").text
    assert 'data-is-initiator="0"' in page
    assert 'name="key"' not in page
    initiator_page = client.get(f"/vacuum/{round_id}?key={key}").text
    assert 'data-is-initiator="1"' in initiator_page
    assert f'name="key" value="{key}"' in initiator_page

    # A page stopped at the first result keeps the snapshot: heartbeats keep it
    # in "first_measured" well past the nominal timeout check cadence.
    for _ in range(3):
        hb = client.post(f"/api/vacuum/{round_id}/heartbeat", data={"key": key})
        assert hb.status_code == 200
        assert hb.json()["vacuum"]["phase"] == "first_measured"
        time.sleep(0.1)

    # Without the key, nothing about the snapshot can be driven.
    for path in ("heartbeat", "end-snapshot", "end"):
        res = client.post(f"/api/vacuum/{round_id}/{path}", data={"key": "wrong"})
        assert res.status_code == 403
        assert res.json()["kind"] == "VacuumDrillTokenMismatch"
    assert _state(client, round_id)["vacuum"]["snapshot"]["alive"] is True

    # The initiator ends it, and the snapshot is released.
    res = client.post(f"/api/vacuum/{round_id}/end-snapshot", data={"key": key})
    assert res.json()["vacuum"]["snapshot"]["released"] is True
    assert _state(client, round_id)["vacuum"]["snapshot"]["alive"] is False
    store.shutdown()


def test_closing_page_releases_snapshot_within_heartbeat_timeout(web, database_url, monkeypatch):
    """No heartbeat for the timeout period => the database snapshot is gone."""
    client, store = web
    round_id, key = _start(client)
    vacuum = _state(client, round_id, key)["vacuum"]
    pid = vacuum["snapshot"]["pid"]
    assert vacuum["snapshot"]["alive"] is True

    # The page goes away: no more heartbeats.  Rather than waiting the default
    # 30 s, move the round's heartbeat into the past and let the watchdog act.
    store.require(round_id).last_heartbeat -= 100.0
    deadline = time.time() + 5
    while time.time() < deadline:
        phase = _state(client, round_id)["vacuum"]["phase"]
        if phase != "first_measured":
            break
        time.sleep(0.1)
    snap = _state(client, round_id)["vacuum"]
    assert snap["phase"] == "interrupted"
    assert snap["is_running"] is False
    assert snap["snapshot"]["alive"] is False
    assert snap["snapshot"]["released"] is True
    assert "心跳" in snap["phase_note"]
    # The phase is recorded and shown after reconnecting.
    assert snap["phase_history"][-1]["phase"] == "interrupted"
    with psycopg.connect(database_url, autocommit=True) as conn:
        alive = conn.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE pid = %s", (pid,)
        ).fetchone()[0]
    assert alive == 0
    assert _session_rows(database_url, round_id) == []
    store.shutdown()


def test_default_heartbeat_timeout_releases_within_thirty_seconds():
    """A page that goes away must have its snapshot released within 30 s."""
    from app.config import Settings

    settings = Settings.from_env()
    assert settings.diag_heartbeat_timeout_seconds <= 30.0
    # Worst case: the watchdog checks one interval after the deadline.
    assert (
        settings.diag_heartbeat_timeout_seconds
        + settings.diag_watchdog_interval_seconds
        <= 30.0
    )


def test_restart_after_interruption_releases_and_can_start_again(web, database_url):
    client, store = web
    round_id, key = _start(client)
    # The page disconnects for good: the watchdog interrupts and releases.
    store.require(round_id).last_heartbeat -= 100.0
    deadline = time.time() + 5
    while time.time() < deadline:
        if _state(client, round_id)["vacuum"]["phase"] == "interrupted":
            break
        time.sleep(0.1)
    assert _state(client, round_id)["vacuum"]["phase"] == "interrupted"
    assert _session_rows(database_url, round_id) == []

    # After reconnecting, the page states the interrupted phase and offers a
    # fresh start; the interrupted round's key drives nothing further.
    page = client.get(f"/vacuum/{round_id}?key={key}").text
    assert "重新开始" in page
    assert "interrupted" in page
    old = client.post(f"/api/vacuum/{round_id}/end-snapshot", data={"key": key})
    assert old.status_code == 409

    new_id, new_key = _start(client)
    assert new_id != round_id
    snap = _state(client, new_id, new_key)["vacuum"]
    assert snap["phase"] == "first_measured"
    assert snap["snapshot"]["alive"] is True
    res = client.post(f"/api/vacuum/{new_id}/end", data={"key": new_key})
    assert res.status_code == 200
    assert res.json()["vacuum"]["phase"] == "ended"
    assert _session_rows(database_url, new_id) == []


def test_snapshot_lost_is_reported_with_phase_and_sessions_cleaned(web, database_url):
    client, store = web
    round_id, key = _start(client)
    vacuum = _state(client, round_id, key)["vacuum"]
    pid = vacuum["snapshot"]["pid"]

    # The snapshot session dies behind the application's back.
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("SELECT pg_terminate_backend(%s)", (pid,))

    deadline = time.time() + 5
    while time.time() < deadline:
        snap = _state(client, round_id)["vacuum"]
        if snap["phase"] != "first_measured":
            break
        time.sleep(0.1)
    snap = _state(client, round_id)["vacuum"]
    assert snap["phase"] == "snapshot_lost"
    assert "快照会话" in snap["phase_note"]
    assert snap["snapshot"]["alive"] is False
    assert snap["is_running"] is False
    assert _session_rows(database_url, round_id) == []

    # A heartbeat from the old page reports the failure instead of resurrecting.
    res = client.post(f"/api/vacuum/{round_id}/heartbeat", data={"key": key})
    assert res.status_code == 409
    store.shutdown()


def test_measurement_failure_marks_phase_and_cleans_sessions(web, database_url):
    client, store = web
    round_id, key = _start(client)

    # Someone else updates the sample table between the two measurements: the
    # round must refuse to measure and mark the phase.
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "UPDATE vacuum_drill_counter SET reading = reading + 1, updated_at = now()"
        )

    res = client.post(f"/api/vacuum/{round_id}/end-snapshot", data={"key": key})
    assert res.status_code == 200
    vacuum = res.json()["vacuum"]
    assert vacuum["phase"] == "measure_failed"
    assert "样例表已被更新" in vacuum["phase_note"]
    assert vacuum["second"] is None
    assert snap_ok(vacuum["phase_history"], "measure_failed")
    assert _session_rows(database_url, round_id) == []
    store.shutdown()


def snap_ok(history: list[dict], phase: str) -> bool:
    return any(item["phase"] == phase for item in history)


def test_heartbeat_extends_snapshot_lifetime(web):
    client, store = web
    round_id, key = _start(client)

    # The default timeout is 30 s; with heartbeats the snapshot must outlive
    # several nominal timeout windows.
    start = time.time()
    while time.time() - start < 1.0:
        res = client.post(f"/api/vacuum/{round_id}/heartbeat", data={"key": key})
        assert res.status_code == 200
        time.sleep(0.2)
    snap = _state(client, round_id, key)["vacuum"]
    assert snap["phase"] == "first_measured"
    assert snap["heartbeat"]["count"] >= 3
    assert snap["snapshot"]["alive"] is True
    client.post(f"/api/vacuum/{round_id}/end", data={"key": key})
    store.shutdown()


def test_new_round_ends_previous_round_and_releases_its_snapshot(web, database_url):
    client, store = web
    first_id, first_key = _start(client)
    first_pid = _state(client, first_id, first_key)["vacuum"]["snapshot"]["pid"]
    second_id, second_key = _start(client)

    old = _state(client, first_id)["vacuum"]
    assert old["phase"] == "ended"
    assert old["snapshot"]["alive"] is False
    with psycopg.connect(database_url, autocommit=True) as conn:
        assert (
            conn.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE pid = %s", (first_pid,)
            ).fetchone()[0]
            == 0
        )
    # The old page's key no longer drives anything.
    res = client.post(f"/api/vacuum/{first_id}/end-snapshot", data={"key": first_key})
    assert res.status_code == 409
    new = _state(client, second_id, second_key)["vacuum"]
    assert new["phase"] == "first_measured"
    client.post(f"/api/vacuum/{second_id}/end", data={"key": second_key})
    store.shutdown()


def test_parse_vacuum_verbose():
    from app.vacuum import parse_vacuum_verbose

    message = (
        'finished vacuuming "x": index scans: 0\n'
        "pages: 0 removed, 1 remain, 1 scanned (100.00% of total)\n"
        "tuples: 0 removed, 2 remain, 1 are dead but not yet removable\n"
        "removable cutoff: 754, which was 1 XIDs old when operation ended"
    )
    assert parse_vacuum_verbose([message]) == {
        "removed": 0,
        "remain": 2,
        "dead_not_removable": 1,
        "removable_cutoff": 754,
        "cutoff_age_xids": 1,
    }
    assert parse_vacuum_verbose(["nothing here"]) is None
