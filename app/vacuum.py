"""VACUUM / repeatable-read snapshot diagnostic.

The question this drill answers: after a plain ``VACUUM`` has run, is a read
snapshot still keeping an old row version alive?

Each round works on its own sample table (``vacuum_drill_counter``) and runs in
a fixed order:

1. reset the sample table to a single row with ``reading = 0``;
2. open a ``REPEATABLE READ`` snapshot session on the web server and read the
   counter through it;
3. update the counter on a *different* connection and commit;
4. while the snapshot is still open, run a plain ``VACUUM (VERBOSE)`` and record
   how many old versions were removed and how many are still in the table;
5. once the user (the initiating page) ends the snapshot, close the snapshot
   session and run the same measurement again on the same table.

No further update of the sample table is allowed between the two measurements:
the row's ``reading``/``xmin`` observed after step 3 is the baseline and is
re-checked before both VACUUM runs.  If anything updates the sample table in
between, the affected measurement is refused and the round reports
``measure_failed``.

The snapshot is only kept while the page that started the round sends
heartbeats.  Only that page holds the round's ``page_key``: a page opened
without it may observe the round but can never extend or otherwise keep the
snapshot alive.  When the heartbeat is missing for
``DIAG_HEARTBEAT_TIMEOUT_SECONDS`` (25 s by default, so the database snapshot is
released within 30 s) the watchdog interrupts the round and releases the
snapshot session.  A snapshot that disappears unexpectedly, or a failed
measurement, marks the phase that failed and cleans up the round's sessions.
"""

from __future__ import annotations

import copy
import datetime as dt
import hmac
import logging
import re
import secrets
import threading
import time
import uuid
from collections import OrderedDict
from typing import Any

import psycopg

from .config import settings
from .db import VACUUM_DRILL_ROW_ID, connect

logger = logging.getLogger("lockdrill.vacuum")

TABLE = "vacuum_drill_counter"
ROW_ID = VACUUM_DRILL_ROW_ID
HISTORY_LIMIT = 20

# Phases are model states: "snapshot_open" and "snapshot_ended" are the two
# measurement wins; everything else either completed a measurement or reports
# where the round stopped.
PHASES = {
    "starting": "正在准备本轮",
    "snapshot_open": "快照已打开，等待首测",
    "first_measured": "快照仍打开，首测完成",
    "snapshot_ended": "快照已结束",
    "second_measured": "复测完成",
    "done": "本轮完成",
    "interrupted": "快照被中断，未完成复测",
    "snapshot_lost": "快照会话意外失效",
    "measure_failed": "测量失败",
    "error": "本轮失败",
    "ended": "本轮已结束",
}

# Phases in which the round's snapshot session is supposed to exist.
SNAPSHOT_PHASES = {"snapshot_open", "first_measured"}
# Phases after which the round is no longer running.
TERMINAL_PHASES = {"done", "interrupted", "snapshot_lost", "measure_failed", "error", "ended"}


class VacuumDrillError(Exception):
    """Base class for vacuum-diagnostic control errors."""

    status_code = 400


class VacuumDrillNotFound(VacuumDrillError):
    status_code = 410


class VacuumDrillTokenMismatch(VacuumDrillError):
    status_code = 403


class VacuumDrillConflict(VacuumDrillError):
    status_code = 409


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ", timespec="microseconds")
    return str(value)


def _app_name(vacuum_id: str, role: str) -> str:
    # PostgreSQL truncates application_name to 63 bytes (NAMEDATALEN - 1).
    # "vacuum:" lets startup cleanup find sessions from a previous process
    # without touching the row-lock drill's sessions.
    return f"{settings.session_prefix}:vacuum:{role}:{vacuum_id}"[:63]


def _exec(conn: psycopg.Connection[Any], sql: str, params: Any = None) -> Any:
    cur = conn.execute(sql) if params is None else conn.execute(sql, params)
    return cur.fetchone() if cur.description else None


def _one(conn: psycopg.Connection[Any], sql: str, params: Any = None) -> dict[str, Any]:
    return _exec(conn, sql, params) or {}


def parse_vacuum_verbose(messages: list[str]) -> dict[str, Any] | None:
    """Extract the per-relation statistics from ``VACUUM (VERBOSE)`` notices.

    PostgreSQL reports, for example::

        tuples: 0 removed, 2 remain, 1 are dead but not yet removable

    ``removed`` counts old versions VACUUM could physically remove, ``remain``
    the item pointers still in the table after the run, and the third field the
    ones that are dead but pinned by an old snapshot.  Values come from the
    database's own output; nothing is inferred.
    """
    result: dict[str, Any] | None = None
    for message in messages:
        match = re.search(
            r"tuples:\s*(\d+)\s+removed,\s*(\d+)\s+remain"
            r"(?:,\s*(\d+)\s+are\s+dead\s+but\s+not\s+yet\s+removable)?",
            message or "",
        )
        if match is None:
            continue
        result = {
            "removed": int(match.group(1)),
            "remain": int(match.group(2)),
            "dead_not_removable": int(match.group(3) or 0),
        }
        cutoff = re.search(
            r"removable cutoff:\s*(\d+),\s*which was\s+(-?\d+)\s+XIDs old",
            message,
        )
        result["removable_cutoff"] = int(cutoff.group(1)) if cutoff else None
        result["cutoff_age_xids"] = int(cutoff.group(2)) if cutoff else None
    return result


class MeasurementError(Exception):
    """A VACUUM measurement could not be completed or verified."""


class VacuumRound:
    """One VACUUM diagnostic round and its PostgreSQL sessions."""

    def __init__(self, round_id: str, round_no: int, page_key: str) -> None:
        self.id = round_id
        self.round = round_no
        self.page_key = page_key
        self.created_at = utcnow()
        self.ended_at: dt.datetime | None = None
        self.ended_reason: str | None = None

        self.phase = "starting"
        self.phase_note: str | None = None
        self.phase_history: list[dict[str, Any]] = [
            {"phase": "starting", "at": iso(self.created_at), "note": "本轮开始"}
        ]

        self.snapshot_app = _app_name(round_id, "snap")
        self.writer_app = _app_name(round_id, "write")
        self.vacuum_app = _app_name(round_id, "vacuum")

        self.snapshot_conn: psycopg.Connection[Any] | None = None
        self.snapshot_pid: int | None = None
        self.snapshot_backend_start: dt.datetime | None = None
        self.snapshot_xact_start: dt.datetime | None = None
        self.snapshot_token: str | None = None
        self.isolation: str | None = None

        self.snapshot_reading: int | None = None
        self.current_reading: int | None = None
        self.baseline: dict[str, Any] | None = None
        self.first: dict[str, Any] | None = None
        self.second: dict[str, Any] | None = None

        self.snapshot_released: bool | None = None
        self.snapshot_released_at: str | None = None

        self.last_heartbeat = time.monotonic()
        self.heartbeat_count = 0
        self.ending = False
        # A synchronous operation (setup, measurement, release) owns the round
        # and its connections; the watchdog must not touch them meanwhile.
        self.busy = False
        self.lock = threading.RLock()

    # -- helpers ---------------------------------------------------------
    def is_running(self) -> bool:
        return self.phase not in TERMINAL_PHASES

    def snapshot_expected(self) -> bool:
        return self.phase in SNAPSHOT_PHASES

    def heartbeat_age(self) -> float:
        return time.monotonic() - self.last_heartbeat

    def touch(self) -> float:
        self.last_heartbeat = time.monotonic()
        self.heartbeat_count += 1
        return self.last_heartbeat

    def set_phase(self, phase: str, note: str | None = None) -> None:
        self.phase = phase
        self.phase_note = note
        self.phase_history.append(
            {"phase": phase, "at": iso(utcnow()), "note": note}
        )


class VacuumStore:
    """In-memory registry of VACUUM diagnostic rounds.

    The deployment runs a single application process (see docker-compose.yml),
    so the registry is process-local; PostgreSQL itself is the source of truth
    for the snapshot session.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._start_lock = threading.Lock()
        self._rounds: "OrderedDict[str, VacuumRound]" = OrderedDict()
        self._active_id: str | None = None
        self._round_no = 0
        self._stopping = False
        self._stop_event = threading.Event()
        self._watchdog_thread: threading.Thread | None = None

    # -- registry --------------------------------------------------------
    def get(self, round_id: str) -> VacuumRound | None:
        with self._lock:
            return self._rounds.get(round_id)

    def require(self, round_id: str) -> VacuumRound:
        rnd = self.get(round_id)
        if rnd is None:
            raise VacuumDrillNotFound(
                "该诊断记录已不存在（服务可能已重启或记录已清理），页面不再可操作。"
            )
        return rnd

    def active(self) -> VacuumRound | None:
        with self._lock:
            if self._active_id is None:
                return None
            return self._rounds.get(self._active_id)

    def latest(self) -> VacuumRound | None:
        """The running round, otherwise the most recent round (any phase)."""
        running = self.active()
        if running is not None:
            return running
        with self._lock:
            if not self._rounds:
                return None
            return next(reversed(self._rounds.values()))

    def recent(self, limit: int = 8) -> list[VacuumRound]:
        with self._lock:
            items = list(self._rounds.values())
        return items[-limit:][::-1]

    def _register(self, rnd: VacuumRound) -> None:
        with self._lock:
            while len(self._rounds) >= HISTORY_LIMIT:
                removable = next(
                    (rid for rid, item in self._rounds.items() if not item.is_running()),
                    None,
                )
                if removable is None:
                    break
                self._rounds.pop(removable, None)
            self._rounds[rnd.id] = rnd
            self._active_id = rnd.id

    # -- watchdog --------------------------------------------------------
    def start_watchdog(self) -> None:
        with self._lock:
            if self._watchdog_thread is not None and self._watchdog_thread.is_alive():
                return
            self._watchdog_thread = threading.Thread(
                target=self._watchdog_loop,
                name="vacuum-diag-watchdog",
                daemon=True,
            )
            self._watchdog_thread.start()

    def stop_watchdog(self) -> None:
        self._stop_event.set()
        thread = self._watchdog_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=3.0)

    def _watchdog_loop(self) -> None:
        while not self._stop_event.wait(settings.diag_watchdog_interval_seconds):
            try:
                self._watchdog_tick()
            except Exception:  # never let the watchdog die
                logger.exception("vacuum diagnostic watchdog tick failed")

    def _watchdog_tick(self) -> None:
        rnd = self.active()
        if rnd is None or not rnd.is_running():
            return
        with rnd.lock:
            if rnd.ending or rnd.busy or not rnd.is_running():
                return
            if rnd.snapshot_expected() and rnd.snapshot_pid is not None:
                alive = self._snapshot_alive(rnd)
                if not alive:
                    rnd.ending = True
                    self._finish_locked(
                        rnd,
                        "snapshot_lost",
                        "快照会话已不在数据库中（意外失效），本轮会话已清理，请重新开始。",
                    )
                    return
            age = rnd.heartbeat_age()
            timeout = settings.diag_heartbeat_timeout_seconds
            if age > timeout:
                rnd.ending = True
                self._finish_locked(
                    rnd,
                    "interrupted",
                    f"发起页已 {age:.0f} 秒未发送心跳（上限 {timeout:.0f} 秒），"
                    "快照已中断并释放；重新连接后可重新开始。",
                )

    # -- start -----------------------------------------------------------
    def _wait_idle(self, rnd: VacuumRound, timeout: float = 5.0) -> None:
        """Wait until a round's synchronous operation has finished."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with rnd.lock:
                if not rnd.busy:
                    return
            time.sleep(0.05)

    def start(self) -> VacuumRound:
        with self._start_lock:
            if self._stopping:
                raise VacuumDrillError("服务正在关闭，无法开始新的诊断。")
            self.start_watchdog()
            previous = self.active()
            if previous is not None and previous.is_running():
                # Let an in-flight measurement finish before tearing its
                # sessions down, so the round's own bookkeeping stays coherent.
                self._wait_idle(previous)
                with previous.lock:
                    previous.ending = True
                    self._finish_locked(
                        previous, "ended", "开始新一轮诊断，上一轮已结束并释放快照"
                    )
            with self._lock:
                self._round_no += 1
                round_no = self._round_no
            rnd = VacuumRound(uuid.uuid4().hex, round_no, secrets.token_urlsafe(24))
            self._register(rnd)
            with rnd.lock:
                rnd.busy = True
            try:
                self._setup(rnd)
            except Exception as exc:
                logger.exception("vacuum diagnostic setup failed for %s", rnd.id)
                message = f"{type(exc).__name__}: {exc}"
                with rnd.lock:
                    rnd.ending = True
                    self._finish_locked(
                        rnd,
                        "measure_failed" if isinstance(exc, MeasurementError) else "error",
                        f"本轮初始化失败：{message}",
                    )
                raise VacuumDrillError(f"无法开始真空诊断：{message}") from exc
            finally:
                with rnd.lock:
                    rnd.busy = False
            return rnd

    def _setup(self, rnd: VacuumRound) -> None:
        # 1. Reset the dedicated sample table, so every round starts from one
        #    live row and no old versions from earlier rounds.
        with _admin() as admin:
            admin.execute("SET lock_timeout = '5s'")
            admin.execute(f"TRUNCATE {TABLE}")
            admin.execute(
                f"INSERT INTO {TABLE} (id, reading) VALUES (%s, 0)", (ROW_ID,)
            )

        # 2. Open the repeatable-read snapshot on its own connection and read
        #    the counter through it.
        conn = connect(autocommit=False, application_name=rnd.snapshot_app)
        atexit_guard = False
        try:
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            with rnd.lock:
                rnd.snapshot_conn = conn
            identity = _one(
                conn,
                """
                SELECT pg_backend_pid() AS pid, backend_start
                FROM pg_stat_activity
                WHERE pid = pg_backend_pid()
                """,
            )
            with rnd.lock:
                rnd.snapshot_pid = identity["pid"]
                rnd.snapshot_backend_start = identity["backend_start"]
            # The server-side idle timeout is only a backstop for a dead app
            # process; while this app is alive the watchdog releases the
            # snapshot after the page heartbeat timeout.
            _exec(
                conn,
                "SELECT set_config('idle_in_transaction_session_timeout', %s, true)",
                # Long enough that the watchdog (not PostgreSQL) decides; the
                # process-death backstop only needs to bound an orphan.
                (f"{int(settings.diag_heartbeat_timeout_seconds) + 60}s",),
            )
            state = _one(
                conn,
                "SELECT current_setting('transaction_isolation') AS isolation, now() AS ts",
            )
            reading = _one(
                conn, f"SELECT reading FROM {TABLE} WHERE id = %s", (ROW_ID,)
            )
            with rnd.lock:
                rnd.isolation = state["isolation"]
                rnd.snapshot_xact_start = state["ts"]
                rnd.snapshot_reading = reading["reading"]

            # 3. Update the counter on a different connection and commit.
            with connect(autocommit=False, application_name=rnd.writer_app) as writer:
                updated = _one(
                    writer,
                    f"""
                    UPDATE {TABLE}
                    SET reading = reading + 1, updated_at = now()
                    WHERE id = %s
                    RETURNING reading, updated_at, xmin::text AS xmin
                    """,
                    (ROW_ID,),
                )
                writer.commit()
            if updated is None:
                raise MeasurementError("更新样例表未匹配到行")
            with rnd.lock:
                rnd.current_reading = updated["reading"]
                rnd.baseline = {
                    "reading": updated["reading"],
                    "xmin": updated["xmin"],
                    "updated_at": iso(updated["updated_at"]),
                }
                rnd.set_phase(
                    "snapshot_open",
                    f"快照已打开（PID {rnd.snapshot_pid}，读数 "
                    f"{rnd.snapshot_reading}）；另一连接已提交更新，当前读数 "
                    f"{rnd.current_reading}。",
                )
            atexit_guard = True

            # 4. The first measurement runs with the snapshot still open.
            first = self._measure(rnd, "first")
            with rnd.lock:
                rnd.first = first
                rnd.set_phase(
                    "first_measured",
                    "首测完成：快照仍打开，等待发起页结束快照后复测。",
                )
                # The first measurement itself took time; the page heartbeat
                # deadline starts from "now", not from round creation.
                rnd.touch()
        finally:
            if not atexit_guard:
                # Setup failed before the first measurement: make sure the
                # snapshot connection is not left behind.
                self._close_snapshot_conn(rnd)

    # -- measurements ----------------------------------------------------
    def _read_sample(self) -> dict[str, Any] | None:
        with _admin() as admin:
            row = _one(
                admin,
                f"SELECT reading, updated_at, xmin::text AS xmin, "
                f"pg_stat_get_live_tuples('{TABLE}'::regclass) AS live_tuples, "
                f"pg_stat_get_dead_tuples('{TABLE}'::regclass) AS dead_tuples "
                f"FROM {TABLE} WHERE id = %s",
                (ROW_ID,),
            )
        if not row:
            return None
        row["updated_at"] = iso(row["updated_at"])
        return row

    def _check_baseline(self, rnd: VacuumRound, row: dict[str, Any] | None, when: str) -> None:
        baseline = rnd.baseline or {}
        if row is None:
            raise MeasurementError(f"{when}样例表行不存在，测量无效")
        if row["reading"] != baseline.get("reading") or row["xmin"] != baseline.get(
            "xmin"
        ):
            raise MeasurementError(
                f"{when}样例表已被更新（基线 reading={baseline.get('reading')} "
                f"xmin={baseline.get('xmin')}，实测 reading={row['reading']} "
                f"xmin={row['xmin']}），本轮不再更新样例表，测量作废"
            )

    def _pinning_sessions(self, rnd: VacuumRound) -> list[dict[str, Any]]:
        """Sessions whose snapshot may still pin the old row version.

        A backend can keep the old version alive only if its ``backend_xmin``
        is not newer than the xid that produced the new version.  This is
        reported as context; the VACUUM output remains the source of truth.
        """
        baseline_xmin = (rnd.baseline or {}).get("xmin")
        try:
            baseline_num = int(baseline_xmin)
        except (TypeError, ValueError):
            return []
        try:
            with _admin() as admin:
                rows = admin.execute(
                    """
                    SELECT pid, application_name, state, usename,
                           backend_xmin::text AS backend_xmin,
                           round(EXTRACT(EPOCH FROM (now() - xact_start))::numeric, 1)
                               AS xact_age_seconds
                    FROM pg_stat_activity
                    WHERE datname = current_database()
                      AND backend_xmin IS NOT NULL
                      AND pid <> pg_backend_pid()
                    ORDER BY pid
                    """
                ).fetchall()
        except Exception as exc:
            logger.warning("could not inspect pinning sessions: %s", exc)
            return []
        result: list[dict[str, Any]] = []
        for row in rows:
            data = dict(row)
            try:
                data["blocks_cleanup"] = int(data["backend_xmin"]) <= baseline_num
            except (TypeError, ValueError):
                data["blocks_cleanup"] = None
            if data.get("xact_age_seconds") is not None:
                data["xact_age_seconds"] = float(data["xact_age_seconds"])
            data["is_this_snapshot"] = data["pid"] == rnd.snapshot_pid
            result.append(data)
        return result

    def _measure(self, rnd: VacuumRound, label: str) -> dict[str, Any]:
        started_at = utcnow()
        before = self._read_sample()
        self._check_baseline(rnd, before, "VACUUM 之前")
        messages: list[str] = []
        started = time.monotonic()
        try:
            with connect(autocommit=True, application_name=rnd.vacuum_app) as conn:
                conn.add_notice_handler(
                    lambda diag: messages.append(diag.message_primary or "")
                )
                conn.execute(f"VACUUM (VERBOSE) {TABLE}")
        except Exception as exc:
            raise MeasurementError(f"VACUUM 执行失败：{type(exc).__name__}: {exc}") from exc
        elapsed = time.monotonic() - started
        stats = parse_vacuum_verbose(messages)
        if stats is None:
            raise MeasurementError("VACUUM 未返回可解析的统计信息（缺少 tuples: 行）")
        after = self._read_sample()
        self._check_baseline(rnd, after, "VACUUM 之后")
        measurement = {
            "label": label,
            "phase_at": rnd.phase,
            "snapshot_open": rnd.snapshot_expected(),
            "started_at": iso(started_at),
            "finished_at": iso(utcnow()),
            "elapsed_seconds": round(elapsed, 3),
            "removed": stats["removed"],
            "retained": stats["dead_not_removable"],
            "remain": stats["remain"],
            "removable_cutoff": stats.get("removable_cutoff"),
            "cutoff_age_xids": stats.get("cutoff_age_xids"),
            "live_tuples_after": after["live_tuples"] if after else None,
            "dead_tuples_after": after["dead_tuples"] if after else None,
            "row": after,
            "snapshot_reading": rnd.snapshot_reading,
            "current_reading": rnd.current_reading,
            "snapshot_pid": rnd.snapshot_pid,
            "pinning_sessions": self._pinning_sessions(rnd),
            "vacuum_messages": messages,
        }
        if label == "first":
            # Prove the snapshot still sees the old reading after VACUUM.
            try:
                reread = _one(
                    rnd.snapshot_conn,
                    f"SELECT reading FROM {TABLE} WHERE id = %s",
                    (ROW_ID,),
                )
                measurement["snapshot_reread"] = reread["reading"]
            except Exception as exc:
                raise MeasurementError(
                    f"VACUUM 后无法通过快照会话读取样例表：{type(exc).__name__}: {exc}"
                ) from exc
        return measurement

    # -- page heartbeat --------------------------------------------------
    def _key_matches(self, expected: str, given: str | None) -> bool:
        if not given:
            return False
        try:
            return hmac.compare_digest(expected.encode(), given.encode())
        except (AttributeError, UnicodeError):
            return False

    def authorize(self, rnd: VacuumRound, page_key: str | None) -> None:
        if not self._key_matches(rnd.page_key, page_key):
            raise VacuumDrillTokenMismatch(
                "只有发起本轮的页面可以维持快照；本页面没有发起页凭据。"
            )

    def is_initiator(self, rnd: VacuumRound | None, page_key: str | None) -> bool:
        if rnd is None:
            return False
        return self._key_matches(rnd.page_key, page_key)

    def heartbeat(self, round_id: str, page_key: str | None) -> VacuumRound:
        rnd = self.require(round_id)
        self.authorize(rnd, page_key)
        with rnd.lock:
            if not rnd.is_running():
                raise VacuumDrillConflict(
                    f"本轮当前阶段为 {rnd.phase}，不再维持快照。"
                )
            rnd.touch()
            if rnd.ending or rnd.busy:
                # A measurement or cleanup is in progress; the page heartbeat
                # is still valid but must not touch the snapshot connection.
                return rnd
            if rnd.snapshot_expected():
                try:
                    _one(rnd.snapshot_conn, "SELECT 1 AS alive")
                except Exception:
                    rnd.ending = True
                    self._finish_locked(
                        rnd,
                        "snapshot_lost",
                        "快照会话在心跳检查时已失效，本轮会话已清理，请重新开始。",
                    )
                    raise VacuumDrillConflict(
                        "快照会话已意外失效，本轮会话已清理，请重新开始。"
                    )
            return rnd

    # -- end snapshot / second measurement -------------------------------
    def end_snapshot(self, round_id: str, page_key: str | None) -> VacuumRound:
        rnd = self.require(round_id)
        self.authorize(rnd, page_key)
        with rnd.lock:
            if rnd.phase in ("done", "measure_failed", "snapshot_lost"):
                # Already settled; keep the recorded outcome.
                return rnd
            if rnd.phase in ("interrupted", "ended", "error"):
                raise VacuumDrillConflict(
                    f"本轮当前阶段为 {rnd.phase}，无法结束快照；请重新开始。"
                )
            if rnd.phase != "first_measured":
                raise VacuumDrillConflict(
                    f"本轮当前阶段为 {rnd.phase}，首测尚未完成，暂时不能结束快照。"
                )
            rnd.ending = True
            rnd.busy = True
        try:
            released = self._close_snapshot_for_second(rnd)
            if not released:
                with rnd.lock:
                    rnd.set_phase(
                        "snapshot_ended",
                        "已结束快照，但数据库确认释放超时，仍将继续复测。",
                    )
            else:
                with rnd.lock:
                    rnd.set_phase(
                        "snapshot_ended", "快照会话已关闭，数据库已确认释放。"
                    )
            try:
                second = self._measure(rnd, "second")
            except MeasurementError as exc:
                with rnd.lock:
                    self._finish_locked(rnd, "measure_failed", f"复测失败：{exc}")
                return rnd
            except Exception as exc:
                logger.exception("second vacuum measurement failed for %s", rnd.id)
                with rnd.lock:
                    self._finish_locked(
                        rnd,
                        "measure_failed",
                        f"复测异常：{type(exc).__name__}: {exc}",
                    )
                return rnd
            with rnd.lock:
                rnd.second = second
                self._finish_locked(rnd, "done", "复测完成。")
            return rnd
        finally:
            with rnd.lock:
                rnd.busy = False
                if rnd.phase == "first_measured":
                    # The round keeps running (the snapshot is already gone).
                    rnd.ending = False

    # -- end / cleanup ---------------------------------------------------
    def end(self, round_id: str, page_key: str | None = None, reason: str = "用户结束了本轮诊断") -> VacuumRound:
        rnd = self.require(round_id)
        self.authorize(rnd, page_key)
        with rnd.lock:
            if rnd.busy:
                raise VacuumDrillConflict("本轮正在测量或清理，请等待本次操作完成。")
            if not rnd.is_running():
                return rnd
            rnd.ending = True
            self._finish_locked(rnd, "ended", reason)
        return rnd

    def _finish_locked(self, rnd: VacuumRound, phase: str, note: str) -> None:
        """Clean up the round's sessions and record a terminal phase.

        The caller must have set ``rnd.ending`` and hold ``rnd.lock``.  Cleanup
        runs while the lock is held so a heartbeat cannot touch a connection
        that is being closed.
        """
        if phase == "ended" and rnd.phase in TERMINAL_PHASES:
            # Idempotent shutdown/cleanup of an already-finished round.
            with self._lock:
                if self._active_id == rnd.id:
                    self._active_id = None
            return
        try:
            self._cleanup_sessions(rnd)
        except Exception:
            logger.exception("cleanup failed for vacuum round %s", rnd.id)
        finally:
            rnd.set_phase(phase, note)
            rnd.ended_at = utcnow()
            rnd.ended_reason = note
            with self._lock:
                if self._active_id == rnd.id:
                    self._active_id = None

    def _cleanup_sessions(self, rnd: VacuumRound) -> None:
        self._close_snapshot_conn(rnd)
        # Terminate anything this round started that is still connected.  The
        # application name embeds the round id, so this can never touch another
        # round's or the row-lock drill's sessions.
        try:
            with _admin() as admin:
                admin.execute(
                    """
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE application_name = ANY(%s)
                      AND pid <> pg_backend_pid()
                    """,
                    ([rnd.snapshot_app, rnd.writer_app, rnd.vacuum_app],),
                )
        except Exception:
            logger.exception("could not terminate sessions of vacuum round %s", rnd.id)
        released = self._wait_snapshot_gone(rnd, timeout=3.0)
        with rnd.lock:
            rnd.snapshot_released = released
            rnd.snapshot_released_at = iso(utcnow()) if released else None

    def _close_snapshot_for_second(self, rnd: VacuumRound) -> bool:
        """Close the snapshot session and wait until the database confirms it is gone."""
        self._close_snapshot_conn(rnd)
        return self._wait_snapshot_gone(rnd, timeout=3.0)

    def _close_snapshot_conn(self, rnd: VacuumRound) -> None:
        with rnd.lock:
            conn = rnd.snapshot_conn
            rnd.snapshot_conn = None
        if conn is None:
            return
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass

    def _wait_snapshot_gone(self, rnd: VacuumRound, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        while True:
            if not self._snapshot_alive(rnd):
                return True
            if time.monotonic() >= deadline:
                return False
            try:
                with _admin() as admin:
                    admin.execute(
                        """
                        SELECT pg_terminate_backend(pid)
                        FROM pg_stat_activity
                        WHERE application_name = %s
                          AND pid <> pg_backend_pid()
                        """,
                        (rnd.snapshot_app,),
                    )
            except Exception:
                logger.exception("could not terminate snapshot of round %s", rnd.id)
            time.sleep(0.1)

    def _snapshot_alive(self, rnd: VacuumRound) -> bool:
        try:
            with _admin() as admin:
                # The round's sessions are gone if the exact snapshot session
                # (pid + backend_start + application_name) is no longer
                # visible.  Before the pid is known, look the app name up.
                if rnd.snapshot_pid is not None and rnd.snapshot_backend_start is not None:
                    row = _one(
                        admin,
                        """
                        SELECT pid FROM pg_stat_activity
                        WHERE pid = %s AND backend_start = %s
                          AND application_name = %s
                        """,
                        (
                            rnd.snapshot_pid,
                            rnd.snapshot_backend_start,
                            rnd.snapshot_app,
                        ),
                    )
                    return bool(row)
                if rnd.snapshot_pid is None:
                    return False
                row = _one(
                    admin,
                    "SELECT pid FROM pg_stat_activity WHERE application_name = %s",
                    (rnd.snapshot_app,),
                )
                return bool(row)
        except Exception:
            # Unknown: treat the session as alive, so it is terminated rather
            # than declared gone without evidence.
            logger.exception("could not check snapshot liveness for %s", rnd.id)
            return True

    # -- lifecycle -------------------------------------------------------
    def shutdown(self) -> None:
        with self._start_lock:
            self._stopping = True
        self.stop_watchdog()
        with self._lock:
            rounds = list(self._rounds.values())
        for rnd in rounds:
            if rnd.is_running():
                self._wait_idle(rnd)
                with rnd.lock:
                    rnd.ending = True
                    self._finish_locked(rnd, "ended", "服务关闭，快照会话已结束")

    def reset(self, reason: str = "应用重启，诊断记录已丢弃") -> None:
        with self._lock:
            rounds = list(self._rounds.values())
        for rnd in rounds:
            if rnd.is_running():
                self._wait_idle(rnd)
                with rnd.lock:
                    rnd.ending = True
                    self._finish_locked(rnd, "ended", reason)
        with self._lock:
            self._rounds.clear()
            self._active_id = None
            self._round_no = 0

    # -- observation -----------------------------------------------------
    def verdict(self, rnd: VacuumRound) -> dict[str, Any] | None:
        first, second = rnd.first, rnd.second
        if first is None and second is None:
            return None
        verdict: dict[str, Any] = {"status": "incomplete", "text": ""}
        if first is not None:
            verdict["first"] = {
                "removed": first["removed"],
                "retained": first["retained"],
            }
        if second is not None:
            verdict["second"] = {
                "removed": second["removed"],
                "retained": second["retained"],
            }
        if first is None:
            verdict["text"] = "首测尚未完成，没有可比较的结果。"
            return verdict
        if second is None:
            if rnd.phase == "first_measured":
                verdict["text"] = (
                    f"快照打开时首测：VACUUM 移除 {first['removed']} 个旧版本，"
                    f"仍有 {first['retained']} 个旧版本留在表中。"
                    "等待结束快照后复测。"
                )
            else:
                verdict["text"] = (
                    f"首测：VACUUM 移除 {first['removed']} 个旧版本，"
                    f"仍有 {first['retained']} 个旧版本留在表中。复测未完成。"
                )
            return verdict
        verdict["status"] = "compared"
        if first["retained"] > 0 and second["retained"] == 0:
            verdict["status"] = "snapshot_retained"
            verdict["text"] = (
                f"快照打开时：移除 {first['removed']} 个旧版本，"
                f"{first['retained']} 个仍留在表中；结束快照后：移除 "
                f"{second['removed']} 个，{second['retained']} 个仍留在表中。"
                "结论：可重复读快照确实留住了旧行版本；快照结束后普通 VACUUM "
                "已将其回收。"
            )
        elif first["retained"] > 0 and second["retained"] > 0:
            others = [
                s
                for s in (second.get("pinning_sessions") or [])
                if s.get("blocks_cleanup") and not s.get("is_this_snapshot")
            ]
            detail = ""
            if others:
                detail = " 仍可能钉住旧版本的会话：" + "、".join(
                    f"PID {s['pid']}"
                    f"（{s.get('application_name') or '未知应用'}，"
                    f"xmin={s.get('backend_xmin')}）"
                    for s in others
                ) + "。"
            verdict["status"] = "inconclusive"
            verdict["text"] = (
                f"快照结束后仍有 {second['retained']} 个旧版本留在表中，"
                "不能确认回收只受快照影响。" + detail
            )
        elif first["retained"] == 0 and second["retained"] == 0:
            verdict["status"] = "no_retention"
            verdict["text"] = (
                "两次测量都未发现被留住的旧版本；请确认首测前样例表已产生旧版本"
                "（本轮更新已提交）。"
            )
        else:
            verdict["status"] = "unexpected"
            verdict["text"] = (
                f"首测保留 {first['retained']} 个旧版本，复测保留 "
                f"{second['retained']} 个，结果不符合预期，请人工核对。"
            )
        return verdict

    def snapshot(self, rnd: VacuumRound) -> dict[str, Any]:
        snap: dict[str, Any] = {
            "id": rnd.id,
            "round": rnd.round,
            "phase": rnd.phase,
            "phase_label": PHASES.get(rnd.phase, rnd.phase),
            "phase_note": rnd.phase_note,
            "phase_history": copy.deepcopy(rnd.phase_history),
            "created_at": iso(rnd.created_at),
            "ended_at": iso(rnd.ended_at),
            "ended_reason": rnd.ended_reason,
            "is_running": rnd.is_running(),
            "isolation": rnd.isolation,
            "snapshot": {
                "pid": rnd.snapshot_pid,
                "backend_start": iso(rnd.snapshot_backend_start),
                "application_name": rnd.snapshot_app,
                "xact_start": iso(rnd.snapshot_xact_start),
                "reading": rnd.snapshot_reading,
                "alive": None,
                "state": None,
                "released": rnd.snapshot_released,
                "released_at": rnd.snapshot_released_at,
            },
            "current_reading": rnd.current_reading,
            "baseline": rnd.baseline,
            "heartbeat": {
                "count": rnd.heartbeat_count,
                "age_seconds": round(rnd.heartbeat_age(), 1),
                "timeout_seconds": settings.diag_heartbeat_timeout_seconds,
                "interval_seconds": settings.diag_heartbeat_interval_seconds,
                "deadline_in_seconds": max(
                    0.0,
                    round(
                        settings.diag_heartbeat_timeout_seconds - rnd.heartbeat_age(),
                        1,
                    ),
                ),
            },
            "first": rnd.first,
            "second": rnd.second,
            "verdict": self.verdict(rnd),
            "db_error": None,
        }
        try:
            with _admin() as admin:
                sessions = {}
                if rnd.snapshot_pid is not None:
                    sessions = _read_sessions(admin, rnd.snapshot_pid)
                row = sessions.get(rnd.snapshot_pid) if rnd.snapshot_pid else None
                snap["snapshot"]["alive"] = row is not None
                snap["snapshot"]["state"] = row["state"] if row else None
                snap["snapshot"]["wait_event"] = (
                    f"{row['wait_event_type']}/{row['wait_event']}"
                    if row and row.get("wait_event")
                    else None
                )
                current = _one(
                    admin, f"SELECT reading, updated_at FROM {TABLE} WHERE id = %s", (ROW_ID,)
                )
                if current:
                    snap["live_row"] = {
                        "reading": current["reading"],
                        "updated_at": iso(current["updated_at"]),
                    }
                snap["db_time"] = iso(_one(admin, "SELECT now() AS ts")["ts"])
        except Exception as exc:
            snap["db_error"] = f"{type(exc).__name__}: {exc}"
        return snap


# ---------------------------------------------------------------------------
# PostgreSQL helpers
# ---------------------------------------------------------------------------


def _admin() -> psycopg.Connection[Any]:
    return connect(application_name=f"{settings.session_prefix}:vacuum-admin", autocommit=True)


_SESSIONS_SQL = """
SELECT pid, backend_start, xact_start, state, wait_event_type, wait_event
FROM pg_stat_activity
WHERE pid = ANY(%s)
"""


def _read_sessions(
    conn: psycopg.Connection[Any], *pids: int | None
) -> dict[int, dict[str, Any]]:
    wanted = [pid for pid in pids if pid is not None]
    if not wanted:
        return {}
    rows = conn.execute(_SESSIONS_SQL, (wanted,)).fetchall()
    return {row["pid"]: row for row in rows}


store = VacuumStore()
