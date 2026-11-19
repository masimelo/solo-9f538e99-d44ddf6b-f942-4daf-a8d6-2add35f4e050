"""FastAPI application for the PostgreSQL drills (row lock + VACUUM snapshot)."""

from __future__ import annotations

import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlencode

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .config import settings
from .db import connect, ensure_schema
from .drill import DrillError, store
from .vacuum import VacuumDrillError, VacuumDrillNotFound, store as vacuum_store

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("lockdrill.web")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
templates = Jinja2Templates(directory=os.path.join(BASE_DIR, "templates"))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    for attempt in range(1, 31):
        try:
            ensure_schema()
            logger.info("drill schema ready")
            break
        except Exception as exc:  # database may still be starting
            logger.warning("database not ready (attempt %s): %s", attempt, exc)
            if attempt == 30:
                raise
            time.sleep(1)
    # Any session naming this app instance is a leftover from a previous
    # process (a restart loses the in-memory registry): end it and start clean.
    # Only the long-lived drill sessions are matched; admin/health connections
    # and other app instances must not be touched.
    try:
        with connect(application_name="lockdrill:startup", autocommit=True) as conn:
            rows = conn.execute(
                """
                SELECT pid FROM pg_stat_activity
                WHERE (application_name LIKE %s OR application_name LIKE %s)
                  AND pid <> pg_backend_pid()
                """,
                (
                    f"{settings.session_prefix}:drill:%",
                    f"{settings.session_prefix}:vacuum:snap:%",
                ),
            ).fetchall()
            for row in rows:
                conn.execute("SELECT pg_terminate_backend(%s)", (row["pid"],))
            if rows:
                logger.info("terminated %s orphaned drill session(s)", len(rows))
    except Exception:
        logger.exception("could not clean up orphaned drill sessions")
    vacuum_store.start_watchdog()
    try:
        yield
    finally:
        logger.info("shutting down: releasing drill and diagnostic sessions")
        vacuum_store.shutdown()
        store.shutdown()


app = FastAPI(title="PostgreSQL 演练台（行锁 + VACUUM 快照）", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=os.path.join(BASE_DIR, "static")), name="static")


def _json_error(exc: DrillError) -> JSONResponse:
    return JSONResponse(
        {"ok": False, "error": str(exc), "kind": type(exc).__name__},
        status_code=getattr(exc, "status_code", 400),
    )


def _vacuum_json_error(exc: VacuumDrillError) -> JSONResponse:
    return JSONResponse(
        {"ok": False, "error": str(exc), "kind": type(exc).__name__},
        status_code=getattr(exc, "status_code", 400),
    )


def _resolve(drill_id: str | None):
    if drill_id is None:
        return store.active()
    return store.get(drill_id)


def _render(
    request: Request,
    *,
    drill_id: str | None = None,
    message: str | None = None,
    error: str | None = None,
    status_code: int = 200,
) -> HTMLResponse:
    drill = _resolve(drill_id)
    snapshot = store.snapshot(drill) if drill is not None else None
    context: dict[str, Any] = {
        "request": request,
        "snapshot": snapshot,
        # The page token is bound to this drill round; old pages carry old
        # tokens and are rejected by the server.
        "token": drill.token if drill is not None else None,
        "recent": [store.snapshot(item) for item in store.recent()],
        "message": message,
        "error": error,
    }
    return templates.TemplateResponse(request, "index.html", context, status_code=status_code)


# ---------------------------------------------------------------------------
# VACUUM diagnostic page
# ---------------------------------------------------------------------------


def _render_vacuum(
    request: Request,
    *,
    vacuum_id: str | None = None,
    page_key: str | None = None,
    message: str | None = None,
    error: str | None = None,
    status_code: int = 200,
) -> HTMLResponse:
    rnd = vacuum_store.get(vacuum_id) if vacuum_id else vacuum_store.latest()
    snapshot = vacuum_store.snapshot(rnd) if rnd is not None else None
    # Only the initiating page holds the round's page key: it is the only page
    # whose heartbeat can keep the snapshot alive.  Other pages render the
    # same state but are never granted control.
    is_initiator = vacuum_store.is_initiator(rnd, page_key)
    context: dict[str, Any] = {
        "request": request,
        "snapshot": snapshot,
        "page_key": page_key if is_initiator else None,
        "is_initiator": is_initiator,
        "recent": [vacuum_store.snapshot(item) for item in vacuum_store.recent()],
        "message": message,
        "error": error,
        "heartbeat_interval": settings.diag_heartbeat_interval_seconds,
        "heartbeat_timeout": settings.diag_heartbeat_timeout_seconds,
    }
    return templates.TemplateResponse(
        request, "vacuum.html", context, status_code=status_code
    )


@app.get("/vacuum", response_class=HTMLResponse)
async def vacuum_index(request: Request) -> HTMLResponse:
    return _render_vacuum(request)


@app.get("/vacuum/{vacuum_id}", response_class=HTMLResponse)
async def vacuum_page(
    request: Request,
    vacuum_id: str,
    key: str | None = None,
    notice: str | None = None,
    warn: str | None = None,
) -> HTMLResponse:
    if vacuum_store.get(vacuum_id) is None:
        return _render_vacuum(
            request,
            error="该诊断记录已不存在（服务可能已重启或记录已清理），页面不再可操作。",
            status_code=410,
        )
    return _render_vacuum(
        request,
        vacuum_id=vacuum_id,
        page_key=key,
        message=notice,
        error=warn,
    )


@app.post("/vacuum/start")
async def vacuum_start(request: Request) -> HTMLResponse:
    try:
        rnd = vacuum_store.start()
    except VacuumDrillError as exc:
        return _render_vacuum(request, error=f"未能开始诊断：{exc}", status_code=409)
    # The page key is carried in the URL so that a refresh does not lose it;
    # it is never shown as a hidden field to pages that did not start the round.
    return RedirectResponse(url=f"/vacuum/{rnd.id}?key={rnd.page_key}", status_code=303)


def _vacuum_redirect(vacuum_id: str, key: str, **params: str) -> RedirectResponse:
    query = urlencode({"key": key, **params})
    return RedirectResponse(url=f"/vacuum/{vacuum_id}?{query}", status_code=303)


@app.post("/vacuum/{vacuum_id}/end-snapshot")
async def vacuum_end_snapshot_form(
    request: Request, vacuum_id: str, key: str = Form(...)
) -> RedirectResponse:
    try:
        rnd = vacuum_store.end_snapshot(vacuum_id, key)
    except VacuumDrillError as exc:
        return _vacuum_redirect(vacuum_id, key, warn=str(exc))
    if rnd.phase == "done":
        return _vacuum_redirect(vacuum_id, key, notice="快照已结束，复测完成。")
    return _vacuum_redirect(
        vacuum_id,
        key,
        warn=f"复测未完成：{rnd.phase_note or rnd.phase}",
    )


@app.post("/vacuum/{vacuum_id}/end")
async def vacuum_end_form(
    request: Request, vacuum_id: str, key: str = Form(...)
) -> RedirectResponse:
    try:
        vacuum_store.end(vacuum_id, key)
    except VacuumDrillError as exc:
        return _vacuum_redirect(vacuum_id, key, warn=str(exc))
    return RedirectResponse(url="/vacuum", status_code=303)


@app.get("/", response_class=HTMLResponse)
async def index(request: Request) -> HTMLResponse:
    return _render(request)


@app.get("/drill/{drill_id}", response_class=HTMLResponse)
async def drill_page(request: Request, drill_id: str) -> HTMLResponse:
    if store.get(drill_id) is None:
        return _render(
            request,
            error="该演练记录已不存在（服务可能已重启或记录已清理），页面不再可操作。",
            status_code=410,
        )
    return _render(request, drill_id=drill_id)


@app.post("/drill/start")
async def start_drill(request: Request) -> HTMLResponse:
    try:
        drill = store.start()
    except DrillError as exc:
        return _render(request, error=f"未能开始演练：{exc}", status_code=409)
    return RedirectResponse(url=f"/drill/{drill.id}", status_code=303)


@app.post("/drill/{drill_id}/release", response_class=HTMLResponse)
async def release_form(request: Request, drill_id: str, token: str = Form(...)) -> HTMLResponse:
    try:
        store.release(drill_id, token)
    except DrillError as exc:
        return _render(request, drill_id=drill_id, error=str(exc), status_code=exc.status_code)
    return _render(
        request,
        drill_id=drill_id,
        message="解锁操作已完成，下方为以受阻更新真实提交结果作出的判定。",
    )


@app.post("/drill/{drill_id}/end", response_class=HTMLResponse)
async def end_form(request: Request, drill_id: str, token: str = Form(...)) -> HTMLResponse:
    try:
        store.end(drill_id, token)
    except DrillError as exc:
        return _render(request, drill_id=drill_id, error=str(exc), status_code=exc.status_code)
    return RedirectResponse(url="/", status_code=303)


# ---------------------------------------------------------------------------
# JSON API (used by the live poller and by automated checks)
# ---------------------------------------------------------------------------


@app.get("/api/state", response_class=JSONResponse)
async def api_state(drill_id: str | None = None) -> JSONResponse:
    active = store.active()
    drill = store.get(drill_id) if drill_id is not None else active
    return JSONResponse(
        {
            "ok": True,
            "active_drill_id": active.id if active else None,
            "drill": store.snapshot(drill) if drill is not None else None,
            "recent": [store.snapshot(item) for item in store.recent()],
        }
    )


@app.get("/api/drills/{drill_id}", response_class=JSONResponse)
async def api_drill(drill_id: str) -> JSONResponse:
    drill = store.get(drill_id)
    if drill is None:
        return _json_error(
            DrillError("该演练记录已不存在，未执行任何操作。")
        )
    return JSONResponse({"ok": True, "drill": store.snapshot(drill)})


@app.post("/api/drills/{drill_id}/release", response_class=JSONResponse)
async def api_release(drill_id: str, token: str = Form(...)) -> JSONResponse:
    try:
        result = store.release(drill_id, token)
    except DrillError as exc:
        return _json_error(exc)
    return JSONResponse(
        {
            "ok": True,
            "release": result,
            "drill": store.snapshot(store.require(drill_id)),
        }
    )


@app.post("/api/drills/{drill_id}/end", response_class=JSONResponse)
async def api_end(drill_id: str, token: str = Form(...)) -> JSONResponse:
    try:
        store.end(drill_id, token)
    except DrillError as exc:
        return _json_error(exc)
    return JSONResponse({"ok": True, "drill": store.snapshot(store.require(drill_id))})


@app.get("/api/vacuum/state", response_class=JSONResponse)
async def api_vacuum_state(
    vacuum_id: str | None = None, key: str | None = None
) -> JSONResponse:
    rnd = vacuum_store.get(vacuum_id) if vacuum_id else vacuum_store.latest()
    if vacuum_id is not None and rnd is None:
        return _vacuum_json_error(
            VacuumDrillNotFound("该诊断记录已不存在，未执行任何操作。")
        )
    return JSONResponse(
        {
            "ok": True,
            "vacuum": vacuum_store.snapshot(rnd) if rnd is not None else None,
            "is_initiator": vacuum_store.is_initiator(rnd, key),
            "heartbeat_interval_seconds": settings.diag_heartbeat_interval_seconds,
            "heartbeat_timeout_seconds": settings.diag_heartbeat_timeout_seconds,
        }
    )


@app.post("/api/vacuum/{vacuum_id}/heartbeat", response_class=JSONResponse)
async def api_vacuum_heartbeat(vacuum_id: str, key: str = Form(...)) -> JSONResponse:
    try:
        rnd = vacuum_store.heartbeat(vacuum_id, key)
    except VacuumDrillError as exc:
        return _vacuum_json_error(exc)
    return JSONResponse(
        {
            "ok": True,
            "phase": rnd.phase,
            "vacuum": vacuum_store.snapshot(rnd),
        }
    )


@app.post("/api/vacuum/{vacuum_id}/end-snapshot", response_class=JSONResponse)
async def api_vacuum_end_snapshot(vacuum_id: str, key: str = Form(...)) -> JSONResponse:
    try:
        rnd = vacuum_store.end_snapshot(vacuum_id, key)
    except VacuumDrillError as exc:
        return _vacuum_json_error(exc)
    return JSONResponse({"ok": True, "vacuum": vacuum_store.snapshot(rnd)})


@app.post("/api/vacuum/{vacuum_id}/end", response_class=JSONResponse)
async def api_vacuum_end(vacuum_id: str, key: str = Form(...)) -> JSONResponse:
    try:
        rnd = vacuum_store.end(vacuum_id, key)
    except VacuumDrillError as exc:
        return _vacuum_json_error(exc)
    return JSONResponse({"ok": True, "vacuum": vacuum_store.snapshot(rnd)})


@app.get("/healthz", response_class=JSONResponse)
async def healthz() -> JSONResponse:
    try:
        with connect(application_name="lockdrill:health", autocommit=True) as conn:
            conn.execute("SELECT 1").fetchone()
    except Exception as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=503)
    active = store.active()
    vacuum = vacuum_store.active()
    return JSONResponse(
        {
            "ok": True,
            "active_drill_id": active.id if active else None,
            "active_vacuum_id": vacuum.id if vacuum else None,
        }
    )
