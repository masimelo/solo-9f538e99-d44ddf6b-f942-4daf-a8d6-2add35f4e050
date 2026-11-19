(function () {
  "use strict";

  // ---------------------------------------------------------------------------
  // Vacuum / snapshot diagnostic page.
  //
  // Only the initiating page (the one that has the round's page key) sends
  // heartbeats.  Those heartbeats are what keep the database snapshot alive;
  // closing the page or losing the network stops them and the server releases
  // the snapshot within its heartbeat timeout.
  //
  // The heartbeat clock runs in a Web Worker where available: browsers throttle
  // timers in hidden tabs, and a throttled tab must not silently lose the
  // snapshot while the page is still open.
  // ---------------------------------------------------------------------------

  const panel = document.getElementById("vacuum-panel");
  if (!panel) return;

  const roundId = panel.dataset.vacuumId;
  const pageKey = panel.dataset.pageKey || "";
  const isInitiator = panel.dataset.isInitiator === "1";
  const intervalMs = Math.max(
    1000,
    parseFloat(panel.dataset.heartbeatInterval || "5") * 1000
  );
  const timeoutMs = Math.max(
    intervalMs,
    parseFloat(panel.dataset.heartbeatTimeout || "25") * 1000
  );
  const TERMINAL = [
    "done",
    "interrupted",
    "snapshot_lost",
    "measure_failed",
    "error",
    "ended",
  ];

  const phase = panel.dataset.phase;
  let stopped = TERMINAL.includes(phase);
  let lastBeatOk = Date.now();
  let lastBeatCount = null;
  let offline = false;
  let heartbeatTimer = null;
  let pollTimer = null;
  let reloading = false;

  function setText(id, text) {
    const el = document.getElementById(id);
    if (el) el.textContent = text;
  }

  function reloadOnce(delay) {
    if (reloading) return;
    reloading = true;
    stopped = true;
    window.setTimeout(function () {
      window.location.reload();
    }, delay || 400);
  }

  function banner(kind, text) {
    let el = document.getElementById("client-banner");
    if (!el) {
      el = document.createElement("div");
      el.id = "client-banner";
      el.setAttribute("role", "alert");
      panel.prepend(el);
    }
    el.className = "banner " + kind;
    el.textContent = text;
  }

  function remainingSeconds() {
    return Math.max(
      0,
      Math.round((timeoutMs - (Date.now() - lastBeatOk)) / 1000)
    );
  }

  function updateCountdown() {
    const el = document.getElementById("heartbeat-deadline");
    if (!el || !isInitiator || stopped) return;
    const remaining = remainingSeconds();
    el.textContent =
      remaining > 0
        ? "剩余 " + remaining + " 秒（心跳保持中）"
        : "心跳已超时，服务器正在释放快照";
  }

  async function sendHeartbeat() {
    if (stopped) return;
    try {
      const body = new URLSearchParams();
      body.set("key", pageKey);
      const res = await fetch(
        "/api/vacuum/" + encodeURIComponent(roundId) + "/heartbeat",
        {
          method: "POST",
          body: body,
          headers: { Accept: "application/json" },
          cache: "no-store",
        }
      );
      const data = await res.json().catch(function () {
        return {};
      });
      if (res.ok && data.ok) {
        lastBeatOk = Date.now();
        if (offline) {
          offline = false;
          const el = document.getElementById("client-banner");
          if (el) el.remove();
        }
        if (data.vacuum) {
          const count = data.vacuum.heartbeat.count;
          if (count !== lastBeatCount) {
            lastBeatCount = count;
            setText("heartbeat-count", String(count));
          }
          setText("heartbeat-age", String(data.vacuum.heartbeat.age_seconds));
          if (data.vacuum.phase !== phase) reloadOnce();
        }
      } else {
        // The round is no longer running (interrupted / lost / finished):
        // reload so the page shows the phase the server recorded.
        reloadOnce();
      }
    } catch (err) {
      // Network is down: the server sees no heartbeat and releases the
      // snapshot after its timeout.  Keep telling the operator that.
      offline = true;
      banner(
        "banner-warn",
        "与服务器连接中断；若 " +
          remainingSeconds() +
          " 秒内未恢复心跳，数据库中的快照将被释放。"
      );
    }
  }

  async function pollState() {
    if (stopped) return;
    try {
      const res = await fetch(
        "/api/vacuum/state?vacuum_id=" +
          encodeURIComponent(roundId) +
          "&key=" +
          encodeURIComponent(pageKey),
        { headers: { Accept: "application/json" }, cache: "no-store" }
      );
      const data = await res.json().catch(function () {
        return {};
      });
      const snap = data.vacuum;
      if (!snap || snap.phase !== phase) {
        reloadOnce();
        return;
      }
      setText(
        "snap-state",
        snap.snapshot.alive
          ? snap.snapshot.state || "存活"
          : snap.snapshot.released
          ? "已释放（数据库确认）"
          : "已不在数据库"
      );
      setText(
        "current-reading",
        snap.current_reading === null ? "—" : String(snap.current_reading)
      );
    } catch (err) {
      /* transient network error: keep polling */
    }
    if (!stopped) pollTimer = window.setTimeout(pollState, 2000);
  }

  function startHeartbeatClock() {
    const workerSource =
      "let t=null;onmessage=function(e){" +
      "if(e.data==='start'){clearInterval(t);t=setInterval(()=>postMessage('beat')," +
      intervalMs +
      ");}" +
      "else{clearInterval(t);}};";
    try {
      const worker = new Worker(
        URL.createObjectURL(new Blob([workerSource], { type: "text/javascript" }))
      );
      worker.onmessage = sendHeartbeat;
      worker.postMessage("start");
      window.addEventListener("pagehide", function () {
        worker.postMessage("stop");
        worker.terminate();
      });
      return worker;
    } catch (err) {
      // No workers (or blocked): fall back to a page timer.
      return window.setInterval(sendHeartbeat, intervalMs);
    }
  }

  if (isInitiator && !stopped) {
    sendHeartbeat();
    heartbeatTimer = startHeartbeatClock();
    document.addEventListener("visibilitychange", function () {
      if (document.visibilityState === "visible") sendHeartbeat();
    });
  }
  pollTimer = window.setTimeout(pollState, 1500);
  window.setInterval(updateCountdown, 1000);

  window.addEventListener("pagehide", function () {
    if (heartbeatTimer && typeof heartbeatTimer === "number") {
      window.clearInterval(heartbeatTimer);
    }
    if (pollTimer) window.clearTimeout(pollTimer);
    stopped = true;
  });
})();
