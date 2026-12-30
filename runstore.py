"""Run state in the database, so several server instances can share runs.

Server mode only (DATABASE_URL = Turso, or KITE_LOCAL_DB=1). Browser mode keeps everything in memory as before.

Why: on "function" hosts (Enzonic Deploy, Vercel-style) every request can land on a different instance, an
instance can be frozen or killed when idle, and a POST response may be buffered until the request ends.
The run itself still executes on the instance that received POST /api/chat (its "owner"), but every other
instance can now serve its events, approvals, cancel and the history's active_run:

  runs(run_id PK, session_id, status running|done|dead, owner, heartbeat, viewer_at, last_seq, ...)
      one row per run; a partial UNIQUE index allows only one running run per conversation.
  run_events(run_id, seq, kind, event)   every event of the run log, same seq numbers, same JSON text
      the owner writes them in batches (every KITE_RUN_FLUSH_SEC, at once for "message" events and at the
      end); a batch is one INSERT, so readers always see a gap-free prefix of the log.
  run_controls(id, run_id, kind cancel|approve, call_id, allow, remember, result)
      Stop / Allow / Deny pressed on an instance that is not the owner; the owner polls them every
      KITE_RUN_CONTROL_SEC and writes the result back (the requesting instance waits a few seconds for it).

The owner updates runs.heartbeat every KITE_RUN_HEARTBEAT_SEC. A run whose heartbeat is older than
KITE_RUN_STALE_SEC (its instance was killed or frozen) is marked dead by whichever instance notices first:
an error event and stream_end are appended so every client sees the run end. If the owner comes back
afterwards it finds its run dead (its conditional writes stop matching) and cancels it locally.

Ended runs (and their events / controls) are deleted after KITE_RUN_EVENTS_TTL_HOURS (default 24).
Times are epoch seconds from each instance's own clock (heartbeats compare clocks across instances, so the
stale timeout should stay well above any clock skew).
"""
from __future__ import annotations

import json
import os
import threading
import time
import uuid


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        return default


FLUSH_SEC = max(0.05, _env_float("KITE_RUN_FLUSH_SEC", 0.25))
CONTROL_SEC = max(0.1, _env_float("KITE_RUN_CONTROL_SEC", 0.5))
HEARTBEAT_SEC = max(0.2, _env_float("KITE_RUN_HEARTBEAT_SEC", 2.0))
STALE_SEC = max(1.0, _env_float("KITE_RUN_STALE_SEC", 30.0))
POLL_SEC = max(0.05, _env_float("KITE_RUN_POLL_SEC", 0.3))           # readers on other instances
VIEWER_SEC = 5.0                                                       # remote reader -> runs.viewer_at
VIEWER_FRESH_SEC = 15.0                                                # counts as "someone is watching"
ACK_WAIT_SEC = max(0.0, _env_float("KITE_RUN_ACK_WAIT_SEC", 5.0))     # wait for the owner to apply a control
TTL_SEC = _env_float("KITE_RUN_EVENTS_TTL_HOURS", 24.0) * 3600
CLEANUP_SEC = max(10.0, _env_float("KITE_RUN_CLEANUP_SEC", 600.0))
BATCH_ROWS = 100
BATCH_BYTES = 512 * 1024

INSTANCE_ID = f"inst_{uuid.uuid4().hex[:12]}_{os.getpid()}"

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'running',
    owner TEXT NOT NULL DEFAULT '',
    heartbeat REAL NOT NULL DEFAULT 0,
    viewer_at REAL,
    last_seq INTEGER NOT NULL DEFAULT 0,
    started_at REAL NOT NULL DEFAULT 0,
    ended_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_runs_one_running ON runs(session_id) WHERE status = 'running' AND session_id <> '';
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status, ended_at);
CREATE TABLE IF NOT EXISTS run_events (
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL DEFAULT '',
    event TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_run_events_kind ON run_events(run_id, kind, seq);
CREATE TABLE IF NOT EXISTS run_controls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    call_id TEXT NOT NULL DEFAULT '',
    allow INTEGER NOT NULL DEFAULT 0,
    remember INTEGER NOT NULL DEFAULT 0,
    result INTEGER,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_run_controls_run ON run_controls(run_id, id);
"""


def dumps(ev) -> str:
    """Same text as the SSE data line (web._sse)."""
    return json.dumps(ev, ensure_ascii=False, default=str)


class RunConflict(Exception):
    """The conversation already has a running run (on some instance), or the run_id exists."""


def _is_unique_error(exc: Exception) -> bool:
    s = str(exc).lower()
    return "unique" in s or "constraint" in s


def _log(msg: str):
    print(f"[runstore] {msg}", flush=True)


class RunStore:
    def __init__(self, db):
        self.db = db
        for stmt in [s.strip() for s in SCHEMA.split(";") if s.strip()]:
            self.db.execute(stmt)
        self._cleanup_thread: threading.Thread | None = None
        self._lock = threading.Lock()

    # ---------- runs ----------
    def create(self, run_id: str, session_id: str | None):
        now = time.time()
        try:
            self.db.execute("INSERT INTO runs (run_id, session_id, status, owner, heartbeat, started_at) "
                            "VALUES (?,?,?,?,?,?)", (run_id, session_id or "", "running", INSTANCE_ID, now, now))
        except Exception as exc:  # noqa: BLE001
            if _is_unique_error(exc):
                raise RunConflict(str(exc)) from exc
            raise

    def get(self, run_id: str) -> dict | None:
        rows = self.db.query("SELECT * FROM runs WHERE run_id = ?", (run_id,))
        return rows[0] if rows else None

    def exists(self, run_id: str) -> bool:
        return bool(self.db.query("SELECT 1 AS x FROM runs WHERE run_id = ?", (run_id,)))

    def is_stale(self, row: dict, now: float | None = None) -> bool:
        return row["status"] == "running" and (now or time.time()) - float(row["heartbeat"] or 0) > STALE_SEC

    def active_for_session(self, session_id: str) -> dict | None:
        """The running run of a conversation (any instance), or None. Dead (stale) runs are ended here."""
        rows = self.db.query("SELECT * FROM runs WHERE session_id = ? AND status = 'running'", (session_id,))
        for r in rows:
            if self.is_stale(r):
                self.reap(r["run_id"])
                continue
            return r
        return None

    def last_message_seq(self, run_id: str) -> int:
        rows = self.db.query("SELECT MAX(seq) AS m FROM run_events WHERE run_id = ? AND kind = 'message'", (run_id,))
        return int(rows[0]["m"] or 0) if rows else 0

    def heartbeat(self, run_id: str) -> dict | None:
        """Owner: refresh the heartbeat. Returns the row (for viewer_at), or None when the run is no longer
        running in the database (another instance declared it dead)."""
        n = self.db.execute("UPDATE runs SET heartbeat = ? WHERE run_id = ? AND status = 'running'",
                            (time.time(), run_id))
        if not n:
            return None
        return self.get(run_id)

    def touch_viewer(self, run_id: str):
        self.db.execute("UPDATE runs SET viewer_at = ? WHERE run_id = ?", (time.time(), run_id))

    def finish(self, run_id: str, last_seq: int) -> bool:
        n = self.db.execute("UPDATE runs SET status = 'done', last_seq = ?, ended_at = ?, heartbeat = ? "
                            "WHERE run_id = ? AND status = 'running'",
                            (int(last_seq), time.time(), time.time(), run_id))
        return bool(n)

    def reap(self, run_id: str, reason: str | None = None) -> bool:
        """End a run whose owner stopped heartbeating: status dead + an error event + stream_end.
        Safe to call from any instance, any number of times."""
        now = time.time()
        self.db.execute("UPDATE runs SET status = 'dead', ended_at = ? "
                        "WHERE run_id = ? AND status = 'running' AND heartbeat < ?", (now, run_id, now - STALE_SEC))
        row = self.get(run_id)
        if not row or row["status"] != "dead" or int(row["last_seq"] or 0) > 0:
            return bool(row and row["status"] == "dead")
        # after status = dead the owner's conditional inserts no longer match, so MAX(seq) is final
        m = self.db.query("SELECT MAX(seq) AS m FROM run_events WHERE run_id = ?", (run_id,))
        last = int((m[0]["m"] if m else 0) or 0)
        start = self.db.query("SELECT event FROM run_events WHERE run_id = ? AND seq = 1", (run_id,))
        sid = row.get("session_id") or ""
        if start:
            try:
                sid = json.loads(start[0]["event"]).get("session_id") or sid
            except (ValueError, AttributeError):
                pass
        err = {"type": "error", "run_id": run_id,
               "error": reason or (f"The server instance running this task stopped responding "
                                   f"(no heartbeat for over {int(STALE_SEC)} s); the task was ended.")}
        end = {"type": "stream_end", "session_id": sid, "run_id": run_id}
        self.db.execute("INSERT OR IGNORE INTO run_events (run_id, seq, kind, event, created_at) "
                        "VALUES (?,?,?,?,?), (?,?,?,?,?)",
                        (run_id, last + 1, "error", dumps(err), now, run_id, last + 2, "stream_end", dumps(end), now))
        m = self.db.query("SELECT MAX(seq) AS m FROM run_events WHERE run_id = ?", (run_id,))
        self.db.execute("UPDATE runs SET last_seq = ? WHERE run_id = ? AND last_seq = 0",
                        (int(m[0]["m"] or 0), run_id))
        _log(f"run {run_id} marked dead (owner {row.get('owner')} stopped heartbeating)")
        return True

    # ---------- events ----------
    def insert_events(self, run_id: str, items: list[tuple[int, str, str]]) -> int:
        """items = [(seq, kind, json text)]; one statement, only while the run is still 'running'."""
        if not items:
            return 0
        now = time.time()
        vals = ",".join(["(?,?,?)"] * len(items))
        params: list = [run_id, now]
        for seq, kind, text in items:
            params += [int(seq), kind, text]
        params.append(run_id)
        return self.db.execute(
            "INSERT OR IGNORE INTO run_events (run_id, created_at, seq, kind, event) "
            f"SELECT ?, ?, v.column1, v.column2, v.column3 FROM (VALUES {vals}) AS v "
            "WHERE EXISTS (SELECT 1 FROM runs WHERE run_id = ? AND status = 'running')", params)

    def max_seq(self, run_id: str) -> int:
        rows = self.db.query("SELECT MAX(seq) AS m FROM run_events WHERE run_id = ?", (run_id,))
        return int(rows[0]["m"] or 0) if rows else 0

    def events_after(self, run_id: str, after: int, limit: int = 500) -> list[tuple[int, str]]:
        rows = self.db.query("SELECT seq, event FROM run_events WHERE run_id = ? AND seq > ? ORDER BY seq LIMIT ?",
                             (run_id, int(after), int(limit)))
        out, want = [], int(after) + 1
        for r in rows:          # defensive: stop at a gap (cannot happen with batch inserts, never skip one)
            if int(r["seq"]) != want:
                break
            out.append((want, r["event"]))
            want += 1
        return out

    # ---------- controls ----------
    def add_control(self, run_id: str, kind: str, call_id: str = "", allow: bool = False,
                    remember: bool = False) -> int:
        self.db.execute("INSERT INTO run_controls (run_id, kind, call_id, allow, remember, created_at) "
                        "VALUES (?,?,?,?,?,?)", (run_id, kind, call_id, int(bool(allow)), int(bool(remember)),
                                                 time.time()))
        rows = self.db.query("SELECT MAX(id) AS id FROM run_controls WHERE run_id = ? AND kind = ? AND call_id = ?",
                             (run_id, kind, call_id))
        return int(rows[0]["id"] or 0)

    def wait_control(self, cid: int, timeout: float) -> int | None:
        """Wait for the owner to apply a control: 1 = applied, 0 = refused, None = no answer in time."""
        deadline = time.time() + timeout
        while True:
            rows = self.db.query("SELECT result FROM run_controls WHERE id = ?", (cid,))
            if rows and rows[0]["result"] is not None:
                return int(rows[0]["result"])
            if time.time() >= deadline:
                return None
            time.sleep(0.15)

    def controls_after(self, run_id: str, after_id: int) -> list[dict]:
        return self.db.query("SELECT * FROM run_controls WHERE run_id = ? AND id > ? ORDER BY id",
                             (run_id, int(after_id)))

    def set_control_result(self, cid: int, ok: bool):
        self.db.execute("UPDATE run_controls SET result = ? WHERE id = ?", (int(bool(ok)), int(cid)))

    # ---------- cleanup ----------
    def cleanup(self, now: float | None = None) -> dict:
        now = now or time.time()
        reaped = 0
        for r in self.db.query("SELECT run_id FROM runs WHERE status = 'running' AND heartbeat < ?",
                               (now - STALE_SEC,)):
            if self.reap(r["run_id"]):
                reaped += 1
        # a dead run whose reaping was interrupted (last_seq still 0)
        for r in self.db.query("SELECT run_id FROM runs WHERE status = 'dead' AND last_seq = 0"):
            self.reap(r["run_id"])
        old = now - TTL_SEC
        sub = "SELECT run_id FROM runs WHERE status <> 'running' AND ended_at < ?"
        ev = self.db.execute(f"DELETE FROM run_events WHERE run_id IN ({sub})", (old,))
        self.db.execute(f"DELETE FROM run_controls WHERE run_id IN ({sub})", (old,))
        self.db.execute("DELETE FROM run_controls WHERE created_at < ? AND run_id NOT IN (SELECT run_id FROM runs)",
                        (old,))
        rn = self.db.execute("DELETE FROM runs WHERE status <> 'running' AND ended_at < ?", (old,))
        return {"reaped": reaped, "events_deleted": ev, "runs_deleted": rn}

    def start_cleanup(self):
        with self._lock:
            if self._cleanup_thread is not None:
                return
            self._cleanup_thread = threading.Thread(target=self._cleanup_loop, daemon=True, name="kite-run-cleanup")
        self._cleanup_thread.start()

    def _cleanup_loop(self):
        while True:
            try:
                self.cleanup()
            except Exception as exc:  # noqa: BLE001
                _log(f"cleanup failed: {type(exc).__name__}: {exc}")
            time.sleep(CLEANUP_SEC)


class RunPersister:
    """Owner side of one run: mirrors its RunLog into run_events, heartbeats, applies remote controls."""

    def __init__(self, store: RunStore, log, cancel, session_id: str | None = None):
        self.store = store
        self.log = log
        self.run_id = log.run_id
        self.cancel = cancel
        self.session_id = session_id
        self.gate = None
        self.persisted = 0
        self.lost = False                     # another instance declared this run dead
        self._flush_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_control = 0
        self._err_at = 0.0
        self._next_ctl = self._next_hb = 0.0

    def create(self):
        """Insert the runs row and the events so far (run_started). Raises RunConflict."""
        self.store.create(self.run_id, self.session_id)
        try:
            self.flush(raise_errors=True)
        except Exception:
            try:
                self.store.db.execute("DELETE FROM runs WHERE run_id = ?", (self.run_id,))
            except Exception:  # noqa: BLE001
                pass
            raise
        self.log.add_sink(self._on_append)

    def start(self):
        self._thread = threading.Thread(target=self._loop, daemon=True, name=f"kite-persist-{self.run_id}")
        self._thread.start()

    def _on_append(self, seq: int, ev):
        if isinstance(ev, dict) and ev.get("type") == "message":
            # message events go out at once: history may already hold this message, and
            # active_run.resume_after (max message seq in run_events) must not lag behind it
            self.flush()

    def flush(self, raise_errors: bool = False) -> bool:
        if self.lost:
            return False
        with self._flush_lock:
            items, _ = self.log.since(self.persisted)
            if not items:
                return True
            batch, size = [], 0
            try:
                for seq, ev in items:
                    text = dumps(ev)
                    kind = str(ev.get("type") or "") if isinstance(ev, dict) else ""
                    batch.append((seq, kind, text))
                    size += len(text)
                    if len(batch) >= BATCH_ROWS or size >= BATCH_BYTES:
                        self._write(batch)
                        batch, size = [], 0
                if batch:
                    self._write(batch)
                return not self.lost
            except Exception as exc:  # noqa: BLE001
                if raise_errors:
                    raise
                if time.time() - self._err_at > 10:
                    self._err_at = time.time()
                    _log(f"run {self.run_id}: saving events failed (will retry): {type(exc).__name__}: {exc}")
                return False

    def _write(self, batch):
        n = self.store.insert_events(self.run_id, batch)
        if n == 0:
            row = self.store.get(self.run_id)
            if not row or row["status"] != "running":
                self._lost()
                return
            # already there (an earlier attempt succeeded but its response was lost)
            if self.store.max_seq(self.run_id) < batch[-1][0]:
                raise RuntimeError("events were not saved")
        self.persisted = batch[-1][0]

    def _lost(self):
        if not self.lost:
            self.lost = True
            _log(f"run {self.run_id}: another instance ended this run (heartbeat timeout); stopping it here")
            self.cancel.cancel()

    def _loop(self):
        self._next_ctl = self._next_hb = time.time()
        # one pass every FLUSH_SEC: everything appended within one interval is written as one batch
        while not self._stop.wait(FLUSH_SEC):
            if not self._tick():
                break

    def _tick(self) -> bool:
        """One pass of the loop: flush, heartbeat, remote controls. False = stop the loop."""
        self.flush()
        now = time.time()
        try:
            if now >= self._next_hb:
                self._next_hb = now + HEARTBEAT_SEC
                row = self.store.heartbeat(self.run_id)
                if row is None:
                    # not running any more: either finish() just marked it done (this pass raced with it),
                    # or another instance declared it dead
                    if not self._stop.is_set():
                        self._lost()
                    return False
                self.log.remote_viewer_at = row.get("viewer_at")
            if now >= self._next_ctl:
                self._next_ctl = now + CONTROL_SEC
                self.apply_controls()
        except Exception as exc:  # noqa: BLE001
            if time.time() - self._err_at > 10:
                self._err_at = time.time()
                _log(f"run {self.run_id}: heartbeat/control poll failed: {type(exc).__name__}: {exc}")
        return True

    def apply_controls(self):
        for c in self.store.controls_after(self.run_id, self._last_control):
            self._last_control = max(self._last_control, int(c["id"]))
            if c["result"] is not None:
                continue
            ok = False
            if c["kind"] == "cancel":
                ok = not self.log.done
                self.cancel.cancel()
            elif c["kind"] == "approve" and self.gate is not None:
                ok = self.gate.resolve(c["call_id"], bool(c["allow"]), bool(c["remember"]))
            self.store.set_control_result(int(c["id"]), ok)

    def finish(self):
        """After the run log is finished: write every remaining event, then mark the run done."""
        self._stop.set()
        delay = 0.2
        for attempt in range(8):
            if self.lost:
                break
            if self.flush() and self.persisted >= self.log.last_seq:
                try:
                    if not self.store.finish(self.run_id, self.persisted):
                        row = self.store.get(self.run_id)
                        if row and row["status"] == "done":
                            return            # an earlier attempt succeeded (its response was lost)
                        self._lost()          # declared dead by another instance meanwhile
                        return
                    # answer controls that arrived too late (so the caller does not wait for nothing)
                    for c in self.store.controls_after(self.run_id, self._last_control):
                        if c["result"] is None:
                            self.store.set_control_result(int(c["id"]), False)
                    return
                except Exception as exc:  # noqa: BLE001
                    _log(f"run {self.run_id}: marking the run finished failed: {type(exc).__name__}: {exc}")
            time.sleep(delay)
            delay = min(delay * 2, 3.0)
        if not self.lost:
            _log(f"run {self.run_id}: could not save the end of the run; other instances will end it "
                 f"after the heartbeat timeout ({int(STALE_SEC)} s)")
