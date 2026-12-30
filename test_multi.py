"""Several server instances on one database (function hosts: Enzonic Deploy and similar).

No keys, no external services. Starts real server processes the way a function host does
(`uvicorn main:app` from a read-only app directory, DATA_DIR unset) and checks that any instance can serve
any request of a run that executes on another instance:

  1. main.py imports from a read-only app dir with DATA_DIR unset (local SQLite file and sqld / Turso mode)
  2. two instances A and B on the same database, for both KITE_LOCAL_DB=1 (shared SQLite file) and
     sqld (Turso HTTP protocol, set KITE_TEST_SQLD=/path/to/sqld; skipped otherwise):
     - chat POST on A, GET /api/runs/{id}/events on B (SSE and format=json): every event, in order,
       no gaps / duplicates, byte-identical to A's own stream; resume with after=k
     - history on B shows active_run while the run is on A; busy check on B returns 409
     - approval sent to B unblocks the run on A; cancel sent to B stops it
     - SIGKILL of A mid-run: B ends the run with an error event after the heartbeat timeout
     - SIGSTOP (frozen) A: B ends the run; A, when resumed, stops the run and adds nothing more
     - shell_output on an unknown shell explains that background shells are per run / per instance
  3. RunStore unit tests: cleanup of old runs, dead-run reaping is idempotent
  4. (sqld) three instances importing main at the same moment on a fresh database (seeding race)

Run: python test_multi.py
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
os.environ["NO_PROXY"] = os.environ["no_proxy"] = "127.0.0.1,localhost"
for k in ("DATABASE_URL", "TURSO_AUTH_TOKEN", "KITE_PASSWORD", "KITE_LOCAL_DB", "DATA_DIR", "LIBSQL_PATH"):
    os.environ.pop(k, None)
TMP = tempfile.mkdtemp(prefix="kitemulti_")

import httpx  # noqa: E402

fails = []
passes = [0]
STALE = 4.0


def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + (("  -> " + str(extra)[:700]) if extra and not cond else ""), flush=True)
    if cond:
        passes[0] += 1
    else:
        fails.append(name)


def section(t):
    print(f"\n===== {t} =====", flush=True)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


# ---------------------------------------------------------------- fake LLM + read-only app copy
import fake_llm  # noqa: E402
import uvicorn  # noqa: E402

LLM_PORT = free_port()
_srv = uvicorn.Server(uvicorn.Config(fake_llm.app, host="127.0.0.1", port=LLM_PORT, log_level="warning"))
threading.Thread(target=_srv.run, daemon=True).start()
while not _srv.started:
    time.sleep(0.05)
LLM = f"http://127.0.0.1:{LLM_PORT}/v1"

APP_RO = os.path.join(TMP, "app_ro")
shutil.copytree(ROOT, APP_RO, ignore=shutil.ignore_patterns(".git", "data", "__pycache__", "*.db", "test_*.py"))
for dp, dns, fns in os.walk(APP_RO):
    for n in dns + fns:
        os.chmod(os.path.join(dp, n), 0o555 if n in dns or n.endswith(".py") else 0o444)
os.chmod(APP_RO, 0o555)
check("app copy is read-only", not os.access(APP_RO, os.W_OK))
PROCS = []


def base_env(name, extra):
    tmpd = os.path.join(TMP, f"tmpdir_{name}_{len(PROCS)}")
    os.makedirs(tmpd)
    env = {k: v for k, v in os.environ.items() if k not in ("DATA_DIR", "LIBSQL_PATH", "KITE_CACHE_DIR", "DATABASE_URL",
                                                             "TURSO_AUTH_TOKEN", "KITE_LOCAL_DB")}
    env.update({"HOST": "127.0.0.1", "KITE_PASSWORD": "pw", "TMPDIR": tmpd, "PYTHONDONTWRITEBYTECODE": "1",
                "PYTHONUNBUFFERED": "1", "KITE_LLM_RETRY_DELAY": "0.01",
                "KITE_RUN_STALE_SEC": str(STALE), "KITE_RUN_HEARTBEAT_SEC": "0.5"})
    env.update(extra or {})
    return env, tmpd


def start(name, extra):
    """Like a function host: `uvicorn main:app`, cwd = read-only app dir, DATA_DIR unset."""
    port = free_port()
    env, tmpd = base_env(name, extra)
    log = open(os.path.join(TMP, f"server_{name}_{len(PROCS)}.log"), "w")
    p = subprocess.Popen([sys.executable, "-m", "uvicorn", "main:app", "--host", "127.0.0.1", "--port", str(port),
                          "--log-level", "warning"], cwd=APP_RO, env=env, stdout=log, stderr=subprocess.STDOUT)
    PROCS.append(p)
    base = f"http://127.0.0.1:{port}"
    ok = False
    for _ in range(300):
        if p.poll() is not None:
            break
        try:
            if httpx.get(base + "/api/health", timeout=1, trust_env=False).status_code == 200:
                ok = True
                break
        except httpx.HTTPError:
            time.sleep(0.1)
    c = httpx.Client(base_url=base, headers={"Authorization": "Bearer pw"}, timeout=60, trust_env=False)
    return p, c, ok, log.name


def stop(p):
    if p.poll() is None:
        try:
            p.send_signal(signal.SIGCONT)
        except OSError:
            pass
        p.terminate()
        try:
            p.wait(10)
        except subprocess.TimeoutExpired:
            p.kill()


def parse_sse(text):
    """[(seq, data text)] of every event (comments / keepalives skipped)."""
    out = []
    for block in text.split("\n\n"):
        seq, data = None, []
        for ln in block.split("\n"):
            if ln.startswith("id:"):
                seq = int(ln[3:].strip())
            elif ln.startswith("data:"):
                data.append(ln[5:].strip())
        if data:
            out.append((seq, "\n".join(data)))
    return out


def new_rid():
    return "run_" + uuid.uuid4().hex[:16]


def post_chat(c, msg, rid, sid=None, mode="root", box=None):
    body = {"agent_id": "builtin", "message": msg, "permission_mode": mode, "run_id": rid}
    if sid:
        body["session_id"] = sid
    buf = ""
    status = None
    try:
        with c.stream("POST", "/api/chat", json=body, timeout=120) as r:
            status = r.status_code
            for chunk in r.iter_text():
                buf += chunk
    except httpx.HTTPError as exc:
        buf += f"\n\n<<{type(exc).__name__}>>"
    if box is not None:
        box["status"], box["events"], box["raw"] = status, parse_sse(buf), buf
    return status, parse_sse(buf)


def post_bg(c, msg, rid, sid=None, mode="root"):
    box = {}
    th = threading.Thread(target=post_chat, args=(c, msg, rid, sid, mode, box), daemon=True)
    th.start()
    return th, box


def get_events(c, rid, after=0, timeout=60):
    """GET SSE on (possibly) another instance; retries 404 until the run exists."""
    t0 = time.time()
    while time.time() - t0 < 15:
        buf = ""
        with c.stream("GET", f"/api/runs/{rid}/events?after={after}", timeout=timeout) as r:
            if r.status_code == 404:
                time.sleep(0.05)
                continue
            for chunk in r.iter_text():
                buf += chunk
        return parse_sse(buf)
    return None


def get_events_json(c, rid, after=0):
    out, cur = [], after
    t0 = time.time()
    while time.time() - t0 < 60:
        r = c.get(f"/api/runs/{rid}/events", params={"after": cur, "format": "json", "wait": 5})
        if r.status_code == 404:
            time.sleep(0.05)
            continue
        d = r.json()
        for e in d["events"]:
            out.append((e["seq"], e["event"]))
        cur = d["next"]
        if d["done"]:
            return out
    return None


def types(evs):
    return [json.loads(t)["type"] if isinstance(t, str) else t["type"] for _, t in evs]


def wait_for(fn, timeout=10.0, step=0.1):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = fn()
        if v:
            return v
        time.sleep(step)
    return None


def scenario(label, extra):
    section(f"two instances on one database: {label}")
    pA, A, okA, logA = start(f"{label}-A", extra)
    pB, B, okB, logB = start(f"{label}-B", extra)
    check(f"[{label}] both instances start via uvicorn main:app from a read-only dir, DATA_DIR unset", okA and okB,
          open(logA).read()[-1500:] + open(logB).read()[-1500:])
    if not (okA and okB):
        return
    pr = A.post("/api/providers", json={"name": "fake", "base_url": LLM, "api_key": "x"}).json()["provider"]
    A.put("/api/default", json={"provider_id": pr["id"], "model": "gpt-4o"})
    check(f"[{label}] provider made on A is the default on B", B.get("/api/default").json().get("model") == "gpt-4o",
          B.get("/api/default").text)

    # ---- events on B, byte-identical to A's stream
    rid = new_rid()
    th, box = post_bg(A, "[[chunky]] multi", rid)
    evB = get_events(B, rid)
    th.join(60)
    evA = box.get("events") or []
    seqs = [q for q, _ in evB or []]
    check(f"[{label}] B streams the run from A: seq 1..N, no gaps / duplicates",
          bool(evB) and seqs == list(range(1, len(seqs) + 1)), seqs[:80])
    check(f"[{label}] B's events are identical to A's POST stream (same seq, same JSON text)",
          evB == evA and len(evA) > 30, (len(evA), len(evB or []), [x for x in zip(evA, evB or []) if x[0] != x[1]][:2]))
    check(f"[{label}] run ends with stream_end on B; deltas present",
          bool(evB) and types(evB)[-1] == "stream_end" and types(evB).count("delta") >= 20, types(evB or [])[-5:])
    evAfinal = get_events(A, rid)
    check(f"[{label}] final DB state equals A's in-memory log", evAfinal == evB, (len(evAfinal or []), len(evB or [])))
    k = 7
    evK = get_events(B, rid, after=k)
    check(f"[{label}] resume on B with after={k} gives exactly the rest", evK == evB[k:], (len(evK or []), len(evB) - k))
    js = get_events_json(B, rid)
    check(f"[{label}] format=json long-poll on B: same events, done=true",
          js is not None and [(q, json.dumps(e, ensure_ascii=False, default=str)) for q, e in js] == evB,
          (len(js or []),))
    js2 = []
    th, box = post_bg(A, "[[chunky]] json while running", rid2 := new_rid())
    js2 = get_events_json(B, rid2)
    th.join(60)
    check(f"[{label}] format=json long-poll on B while the run is live: identical to A's stream",
          js2 is not None and [(q, json.dumps(e, ensure_ascii=False, default=str)) for q, e in js2] == box.get("events"),
          (len(js2 or []), len(box.get("events") or [])))
    sid = json.loads(evB[0][1])["session_id"]

    # ---- history / busy check on B while the run is on A
    rid = new_rid()
    th, box = post_bg(A, "[[slow]] history", rid, sid=sid)
    act = wait_for(lambda: (B.get(f"/api/sessions/{sid}/history").json().get("active_run") or None), 10)
    check(f"[{label}] history on B shows the active run from A", bool(act) and act["run_id"] == rid, act)
    msgs_n = len(B.get(f"/api/sessions/{sid}/history").json()["messages"])
    r = B.post("/api/chat", json={"agent_id": "builtin", "message": "x", "session_id": sid, "permission_mode": "root"})
    check(f"[{label}] B refuses a second run in the same conversation (409)", r.status_code == 409, r.text[:200])
    r = B.post("/api/chat", json={"agent_id": "builtin", "message": "x", "permission_mode": "root", "run_id": rid})
    check(f"[{label}] B refuses a run_id that is running on A (409)", r.status_code == 409, r.text[:200])
    # reattach like the UI does: history.active_run + events after resume_after
    evR = get_events(B, rid, after=act["resume_after"])
    th.join(60)
    full = box.get("events") or []
    check(f"[{label}] reattach on B from resume_after gets the rest of A's stream",
          bool(evR) and evR == full[act["resume_after"]:], (act, len(evR or []), len(full)))
    h = B.get(f"/api/sessions/{sid}/history").json()
    check(f"[{label}] history on B after the run: no active_run, messages saved",
          h["active_run"] is None and len(h["messages"]) > msgs_n, (h["active_run"], len(h["messages"]), msgs_n))

    # ---- approval sent to B unblocks the run on A
    for c in (A,):
        c.post("/api/files/mkdir", json={"path": "projects/zz"})
    B.post("/api/files/upload", files=[("files", ("f.txt", b"1", "text/plain"))], data={"dir": "projects/zz"})
    for allow in (True, False):
        rid = new_rid()
        th, box = post_bg(A, '[[tool:delete_file {"path": "/projects/zz", "recursive": true}]]', rid, mode="smart")
        req = None
        t0 = time.time()
        while time.time() - t0 < 15 and req is None:
            r = B.get(f"/api/runs/{rid}/events", params={"after": 0, "format": "json", "wait": 2})
            if r.status_code == 200:
                for e in r.json()["events"]:
                    if e["event"]["type"] == "approval_request":
                        req = e["event"]
            else:
                time.sleep(0.05)
        check(f"[{label}] approval_request from A is visible on B", req is not None)
        if req is None:
            th.join(30)
            continue
        t1 = time.time()
        r = B.post(f"/api/runs/{rid}/approve", json={"call_id": req["call_id"], "allow": allow})
        dt = time.time() - t1
        check(f"[{label}] approve on B (allow={allow}): 200 and the owner applied it within ~1 s",
              r.status_code == 200 and r.json().get("ok") and not r.json().get("queued") and dt < 2.0, (r.status_code, r.text[:200], round(dt, 2)))
        r2 = B.post(f"/api/runs/{rid}/approve", json={"call_id": req["call_id"], "allow": allow})
        check(f"[{label}] approving the same call again on B: 409 (or 404 once finished)",
              r2.status_code in (404, 409), (r2.status_code, r2.text[:200]))
        th.join(30)
        evs = box.get("events") or []
        res = [json.loads(t) for _, t in evs if json.loads(t)["type"] == "approval_result"]
        tr = [json.loads(t) for _, t in evs if json.loads(t)["type"] == "tool_result"]
        check(f"[{label}] run on A continued with the decision from B (allow={allow})",
              res and res[0]["allow"] is allow and tr and types(evs)[-1] == "stream_end"
              and (("denied" in json.dumps(tr)) != allow), (res, json.dumps(tr)[:300]))
        exists = B.get("/api/files/projects/zz/f.txt").status_code == 200
        check(f"[{label}] folder {'deleted' if allow else 'kept'} accordingly", exists is (not allow))
        if not allow:
            pass
        else:
            B.post("/api/files/mkdir", json={"path": "projects/zz"})
            B.post("/api/files/upload", files=[("files", ("f.txt", b"1", "text/plain"))], data={"dir": "projects/zz"})
    r = B.post(f"/api/runs/{new_rid()}/approve", json={"call_id": "x", "allow": True})
    check(f"[{label}] approve on B for an unknown run: 404", r.status_code == 404, r.status_code)

    # ---- cancel sent to B stops the run on A
    rid = new_rid()
    th, box = post_bg(A, "[[slow]] cancel me", rid)
    wait_for(lambda: B.get(f"/api/runs/{rid}/events", params={"format": "json", "wait": 0}).status_code == 200, 10, 0.05)
    time.sleep(1.0)
    t1 = time.time()
    r = B.post(f"/api/runs/{rid}/cancel")
    dt_ack = time.time() - t1
    th.join(15)
    dt_end = time.time() - t1
    evs = box.get("events") or []
    check(f"[{label}] cancel on B: ok, acknowledged by A within ~1 s", r.status_code == 200 and r.json().get("ok")
          and not r.json().get("queued") and dt_ack < 2.0, (r.text, round(dt_ack, 2)))
    check(f"[{label}] run on A stopped quickly (POST ended < 3 s after cancel) and ended with stream_end",
          not th.is_alive() and dt_end < 3.0 and evs and types(evs)[-1] == "stream_end"
          and types(evs).count("delta") < 190, (round(dt_end, 2), types(evs)[-4:], types(evs).count("delta")))
    evB = get_events(B, rid)
    check(f"[{label}] B's copy of the cancelled run equals A's", evB == evs, (len(evB or []), len(evs)))
    r = B.post(f"/api/runs/{rid}/cancel")
    check(f"[{label}] cancel on B after the run ended: ok=false", r.status_code == 200 and r.json()["ok"] is False, r.text)

    # ---- shell_output on a shell that is not here
    st, evs = post_chat(B, '[[tool:shell_output {"shell_id": "bash_deadbeef"}]]', new_rid())
    tr = json.dumps([json.loads(t) for _, t in evs if json.loads(t)["type"] == "tool_result"], ensure_ascii=False)
    check(f"[{label}] shell_output for an unknown shell explains per-run / per-instance shells",
          "instance" in tr and "belong to the run" in tr, tr[:400])

    # ---- A killed mid-run: B ends it after the heartbeat timeout
    rid = new_rid()
    th, box = post_bg(A, "[[slow]] kill me", rid, sid=sid)
    wait_for(lambda: B.get(f"/api/runs/{rid}/events", params={"format": "json", "wait": 0}).status_code == 200, 10, 0.05)
    time.sleep(1.0)
    res = {}

    def reader():
        res["evs"] = get_events(B, rid, timeout=60)
        res["t"] = time.time()
    rt = threading.Thread(target=reader, daemon=True)
    rt.start()
    time.sleep(0.5)
    t_kill = time.time()
    pA.kill()
    pA.wait(10)
    rt.join(STALE + 20)
    evs = res.get("evs") or []
    tys = types(evs)
    seqs = [q for q, _ in evs]
    took = res.get("t", 0) - t_kill
    check(f"[{label}] A killed: B's stream ends with error + stream_end after the timeout ({STALE:.0f} s)",
          tys[-2:] == ["error", "stream_end"] and "stopped responding" in evs[-2][1] and STALE - 1 <= took <= STALE + 8,
          (tys[-4:], round(took, 2)))
    check(f"[{label}] A killed: B's events stay gap-free", seqs == list(range(1, len(seqs) + 1)), seqs[-5:])
    h = B.get(f"/api/sessions/{sid}/history").json()
    check(f"[{label}] A killed: history on B has no active_run", h["active_run"] is None, h["active_run"])
    st, evs2 = post_chat(B, "after the crash", new_rid(), sid=sid)
    check(f"[{label}] A killed: the conversation accepts a new run on B", st == 200 and types(evs2)[-1] == "stream_end",
          (st, types(evs2)[-3:]))

    # ---- A frozen (SIGSTOP): B ends the run; A, resumed, stops it and adds nothing
    pA, A, okA, logA = start(f"{label}-A2", extra)
    check(f"[{label}] A restarted", okA)
    rid = new_rid()
    th, box = post_bg(A, "[[slow]] freeze me", rid, sid=sid)
    wait_for(lambda: B.get(f"/api/runs/{rid}/events", params={"format": "json", "wait": 0}).status_code == 200, 10, 0.05)
    time.sleep(1.0)
    os.kill(pA.pid, signal.SIGSTOP)
    t_stop = time.time()
    evs = get_events(B, rid, timeout=60) or []
    took = time.time() - t_stop
    check(f"[{label}] A frozen: B ends the run with an error after the timeout",
          types(evs)[-2:] == ["error", "stream_end"] and took <= STALE + 8, (types(evs)[-3:], round(took, 2)))
    n_dead = len(evs)
    os.kill(pA.pid, signal.SIGCONT)
    th.join(20)
    time.sleep(1.5)
    evs_after = get_events(B, rid) or []
    tysA = types(box.get("events") or [])
    check(f"[{label}] A resumed: its run stopped (POST ended) and nothing was added after the dead marker",
          not th.is_alive() and len(evs_after) == n_dead and evs_after == evs, (th.is_alive(), len(evs_after), n_dead))
    check(f"[{label}] A resumed: its own stream ended too", bool(tysA) and tysA[-1] == "stream_end", tysA[-3:])
    alog = open(logA).read()
    check(f"[{label}] A logs that another instance ended the run", "another instance ended this run" in alog, alog[-600:])
    for p in (pA, pB):
        stop(p)


# ================================================================ 1. main.py import
section("main.py import from a read-only app dir, DATA_DIR unset")
env, _ = base_env("imp", {"KITE_LOCAL_DB": "1", "LIBSQL_PATH": os.path.join(TMP, "imp.db")})
r = subprocess.run([sys.executable, "-c", "import main, web; print('OK', main.app is web.app, web.MODE, "
                    "web.RSTORE is not None)"], cwd=APP_RO, env=env, capture_output=True, text=True, timeout=60)
check("import main (KITE_LOCAL_DB=1): app is web.app, server mode, shared run state on by default",
      r.returncode == 0 and "OK True server True" in r.stdout, r.stdout[-500:] + r.stderr[-1500:])
r = subprocess.run([sys.executable, "-c", "import ast,sys; t=ast.parse(open('main.py').read()); "
                    "print(any(isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') == 'app' and "
                    "isinstance(n.value, ast.Call) and getattr(n.value.func, 'id', '') == 'FastAPI' for n in t.body))"],
                   cwd=APP_RO, env=env, capture_output=True, text=True, timeout=30)
check("main.py has a top-level `app = FastAPI(...)` (what the host's detector looks for)", r.stdout.strip() == "True",
      r.stdout + r.stderr)
env2, _ = base_env("imp2", {"KITE_LOCAL_DB": "1", "LIBSQL_PATH": os.path.join(TMP, "imp2.db"), "KITE_RUN_STATE_DB": "0"})
r = subprocess.run([sys.executable, "-c", "import main, web; print('OK', web.RSTORE is None)"], cwd=APP_RO, env=env2,
                   capture_output=True, text=True, timeout=60)
check("KITE_RUN_STATE_DB=0 keeps runs in memory only", r.returncode == 0 and "OK True" in r.stdout, r.stderr[-800:])
env3, _ = base_env("imp3", {"KITE_LOCAL_DB": "1", "LIBSQL_PATH": os.path.join(TMP, "imp3.db")})
r = subprocess.run([sys.executable, "-c", "import web; print('OK', web.RSTORE is None)"], cwd=APP_RO, env=env3,
                   capture_output=True, text=True, timeout=60)
check("import web directly (python web.py path): run state stays in memory as before",
      r.returncode == 0 and "OK True" in r.stdout, r.stdout + r.stderr[-800:])

# ================================================================ 3. RunStore unit tests
section("RunStore: cleanup and reaping")
os.environ["LIBSQL_PATH"] = os.path.join(TMP, "unit.db")
import db as db_mod  # noqa: E402
import runstore  # noqa: E402
from runctl import CancelToken, RunLog  # noqa: E402

udb = db_mod.DB()
os.environ.pop("LIBSQL_PATH", None)
st = runstore.RunStore(udb)
now = time.time()
for i, (status, ended) in enumerate([("done", now - 3 * 86400), ("dead", now - 2 * 86400), ("done", now - 60)]):
    rid = f"run_{i:016x}"
    udb.execute("INSERT INTO runs (run_id, session_id, status, owner, heartbeat, last_seq, started_at, ended_at) "
                "VALUES (?,?,?,?,?,?,?,?)", (rid, f"se_{i}", status, "x", ended, 1, ended, ended))
    udb.execute("INSERT INTO run_events (run_id, seq, kind, event, created_at) VALUES (?,?,?,?,?)",
                (rid, 1, "run_started", "{}", ended))
    udb.execute("INSERT INTO run_controls (run_id, kind, created_at) VALUES (?,?,?)", (rid, "cancel", ended))
out = st.cleanup()
left = [r["run_id"] for r in udb.query("SELECT run_id FROM runs ORDER BY run_id")]
check("cleanup deletes runs / events / controls ended more than 24 h ago, keeps recent ones",
      left == ["run_0000000000000002"] and udb.query("SELECT COUNT(*) AS n FROM run_events")[0]["n"] == 1
      and udb.query("SELECT COUNT(*) AS n FROM run_controls")[0]["n"] == 1, (out, left))
# stale running run: reaped once, idempotent, conditional insert blocked afterwards
lg = RunLog("run_aaaaaaaaaaaaaaaa", "se_x")
lg.append({"type": "run_started", "run_id": lg.run_id, "session_id": "se_x"})
per = runstore.RunPersister(st, lg, CancelToken(), "se_x")
per.create()
lg.append({"type": "delta", "text": "a"})
per.flush()
udb.execute("UPDATE runs SET heartbeat = ? WHERE run_id = ?", (now - 100, lg.run_id))
check("active_for_session ends a stale run and returns None", st.active_for_session("se_x") is None)
check("reap again is a no-op (still dead, same events)", st.reap(lg.run_id) is True and st.max_seq(lg.run_id) == 4)
evs = st.events_after(lg.run_id, 0)
check("dead run: run_started, delta, error, stream_end with seq 1..4",
      [json.loads(t)["type"] for _, t in evs] == ["run_started", "delta", "error", "stream_end"]
      and [q for q, _ in evs] == [1, 2, 3, 4] and st.get(lg.run_id)["last_seq"] == 4, evs)
lg.append({"type": "delta", "text": "late"})
check("the old owner's later writes are refused and it cancels its run",
      per.flush() is False and per.lost and per.cancel.is_set() and st.max_seq(lg.run_id) == 4)
lg2 = RunLog("run_bbbbbbbbbbbbbbbb", "se_x")
lg2.append({"type": "run_started"})
p2 = runstore.RunPersister(st, lg2, CancelToken(), "se_x")
p2.create()
lg3 = RunLog("run_cccccccccccccccc", "se_x")
lg3.append({"type": "run_started"})
try:
    runstore.RunPersister(st, lg3, CancelToken(), "se_x").create()
    check("a second running run in one conversation is refused by the database", False)
except runstore.RunConflict:
    check("a second running run in one conversation is refused by the database", True)
check("the refused run left no row behind", not st.exists("run_cccccccccccccccc"))
for i in range(250):
    lg2.append({"type": "delta", "text": str(i)})
lg2.append({"type": "message", "message": {"role": "assistant", "content": "m"}})
check("a message event is written at once (resume_after source)", st.last_message_seq(lg2.run_id) == 252,
      st.last_message_seq(lg2.run_id))
lg2.append({"type": "stream_end"})
lg2.finish()
p2.finish()
r = st.get(lg2.run_id)
check("finish: every event saved in order (batched), status done, last_seq",
      r["status"] == "done" and r["last_seq"] == 253 and [q for q, _ in st.events_after(lg2.run_id, 0, 1000)] == list(range(1, 254)))
p2._next_hb = 0.0          # a loop pass that raced with finish(): heartbeat finds the run done
check("a loop pass right after finish() stops quietly (not reported as ended by another instance)",
      p2._tick() is False and not p2.lost and not p2.cancel.is_set())

# ================================================================ 2. two instances
DB_FILE = os.path.join(TMP, "shared.db")
scenario("local-sqlite", {"KITE_LOCAL_DB": "1", "LIBSQL_PATH": DB_FILE})

SQLD = os.environ.get("KITE_TEST_SQLD", "")
if not SQLD or not os.path.isfile(SQLD):
    print("SKIP sqld scenario (set KITE_TEST_SQLD to a libsql-server `sqld` binary)")
else:
    sq_port = free_port()
    sq = subprocess.Popen([SQLD, "--db-path", os.path.join(TMP, "sqld_data"), "--http-listen-addr",
                           f"127.0.0.1:{sq_port}"], stdout=open(os.path.join(TMP, "sqld.log"), "w"),
                          stderr=subprocess.STDOUT)
    try:
        url = f"http://127.0.0.1:{sq_port}"
        for _ in range(100):
            try:
                httpx.get(url + "/health", timeout=1, trust_env=False)
                break
            except httpx.HTTPError:
                time.sleep(0.1)
        scenario("sqld-turso", {"DATABASE_URL": url, "TURSO_AUTH_TOKEN": "unused"})
    finally:
        sq.terminate()
        sq.wait(10)
    # cold start of several instances at the same moment on a fresh database (first deploy / scale-up)
    section("three instances importing main at the same moment on a fresh sqld database")
    codes_all, agents_ok = [], True
    for rnd in range(4):
        sq_port = free_port()
        sq = subprocess.Popen([SQLD, "--db-path", os.path.join(TMP, f"sqld_race{rnd}"), "--http-listen-addr",
                               f"127.0.0.1:{sq_port}"], stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        try:
            url = f"http://127.0.0.1:{sq_port}"
            for _ in range(100):
                try:
                    httpx.get(url + "/health", timeout=1, trust_env=False)
                    break
                except httpx.HTTPError:
                    time.sleep(0.1)
            env, _ = base_env(f"race{rnd}", {"DATABASE_URL": url, "TURSO_AUTH_TOKEN": "unused"})
            ps = [subprocess.Popen([sys.executable, "-c", "import main"], cwd=APP_RO, env=env,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT) for _ in range(3)]
            outs = [p.communicate(timeout=90)[0].decode(errors="replace") for p in ps]
            codes_all.append([p.returncode for p in ps])
            if any(p.returncode for p in ps):
                print("  " + [o for o, p in zip(outs, ps) if p.returncode][0][-400:].replace("\n", " | "))
            env.update({"KITE_PASSWORD": "pw"})
            r = subprocess.run([sys.executable, "-c", "import web; a = web.db.list_agents(); "
                                "print(len(a), len({x['name'] for x in a}), sum(x['is_builtin'] for x in a))"],
                               cwd=APP_RO, env=env, capture_output=True, text=True, timeout=60)
            agents_ok = agents_ok and r.stdout.split() == ["7", "7", "1"]
        finally:
            sq.terminate()
            sq.wait(10)
    check("simultaneous cold starts on a fresh database all succeed (no UNIQUE error on seeding)",
          all(c == [0, 0, 0] for c in codes_all), codes_all)
    check("after them: builtin + 6 preset agents, no duplicates", agents_ok)

for p in PROCS:
    stop(p)
for dp, dns, fns in os.walk(APP_RO):
    os.chmod(dp, 0o755)
os.chmod(APP_RO, 0o755)
print("\n" + "=" * 40)
print(f"{passes[0]} PASS, {len(fails)} FAIL")
if fails:
    print("FAILED:\n  " + "\n  ".join(fails))
shutil.rmtree(TMP, ignore_errors=True) if not fails else print(f"(kept {TMP})")
sys.exit(1 if fails else 0)
