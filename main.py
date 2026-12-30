"""Entry point for hosts that look for `app = FastAPI(...)` in main.py
(e.g. Enzonic Deploy, Vercel). The real app lives in web.py; importing it
runs all of web.py's setup (DB, skills, routes, background sweeper)."""
import os

import web

FastAPI = lambda *args, **kwargs: web.app  # noqa: E731  (return the real app)
app = FastAPI()

if __name__ == "__main__":
    # Same as `python web.py`.
    import uvicorn

    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    storage = ("server (local SQLite)" if web.db.mode == "local" else "server (Turso)") \
        if web.MODE == "server" else "browser storage"
    print(f"🚀 Kite Agent {web.VERSION} running at http://{host}:{port}  "
          f"(mode={storage}, password={'on' if web.HAS_PASSWORD else 'off'})")
    if web.DISABLED:
        print("ℹ️ Disabled tools: " + ", ".join(sorted(web.DISABLED)))
    uvicorn.run(app, host=host, port=port, log_level="info", timeout_keep_alive=75)
