"""Entry point for hosts that look for `app = FastAPI(...)` in main.py
(e.g. Enzonic Deploy, Vercel). The real app lives in web.py."""
import os

import web

FastAPI = lambda *args, **kwargs: web.app  # noqa: E731  (return the real app)
app = FastAPI()

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=os.environ.get("HOST", "0.0.0.0"),
                port=int(os.environ.get("PORT", "8000")), timeout_keep_alive=75)
