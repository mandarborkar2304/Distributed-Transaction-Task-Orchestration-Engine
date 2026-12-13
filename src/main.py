import os
from typing import Optional
from fastapi import FastAPI, Response
from fastapi.responses import HTMLResponse
from prometheus_client import make_asgi_app
from src.api.routes import router as jobs_router

app = FastAPI(title="Orchestrator API")

metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

app.include_router(jobs_router)


@app.get("/health")
async def health_check():
    return {"status": "healthy"}


_WEB_CANDIDATE_DIRS = [
    "web",
    "../web",
    "/workspaces/Distributed-Transaction-Task-Orchestration-Engine/web",
]


def _read_web_asset(filename: str) -> Optional[str]:
    for base_dir in _WEB_CANDIDATE_DIRS:
        path = os.path.join(base_dir, filename)
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                return f.read()
    return None


@app.get("/demo", response_class=HTMLResponse)
@app.get("/demo/", response_class=HTMLResponse)
async def demo_ui():
    content = _read_web_asset("index.html")
    if content is not None:
        return HTMLResponse(content)
    return HTMLResponse("<h1>Demo visualizer not found</h1>", status_code=404)


@app.get("/styles.css")
@app.get("/demo/styles.css")
async def demo_styles():
    content = _read_web_asset("styles.css")
    if content is not None:
        return Response(content=content, media_type="text/css; charset=utf-8")
    return Response(status_code=404)


@app.get("/app.js")
@app.get("/demo/app.js")
async def demo_script():
    content = _read_web_asset("app.js")
    if content is not None:
        return Response(content=content, media_type="application/javascript; charset=utf-8")
    return Response(status_code=404)

