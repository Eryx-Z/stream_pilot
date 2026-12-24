"""Local, in-memory playground for the public streaming Agent API."""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.staticfiles import StaticFiles

from streampilot._loopback import local_request

from .scenario import REPORTS, Comparison

_MAX_RUNS = 32


def create_app() -> FastAPI:
    """Serve the bundled UI and one independent comparison per browser run."""
    runs: dict[str, Comparison] = {}

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        try:
            yield
        finally:
            await asyncio.gather(*(run.close() for run in runs.values()))
            runs.clear()

    app = FastAPI(
        lifespan=lifespan,
        openapi_url=None,
        telemetry={
            "auto_configure": False,
            "tracing": False,
            "metrics": False,
            "logs": False,
        },
    )

    @app.middleware("http")
    async def local_page(request: Request, call_next):
        if not local_request(request, allow_navigation=request.url.path == "/"):
            return Response(status_code=403)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; object-src 'none'"
        )
        return response

    def get_run(run_id: str) -> Comparison:
        if run_id not in runs:
            raise HTTPException(404, "会话不存在，请重新开始")
        return runs[run_id]

    @app.get("/api/companies")
    async def companies():
        return list(REPORTS)

    @app.post("/api/runs", status_code=201)
    async def start(first: str | None = None, second: str | None = None):
        if first is None and second is None:
            first, second = list(REPORTS)[:2]
        if first not in REPORTS or second not in REPORTS or first == second:
            raise HTTPException(422, "请选择两家不同的公司")
        if len(runs) >= _MAX_RUNS:
            finished = next((key for key, run in runs.items() if run.result), None)
            if finished is None:
                raise HTTPException(429, "运行中的会话过多，请关闭闲置的演示页面")
            del runs[finished]
        run_id = uuid4().hex
        runs[run_id] = Comparison((first, second))
        return {"run_id": run_id}

    @app.get("/api/runs/{run_id}")
    async def inspect(run_id: str):
        return get_run(run_id).snapshot()

    @app.post("/api/runs/{run_id}/{action}")
    async def decide(
        run_id: str,
        action: Literal["amend", "continue"],
        replacement: str | None = None,
    ):
        run = get_run(run_id)
        if action == "amend":
            if replacement is None:
                replacement = next((k for k in REPORTS if k not in run.pair), None)
            if replacement not in REPORTS or replacement in run.pair:
                raise HTTPException(422, "请选择另一家公司")
        elif replacement is not None:
            raise HTTPException(422, "继续原任务不能更换公司")
        try:
            await run.decide(replacement)
        except RuntimeError as exc:
            raise HTTPException(409, "当前无法改口或继续，请查看最新状态") from exc
        return run.snapshot()

    @app.delete("/api/runs/{run_id}", status_code=204)
    async def stop(run_id: str):
        run = get_run(run_id)
        del runs[run_id]
        await run.close()

    app.mount("/", StaticFiles(directory=Path(__file__).with_name("static"), html=True))
    return app
