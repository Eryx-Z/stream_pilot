"""Loopback-only HTTP view of a single Runtime. No scheduler or file server."""

import asyncio
import logging
import re
import socket
import sqlite3
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress

import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException
from starlette.middleware.base import RequestResponseEndpoint

from .core import CoordinatorError
from .planning import ProposalError, parse_proposal, read_eligible
from .runtime import Runtime

_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
_RUNS = "/v1/runs"
_RUN = _RUNS + "/{run_id}"


def _local(request: Request) -> bool:
    # An untrusted page can target a loopback socket. Check the actual peer,
    # authority and browser origin independently, ignoring forwarded headers.
    server = request.scope.get("server")
    if (
        not server
        or not request.client
        or request.client.host not in {"127.0.0.1", "::1"}
    ):
        return False
    headers = request.headers
    hosts = headers.getlist("host")
    port = server[1] or 80
    allowed = {f"{name}:{port}" for name in ("127.0.0.1", "localhost", "[::1]")}
    if port == 80:
        allowed.update(("127.0.0.1", "localhost", "[::1]"))
    if len(hosts) != 1 or hosts[0].lower() not in allowed:
        return False
    return (
        headers.getlist("origin") in ([], [f"http://{hosts[0]}"])
        and headers.getlist("sec-fetch-site") in ([], ["same-origin"], ["none"])
        and not any(
            key in headers for key in ("authorization", "proxy-authorization", "cookie")
        )
    )


def _invalid(message: str) -> CoordinatorError:
    return CoordinatorError(422, "INVALID_INPUT", message)


async def _read(request: Request) -> bytes:
    data = bytearray()
    try:
        async with asyncio.timeout(2):
            async for chunk in request.stream():
                if chunk and request.method == "GET":
                    raise _invalid("读取接口不接受请求体")
                if len(data) + len(chunk) > 65536:
                    raise _invalid("控制请求不能超过 64 KiB")
                data.extend(chunk)
    except TimeoutError:
        raise CoordinatorError(408, "REQUEST_TIMEOUT", "请求体未在两秒内送达") from None
    return bytes(data)


async def _body(request: Request) -> dict:
    types = request.headers.getlist("content-type")
    if (
        request.query_params
        or len(types) != 1
        or types[0].partition(";")[0].strip().lower() != "application/json"
    ):
        raise _invalid("仅接受 application/json 请求体，不接受查询参数")
    try:
        # Use the existing strict JSON decoder before runtime field validation.
        # In particular, never collapse duplicate keys or coerce strings to ints.
        return parse_proposal(await _read(request))
    except ProposalError:
        raise _invalid("需要完整的 UTF-8 JSON 对象，字段不得重复") from None


async def _query(request: Request, *, events: bool = False) -> int:
    await _read(request)
    params = request.query_params.multi_items()
    if not params:
        return 0
    if events and len(params) == 1:
        name, value = params[0]
        if name == "after_seq" and re.fullmatch("[0-9]{1,19}", value):
            return int(value)
    raise _invalid("查询参数无效，仅事件接口支持单个非负整数 after_seq")


def _summary(state: dict) -> dict:
    fields = (
        "run_id",
        "seq",
        "status",
        "fixture_id",
        "policy",
        "epoch",
        "plan_version",
        "accepted_rev",
        "applied_rev",
        "dispatch_frozen",
        "freeze_reason",
        "conflicts",
        "pending_writes",
        "head_id",
        "goal",
        "goal_hash",
    )
    result = {key: state[key] for key in fields}
    if "source" in state:
        result["source"] = state["source"]
    attempt_fields = (
        "attempt_id",
        "node_id",
        "generation",
        "plan_version",
        "epoch",
        "status",
        "effect_class",
        "resource",
        "version",
        "deadline_ns",
    )
    # The scheduler can still be waiting on an earlier plan's read. Check
    # its full envelope before projecting away the private eligibility fields.
    current = {node["node_id"]: node for node in state["nodes"]}
    active = {
        (row["node_id"], row["generation"]): row["status"]
        for row in state["inflight"]
        if row["plan_version"] == state["plan_version"]
        or read_eligible(current.get(row["node_id"]), row)
    }
    result["inflight"] = [
        {k: row[k] for k in attempt_fields if k in row} for row in state["inflight"]
    ]
    nodes = []
    for node in state["nodes"]:
        key = node["node_id"], node["generation"]
        if node["effect_class"] == "publish" and state["status"] == "SUCCEEDED":
            status = "PUBLISHED"
        elif node["node_id"] in state["verified_bindings"]:
            status = "VERIFIED"
        elif key in active:
            status = active[key]
        elif state["dispatch_frozen"]:
            status = "FROZEN"
        else:
            status = (
                "READY" if set(node["deps"]) <= state["bindings"].keys() else "PENDING"
            )
        fields = ("node_id", "generation", "effect_class", "tool", "resource", "deps")
        nodes.append({k: node[k] for k in fields if k in node} | {"status": status})
    result["nodes"] = nodes
    return result


def create_app(runtime: Runtime) -> FastAPI:
    """The ASGI lifespan owns recovery, workers and the exclusive directory lock."""

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        async with runtime.serving():
            yield

    app = FastAPI(
        lifespan=lifespan,
        redirect_slashes=False,
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        telemetry={
            "auto_configure": False,
            "tracing": False,
            "metrics": False,
            "logs": False,
        },
    )

    @app.exception_handler(CoordinatorError)
    async def failure(request: Request, exc: CoordinatorError) -> JSONResponse:
        body = exc.as_dict()
        run = body["run_id"] = exc.run_id or request.path_params.get("run_id")
        if run and (exc.status_code == 422 or exc.code == "TERMINAL"):
            with suppress(CoordinatorError, sqlite3.Error, OSError):
                state = await runtime.snapshot(run)
                body["current_seq"] = state["seq"]
                if exc.code == "TERMINAL":
                    body["new_run"] = {
                        "method": "POST",
                        "path": _RUNS,
                        "fixture_id": state["fixture_id"],
                        "policy": state["policy"],
                    }
                    if state["head_id"] is not None:
                        body["new_run"].update(
                            source_run_id=run, head_id=state["head_id"]
                        )
        headers = {"Connection": "close"} if exc.status_code == 408 else None
        return JSONResponse(body, status_code=exc.status_code, headers=headers)

    @app.exception_handler(HTTPException)
    async def route_error(request: Request, exc: HTTPException) -> JSONResponse:
        code, message = (
            ("METHOD_NOT_ALLOWED", "该接口不支持此方法")
            if exc.status_code == 405
            else ("NOT_FOUND", "接口不存在")
        )
        response = await failure(
            request, CoordinatorError(exc.status_code, code, message)
        )
        if exc.headers:
            response.headers.update(exc.headers)
        return response

    @app.middleware("http")
    async def local_only(
        request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        if not _local(request):
            return await failure(
                request,
                CoordinatorError(403, "FORBIDDEN", "仅接受本机同源、无凭据的请求"),
            )
        try:
            response = await call_next(request)
        except (OSError, sqlite3.Error):
            response = await failure(
                request,
                CoordinatorError(503, "UNAVAILABLE", "运行存储不可用，请核对后重试"),
            )
        except Exception as exc:  # noqa: BLE001 - redact all failures at the HTTP boundary
            # No stack traces, input or untrusted exception strings in HTTP responses.
            logging.getLogger(__name__).error("运行服务异常 %s", type(exc).__name__)
            response = await failure(
                request, CoordinatorError(500, "INTERNAL_ERROR", "运行服务异常")
            )
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Cross-Origin-Resource-Policy"] = "same-origin"
        return response

    @app.post(_RUNS, status_code=201)
    async def create(request: Request) -> dict:
        return await runtime.create(await _body(request))

    @app.post(_RUN + "/commands", status_code=202)
    async def submit(run_id: str, request: Request) -> dict:
        return await runtime.submit(run_id, await _body(request))

    @app.get(_RUN)
    async def snapshot(run_id: str, request: Request) -> dict:
        await _query(request)
        return _summary(await runtime.snapshot(run_id))

    @app.get(_RUN + "/events")
    async def events(run_id: str, request: Request) -> list[dict]:
        return await runtime.events(run_id, await _query(request, events=True))

    @app.get(_RUN + "/artifacts/{head_id}")
    async def artifact(run_id: str, head_id: str, request: Request) -> Response:
        await _query(request)
        manifest, content = await runtime.publication(run_id, head_id)
        headers = {"Vary": "Accept"}
        if request.headers.get("accept") == _XLSX:
            headers["Content-Disposition"] = 'attachment; filename="report.xlsx"'
            headers["ETag"] = f'"{manifest["sha256"]}"'
            return Response(content, media_type=_XLSX, headers=headers)
        return JSONResponse({**manifest, "filename": "report.xlsx"}, headers=headers)

    return app


async def serve(factory: Callable[[], Runtime], port: int) -> None:
    # Uvicorn runs lifespan startup before its default bind. Reserve the actual
    # socket before even opening the journal, so a failed bind cannot recover runs.
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
        listener.listen()
        host, port = listener.getsockname()
        config = uvicorn.Config(
            create_app(factory()),
            host=host,
            port=port,
            workers=1,
            lifespan="on",
            ws="none",
            proxy_headers=False,
            access_log=False,
            server_header=False,
            timeout_graceful_shutdown=4,
        )
        logging.getLogger("uvicorn.error").info("本机控制 API http://%s:%d", host, port)
        await uvicorn.Server(config).serve(sockets=[listener])
