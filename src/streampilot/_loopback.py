"""HTTP transport shared by the local control API and interactive playground."""

import socket
from collections.abc import Callable

import uvicorn
from fastapi import FastAPI, Request


def local_request(request: Request, *, allow_navigation: bool = False) -> bool:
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
    if headers.getlist("origin") not in ([], [f"http://{hosts[0]}"]):
        return False
    # A link in a README can navigate to the public landing page. A fetch,
    # frame, or state-changing request must still pass the usual site check.
    if (
        allow_navigation
        and request.method == "GET"
        and headers.getlist("sec-fetch-mode") == ["navigate"]
        and headers.getlist("sec-fetch-dest") == ["document"]
    ):
        return True
    return headers.getlist("sec-fetch-site") in ([], ["same-origin"], ["none"])


async def serve_local(
    factory: Callable[[], FastAPI], port: int, announce: Callable[[str], None]
) -> None:
    # Uvicorn runs lifespan startup before its default bind. Reserve the actual
    # socket before even opening the journal, so a failed bind cannot recover runs.
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
        listener.listen()
        host, port = listener.getsockname()
        config = uvicorn.Config(
            factory(),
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
        announce(f"http://{host}:{port}")
        await uvicorn.Server(config).serve(sockets=[listener])
