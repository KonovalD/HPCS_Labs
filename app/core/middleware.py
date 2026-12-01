"""Pure ASGI middlewares: cheaper per request than BaseHTTPMiddleware, which matters under load tests."""

import time

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.metrics import HTTP_REQUEST_DURATION, HTTP_REQUESTS, HTTP_REQUESTS_IN_PROGRESS

UNMATCHED_PATH_LABEL = "<unmatched>"


def get_path_template(scope: Scope) -> str:
    # The router writes the matched route into this same scope dict, so it is available after the call.
    route = scope.get("route")

    return getattr(route, "path", UNMATCHED_PATH_LABEL)


class MetricsMiddleware:
    """Counts requests, measures their duration and tracks how many are in progress."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        status_code = 500

        async def send_with_status(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        HTTP_REQUESTS_IN_PROGRESS.inc()
        started = time.perf_counter()
        try:
            await self._app(scope, receive, send_with_status)
        finally:
            elapsed = time.perf_counter() - started
            HTTP_REQUESTS_IN_PROGRESS.dec()
            method = scope["method"]
            path = get_path_template(scope)
            HTTP_REQUEST_DURATION.labels(method, path).observe(elapsed)
            HTTP_REQUESTS.labels(method, path, str(status_code)).inc()


class PodHeaderMiddleware:
    """Adds the X-Pod header with the instance name to every HTTP response."""

    def __init__(self, app: ASGIApp, pod_name: str) -> None:
        self._app = app
        self._header = (b"x-pod", pod_name.encode("latin-1", errors="replace"))

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        async def send_with_pod(message: Message) -> None:
            if message["type"] == "http.response.start":
                message["headers"] = [*message.get("headers", []), self._header]
            await send(message)

        await self._app(scope, receive, send_with_pod)
