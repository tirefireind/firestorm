"""Low-cardinality HTTP latency for Firestorm's Starlette router."""

from __future__ import annotations

from contextlib import contextmanager
from time import monotonic

from prometheus_client import CollectorRegistry, Histogram, start_http_server
from starlette.routing import Match, Mount, Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

_ROUTE = "firestorm.metric_route"
_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CONNECT", "TRACE"})
REGISTRY = CollectorRegistry()
REQUEST_DURATION = Histogram(
    "firestorm_http_request_duration_seconds",
    "Time from Firestorm ASGI entry to response completion (or early termination).",
    labelnames=("route", "method", "status_class"),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
    registry=REGISTRY,
)


class MeteredRoute(Route):
    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        match, child = super().matches(scope)
        if match != Match.NONE:
            # Router installs the winning child's scope, including the partial
            # match it uses for 405. It discards its slash-redirect probes.
            child[_ROUTE] = self.path
        return match, child


class MeteredMount(Mount):
    def matches(self, scope: Scope) -> tuple[Match, Scope]:
        match, child = super().matches(scope)
        if match != Match.NONE:
            child[_ROUTE] = self.path
        return match, child


class RequestMetrics:
    """ASGI middleware measuring delivery to the server, not to the client."""

    def __init__(self, app: ASGIApp, histogram: Histogram = REQUEST_DURATION) -> None:
        self.app = app
        self.histogram = histogram

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = monotonic()
        method = scope["method"].upper()
        if method not in _METHODS:
            method = "OTHER"
        status = None
        trailers = False
        observed = False

        def observe(status_class: str) -> None:
            nonlocal observed
            elapsed = monotonic() - started
            observed = True
            self.histogram.labels(scope.get(_ROUTE, "unmatched"), method, status_class).observe(elapsed)

        async def timed_send(message: Message) -> None:
            nonlocal status, trailers
            kind = message["type"]
            if kind == "http.response.start":
                status = message["status"]
                trailers = message.get("trailers", False)
            await send(message)
            if not observed and (
                (not trailers and kind == "http.response.body" and not message.get("more_body"))
                or (kind == "http.response.trailers" and not message.get("more_trailers"))
                or kind == "http.response.pathsend"
            ):
                observe(f"{status // 100}xx" if status is not None and 100 <= status < 600 else "incomplete")

        try:
            await self.app(scope, receive, timed_send)
        except Exception:
            if not observed and status is None:
                # Starlette's outer ServerErrorMiddleware will send the 500.
                observe("5xx")
            raise
        finally:
            if not observed:
                observe("incomplete")


@contextmanager
def metrics_listener(port: str | None):
    """Serve the registry separately; never add a route to the console ingress."""
    if not port:
        yield
        return
    server, thread = start_http_server(int(port), addr="127.0.0.1", registry=REGISTRY)
    with server:
        try:
            yield
        finally:
            server.shutdown()
            thread.join()
