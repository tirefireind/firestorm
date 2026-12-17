from types import SimpleNamespace

import pytest
from prometheus_client import generate_latest
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import StreamingResponse
from starlette.routing import WebSocketRoute
from starlette.testclient import TestClient

from firestorm import app, http_metrics
from firestorm.http_metrics import REGISTRY, MeteredRoute, RequestMetrics

_METRIC = "firestorm_http_request_duration_seconds"


def _sample(suffix, route, method, status):
    return (
        REGISTRY.get_sample_value(f"{_METRIC}_{suffix}", {"route": route, "method": method, "status_class": status})
        or 0
    )


def _count(route, method, status):
    return _sample("count", route, method, status)


def test_console_requests_aggregate_by_route_and_unknowns_are_bounded(monkeypatch):
    route = "/api/tanks/{tank_id}"

    def tank(tank_id, *, after):
        if tank_id == "private-broken-tank":
            raise RuntimeError("test failure")
        return {"id": tank_id, "after": after}

    # Use the shipped Starlette app and its actual route table, without the
    # lifespan's persistent stores or tmux workers.
    monkeypatch.setattr(app, "runtime", SimpleNamespace(store=SimpleNamespace(tank=tank)), raising=False)
    client = TestClient(app.app, raise_server_exceptions=False, follow_redirects=False)
    good = _count(route, "GET", "2xx")
    good_time = _sample("sum", route, "GET", "2xx")
    fail = _count(route, "GET", "5xx")
    unmatched = _count("unmatched", "GET", "4xx")
    other = _count("unmatched", "OTHER", "4xx")
    redirect = _count("unmatched", "GET", "3xx")
    wrong_method = _count(route, "DELETE", "4xx")
    for tank_id in ("private-first-tank", "private-second-tank"):
        assert client.get(f"/api/tanks/{tank_id}?after=42").status_code == 200
    assert client.get("/api/tanks/private-broken-tank").status_code == 500
    assert client.delete("/api/tanks/private-first-tank").status_code == 405
    assert client.get("/api/tanks/private-first-tank/").status_code == 307
    assert client.get("/private-missing-route").status_code == 404
    assert client.get("/metrics").status_code == 404  # not on the console listener
    assert client.request("PRIVATE-VERB", "/different-missing-route").status_code == 404

    assert _count(route, "GET", "2xx") == good + 2
    assert _sample("sum", route, "GET", "2xx") > good_time
    assert _count(route, "GET", "5xx") == fail + 1
    assert _count(route, "DELETE", "4xx") == wrong_method + 1
    assert _count("unmatched", "GET", "3xx") == redirect + 1
    assert _count("unmatched", "GET", "4xx") == unmatched + 2
    assert _count("unmatched", "OTHER", "4xx") == other + 1
    scrape = generate_latest(REGISTRY).decode()
    assert f"# TYPE {_METRIC} histogram" in scrape
    assert "private-" not in scrape
    assert "PRIVATE-VERB" not in scrape
    assert "different-missing-route" not in scrape


def test_streams_include_the_last_chunk_and_abort_once_but_websockets_are_ignored(monkeypatch):
    now = 100.0
    monkeypatch.setattr(http_metrics, "monotonic", lambda: now)

    async def stream(request):
        async def chunks():
            nonlocal now
            now += 0.5
            yield b"first"
            now += 1.5
            if request.query_params.get("broken"):
                raise RuntimeError("stream aborted")
            yield b"last"

        return StreamingResponse(chunks())

    async def websocket(ws):
        await ws.accept()
        await ws.close()

    route = "/stream/{key}"
    test_app = Starlette(
        routes=[MeteredRoute(route, stream), WebSocketRoute("/ws/{key}", websocket)],
        middleware=[Middleware(RequestMetrics)],
    )
    client = TestClient(test_app, raise_server_exceptions=False)
    done = _count(route, "GET", "2xx")
    elapsed = _sample("sum", route, "GET", "2xx")
    aborted = _count(route, "GET", "incomplete")
    assert client.get("/stream/first").content == b"firstlast"
    assert _count(route, "GET", "2xx") == done + 1
    assert _sample("sum", route, "GET", "2xx") == elapsed + 2.0
    client.get("/stream/second?broken=1")
    assert _count(route, "GET", "incomplete") == aborted + 1
    assert _count(route, "GET", "2xx") == done + 1
    scrape = generate_latest(REGISTRY)
    with client.websocket_connect("/ws/room"):
        pass
    assert generate_latest(REGISTRY) == scrape


def test_scrape_listener_is_disabled_by_default_and_loopback_only(monkeypatch):
    def start(port, *, addr, registry):
        assert (port, addr, registry) == (9898, "127.0.0.1", REGISTRY)
        raise OSError("test listener called")

    monkeypatch.setattr(http_metrics, "start_http_server", start)
    with http_metrics.metrics_listener(None):
        pass
    with pytest.raises(OSError, match="test listener called"), http_metrics.metrics_listener("9898"):
        pytest.fail("expected the listener to run")
