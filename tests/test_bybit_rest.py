from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from pynecore.core.broker.exceptions import (
    ExchangeConnectionError,
    VenueWritesQuarantinedError,
)
from pynecore.core.broker.models import VenueTime
from pynecore_bybit import Bybit, BybitConfig
from pynecore_bybit.exceptions import BybitAPIError, map_broker_error
from pynecore_bybit.exceptions import BybitConnectionError, BybitVenueTimeError
from pynecore_bybit.rest import timestamp_retry_while


def __test_authenticated_read_retries_expired_timestamp_with_fresh_signature__(
    monkeypatch,
) -> None:
    timestamps = iter((1_000_000, 1_001_000))
    monkeypatch.setattr("pynecore_bybit.rest._epoch_ms", lambda: next(timestamps))
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(
                200,
                json={
                    "retCode": 10002,
                    "retMsg": "invalid request timestamp",
                    "result": {},
                },
            )
        return httpx.Response(200, json={"retCode": 0, "retMsg": "OK", "result": {"list": []}})

    plugin = Bybit(
        symbol="ETHPERP",
        timeframe="1",
        config=BybitConfig(api_key="demo-key", api_secret="demo-secret", demo=True),
    )
    plugin._http_client = httpx.Client(
        base_url="https://api-demo.bybit.com",
        transport=httpx.MockTransport(handle),
    )

    result = plugin("/v5/position/list", {"category": "linear"}, auth=True)

    assert result == {"list": []}
    assert len(requests) == 2
    assert requests[0].headers["X-BAPI-TIMESTAMP"] == "1000000"
    assert requests[1].headers["X-BAPI-TIMESTAMP"] == "1001000"
    assert requests[0].headers["X-BAPI-RECV-WINDOW"] == "5000"
    assert requests[1].headers["X-BAPI-RECV-WINDOW"] == "7500"
    assert requests[0].headers["X-BAPI-SIGN"] != requests[1].headers["X-BAPI-SIGN"]


def __test_authenticated_timestamp_retry_is_bounded_and_remains_transient__(
    monkeypatch,
) -> None:
    timestamps = iter((1_000_000, 1_001_000, 1_002_000))
    monkeypatch.setattr("pynecore_bybit.rest._epoch_ms", lambda: next(timestamps))
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "retCode": 10002,
                "retMsg": "invalid request timestamp",
                "result": {},
            },
        )

    plugin = Bybit(
        symbol="ETHPERP",
        timeframe="1",
        config=BybitConfig(api_key="demo-key", api_secret="demo-secret", demo=True),
    )
    plugin._http_client = httpx.Client(
        base_url="https://api-demo.bybit.com",
        transport=httpx.MockTransport(handle),
    )

    with pytest.raises(BybitAPIError) as raised:
        plugin("/v5/position/list", {"category": "linear"}, auth=True)

    assert raised.value.ret_code == 10002
    assert [request.headers["X-BAPI-RECV-WINDOW"] for request in requests] == [
        "5000",
        "7500",
        "10000",
    ]
    assert isinstance(map_broker_error(raised.value), ExchangeConnectionError)


def __test_quarantine_refuses_every_post_before_the_wire_but_lets_reads_through__() -> None:
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"retCode": 0, "retMsg": "OK", "result": {"list": []}})

    plugin = Bybit(
        symbol="ETHPERP",
        timeframe="1",
        config=BybitConfig(api_key="demo-key", api_secret="demo-secret", demo=True),
    )
    plugin._http_client = httpx.Client(
        base_url="https://api-demo.bybit.com",
        transport=httpx.MockTransport(handle),
    )
    plugin.venue_writes_blocked = lambda: True

    for endpoint in ("/v5/order/create", "/v5/order/cancel-all", "/v5/position/trading-stop"):
        with pytest.raises(VenueWritesQuarantinedError) as raised:
            plugin(endpoint, method="post", body={"category": "linear"}, auth=True)
        assert endpoint in str(raised.value)
    # An unsigned POST is still a write: the gate does not key on ``auth``.
    with pytest.raises(VenueWritesQuarantinedError):
        plugin("/v5/order/cancel", method="post", body={"category": "linear"})
    assert requests == []

    assert plugin("/v5/order/realtime", {"category": "linear"}, auth=True) == {"list": []}
    assert [request.method for request in requests] == ["GET"]

    plugin.venue_writes_blocked = lambda: False
    assert plugin("/v5/order/cancel-all", method="post", body={"category": "linear"},
                  auth=True) == {"list": []}
    assert [request.method for request in requests] == ["GET", "POST"]


def __test_quarantine_latched_during_a_timestamp_retry_refuses_the_retry__() -> None:
    requests: list[httpx.Request] = []
    blocked = False

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal blocked
        requests.append(request)
        # The quarantine latches while the first POST is in flight.
        blocked = True
        return httpx.Response(
            200,
            json={"retCode": 10002, "retMsg": "invalid request timestamp", "result": {}},
        )

    plugin = Bybit(
        symbol="ETHPERP",
        timeframe="1",
        config=BybitConfig(api_key="demo-key", api_secret="demo-secret", demo=True),
    )
    plugin._http_client = httpx.Client(
        base_url="https://api-demo.bybit.com",
        transport=httpx.MockTransport(handle),
    )
    plugin.venue_writes_blocked = lambda: blocked

    with pytest.raises(VenueWritesQuarantinedError):
        plugin("/v5/order/create", method="post", body={"category": "linear"}, auth=True)
    assert [request.method for request in requests] == ["POST"]


def __test_helper_plugin(handle) -> Bybit:
    plugin = Bybit(
        symbol="ETHPERP",
        timeframe="1",
        config=BybitConfig(api_key="demo-key", api_secret="demo-secret", demo=True),
    )
    plugin._http_client = httpx.Client(
        base_url="https://api-demo.bybit.com",
        transport=httpx.MockTransport(handle),
    )
    return plugin


def __test_a_close_during_a_request_lets_that_request_finish_on_its_client__() -> None:
    seen: list[bool] = []
    holder: list[Bybit] = []
    clients: list[httpx.Client] = []

    def handle(_request: httpx.Request) -> httpx.Response:
        # The feed's reconnect retires the shared client while this request runs.
        holder[0]._close_http_client()
        seen.append(clients[0].is_closed)
        return httpx.Response(200, json={"retCode": 0, "retMsg": "OK", "result": {"list": []}})

    plugin = __test_helper_plugin(handle)
    holder.append(plugin)
    client = plugin._http_client
    assert client is not None
    clients.append(client)

    assert plugin("/v5/position/list", {"category": "linear"}, auth=True) == {"list": []}

    assert seen == [False]
    assert client.is_closed
    assert plugin._http_client is None
    assert plugin._http_leases == {}


def __test_a_retired_client_closes_only_after_its_last_lease__() -> None:
    plugin = __test_helper_plugin(lambda _request: httpx.Response(200))
    first = plugin._lease_http_client()
    second = plugin._lease_http_client()
    assert first is second

    plugin._close_http_client()
    assert not first.is_closed
    plugin._release_http_client(first)
    assert not first.is_closed
    plugin._release_http_client(second)
    assert first.is_closed
    assert plugin._http_leases == {}


def __test_a_request_after_a_close_builds_a_fresh_client__() -> None:
    plugin = __test_helper_plugin(lambda _request: httpx.Response(200))
    retired = plugin._lease_http_client()
    plugin._close_http_client()

    fresh = plugin._lease_http_client()
    try:
        assert fresh is not retired
        assert plugin._http_client is fresh
        assert not retired.is_closed
    finally:
        plugin._release_http_client(fresh)
        plugin._release_http_client(retired)
        plugin._close_http_client()
    assert retired.is_closed
    assert fresh.is_closed


def __test_an_idle_client_closes_at_once_and_a_live_one_stays_open__() -> None:
    plugin = __test_helper_plugin(lambda _request: httpx.Response(200))
    client = plugin._lease_http_client()
    plugin._release_http_client(client)
    assert not client.is_closed
    assert plugin._http_client is client

    plugin._close_http_client()
    assert client.is_closed
    assert plugin._http_client is None
    plugin._close_http_client()


def __test_helper_time_plugin(answers: list) -> tuple[Bybit, list[httpx.Request]]:
    """A plugin whose venue answers each request with the next of ``answers``.

    An answer is an :class:`httpx.Response`, or an exception the transport raises.
    """
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    return __test_helper_plugin(handle), requests


def __test_helper_time_answer(result: dict) -> httpx.Response:
    return httpx.Response(200, json={"retCode": 0, "retMsg": "OK", "result": result,
                                     "time": 1_752_600_000_124})


def __test_fetch_venue_time_reads_time_nano_once_unsigned__() -> None:
    plugin, requests = __test_helper_time_plugin([__test_helper_time_answer(
        {"timeSecond": "1752600000", "timeNano": "1752600000123999999"})])

    answer = asyncio.run(plugin.fetch_venue_time())

    assert answer == VenueTime(server_ms=1_752_600_000_123, resolution_ms=1)
    assert len(requests) == 1
    assert requests[0].method == "GET"
    assert requests[0].url.path == "/v5/market/time"
    assert "X-BAPI-SIGN" not in requests[0].headers
    assert "X-BAPI-API-KEY" not in requests[0].headers


@pytest.mark.parametrize("nano", [None, ""])
def __test_fetch_venue_time_falls_back_to_time_second_at_a_second_resolution__(nano) -> None:
    result = {"timeSecond": "1752600000"}
    if nano is not None:
        result["timeNano"] = nano
    plugin, requests = __test_helper_time_plugin([__test_helper_time_answer(result)])

    answer = asyncio.run(plugin.fetch_venue_time())

    assert answer == VenueTime(server_ms=1_752_600_000_000, resolution_ms=1000)
    assert len(requests) == 1


@pytest.mark.parametrize("fault", [
    httpx.ConnectError("connection refused"),
    httpx.ReadTimeout("read timed out"),
    httpx.Response(503, text="<html>Service Unavailable</html>"),
    httpx.Response(502, json={"message": "bad gateway"}),
    httpx.Response(200, json={"retCode": 10016, "retMsg": "Internal server error", "result": {}}),
    httpx.Response(200, json={"retCode": 10006, "retMsg": "Too many visits", "result": {}}),
], ids=["connect", "timeout", "5xx-html", "5xx-json", "internal-error", "rate-limit"])
def __test_fetch_venue_time_raises_a_transient_fault_as_a_connection_error_without_retry__(
        fault) -> None:
    plugin, requests = __test_helper_time_plugin([fault])

    with pytest.raises(ExchangeConnectionError):
        asyncio.run(plugin.fetch_venue_time())

    assert len(requests) == 1


@pytest.mark.parametrize("result", [
    {"timeSecond": "1752600000", "timeNano": "not-a-number"},
    {"timeSecond": "soon"},
    {},
    {"timeNano": "0"},
    {"timeSecond": True},
], ids=["bad-nano", "bad-second", "empty", "zero", "bool"])
def __test_fetch_venue_time_refuses_an_unreadable_answer_as_no_connection_error__(
        result) -> None:
    plugin, requests = __test_helper_time_plugin([__test_helper_time_answer(result)])

    with pytest.raises(BybitVenueTimeError) as caught:
        asyncio.run(plugin.fetch_venue_time())

    assert not isinstance(caught.value, ExchangeConnectionError)
    assert len(requests) == 1


def __test_fetch_venue_time_raises_a_permanent_reject_as_no_connection_error__() -> None:
    plugin, requests = __test_helper_time_plugin([httpx.Response(
        200, json={"retCode": 10001, "retMsg": "params error", "result": {}})])

    with pytest.raises(BybitAPIError) as caught:
        asyncio.run(plugin.fetch_venue_time())

    assert not isinstance(caught.value, ExchangeConnectionError)
    assert len(requests) == 1


@pytest.mark.parametrize("fault", [
    httpx.Response(502, json=["bad gateway"]),
    httpx.Response(502, json={"retCode": None, "retMsg": "bad gateway"}),
    httpx.Response(503, json={"retCode": "unavailable"}),
    httpx.Response(200, json=None),
], ids=["5xx-array", "5xx-null-code", "5xx-text-code", "null-body"])
def __test_fetch_venue_time_raises_a_malformed_envelope_as_a_connection_error__(fault) -> None:
    plugin, requests = __test_helper_time_plugin([fault])

    with pytest.raises(ExchangeConnectionError):
        asyncio.run(plugin.fetch_venue_time())

    assert len(requests) == 1


@pytest.mark.parametrize("answer", [
    httpx.Response(502, json={"message": "bad gateway"}),
    httpx.Response(200, json={"retMsg": "OK", "result": {"orderId": "1"}}),
    httpx.Response(502, json={"retCode": False, "retMsg": "bad gateway"}),
    httpx.Response(502, json={"retCode": 0.1, "retMsg": "bad gateway"}),
    httpx.Response(200, json={"retCode": "0", "retMsg": "OK", "result": {"orderId": "1"}}),
], ids=["5xx-no-code", "no-code", "bool-code", "fractional-code", "text-code"])
def __test_a_post_answered_without_a_valid_return_code_is_of_unknown_outcome__(answer) -> None:
    """An answer without an explicit integer ``retCode`` says nothing of what Bybit did with a write.

    It is neither a rejection (:class:`BybitAPIError`) nor a success: the
    write's outcome is unknown, as on a transport failure.
    """
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return answer

    plugin = __test_helper_plugin(handle)

    with pytest.raises(BybitConnectionError):
        plugin("/v5/order/create", method="post", body={"category": "linear"}, auth=True)

    assert len(requests) == 1


@pytest.mark.parametrize(("still_current", "sent"), [(True, 2), (False, 1)])
def __test_a_gated_post_re_signs_after_an_expired_timestamp_only_while_its_gate_holds__(
    still_current, sent
) -> None:
    """A write overtaken while its timestamp was rejected is not sent again.

    The venue processed nothing of a ``10002`` answer, so the transport signs
    the request anew; for a write whose gate says it no longer stands (a
    later write of the same trading stop took over meanwhile), the retry
    would put obsolete levels back on the venue, and the ``10002`` refusal
    is the answer instead.
    """
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(
                200,
                json={"retCode": 10002, "retMsg": "invalid request timestamp", "result": {}},
            )
        return httpx.Response(200, json={"retCode": 0, "retMsg": "OK", "result": {}})

    plugin = __test_helper_plugin(handle)

    async def write() -> dict:
        with timestamp_retry_while(lambda: still_current):
            return await plugin._call(
                "/v5/position/trading-stop", method="post", body={"category": "linear"},
                auth=True)

    if still_current:
        assert asyncio.run(write()) == {}
    else:
        with pytest.raises(BybitAPIError) as raised:
            asyncio.run(write())
        assert raised.value.ret_code == 10002
    assert len(requests) == sent


def __test_a_gated_retry_asks_its_gate_again_when_its_worker_signs_it__() -> None:
    """A retry that waited for a worker is not signed once its gate stopped holding meanwhile.

    The gate held when the event loop queued the retry, but the worker
    started only after the loop retired the write's position (the executor
    was busy): signed then, the retry would be a fresh send of obsolete
    levels, perhaps arming the next position of the same index. The worker
    asks the gate again, on the event loop, right before it signs, and the
    ``10002`` refusal is the answer.
    """
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200, json={"retCode": 10002, "retMsg": "invalid request timestamp", "result": {}})

    plugin = __test_helper_plugin(handle)
    current = [True]
    asked_on: set[object] = set()
    submitted: list[object] = []

    class BusyExecutor(ThreadPoolExecutor):
        def submit(self, fn, /, *args, **kwargs):
            submitted.append(fn)
            if len(submitted) == 2:
                # The loop retires the position while the retry waits for a worker.
                current[0] = False
            return super().submit(fn, *args, **kwargs)

    def gate() -> bool:
        asked_on.add(asyncio.get_running_loop())
        return current[0]

    async def write() -> dict:
        executor = BusyExecutor(max_workers=1)
        asyncio.get_running_loop().set_default_executor(executor)
        with timestamp_retry_while(gate):
            return await plugin._call(
                "/v5/position/trading-stop", method="post", body={"category": "linear"},
                auth=True)

    with pytest.raises(BybitAPIError) as raised:
        asyncio.run(write())

    assert raised.value.ret_code == 10002
    assert len(requests) == 1
    assert len(submitted) == 2
    assert len(asked_on) == 1
