"""Synchronous + async REST core for the Bybit plugin.

Thin signed ``httpx`` client over the Bybit v5 Open API. ``__call__`` runs
the actual HTTP request synchronously (offline downloads via ``pyne data``
are synchronous by contract); :meth:`_RestMixin._call` offloads it to a worker thread
for async callers so the network never blocks the event loop — the same
split the Capital.com plugin uses.

Authentication is HMAC-SHA256 over ``timestamp + api_key + recv_window +
(query string | body)`` with the ``X-BAPI-*`` headers. Every M1 provider
endpoint is public, but the signer is already wired so the broker mix-ins
only add endpoints, not transport machinery.

State touched: ``_http_client`` (lazy, connection-pooled) with its request
leases (``_http_lock``, ``_http_leases``), ``_instruments`` (the
per-``(category, symbol)`` rule cache filled by the provider mix-in).
"""

import asyncio
import concurrent.futures
import hashlib
import hmac
import json as json_module
import logging
import time
from abc import ABC
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from json import JSONDecodeError
from urllib.parse import urlencode

import httpx

from ._base import _BybitBase, _JsonScalar
from .exceptions import BybitAPIError, BybitConnectionError
from .helpers import (
    RECV_WINDOW_MS,
    REST_TIMEOUT_S,
    TIMESTAMP_RECV_WINDOW_STEP_MS,
    TIMESTAMP_RETRY_COUNT,
)

logger = logging.getLogger(__name__)

# The gate of the signed POST awaited in this context
# (:func:`timestamp_retry_while`): asked on the event loop before each
# timestamp retry, ``None`` while the transport retries on its own.
_TIMESTAMP_RETRY_GATE: ContextVar['Callable[[], bool] | None'] = ContextVar(
    'bybit_timestamp_retry_gate', default=None)

# The receive window of one attempt of that gated retry loop, which the
# worker thread (it runs in a copy of the context) signs once; ``None`` for a
# request the transport retries on its own.
_SIGNED_ONCE_RECV_WINDOW: ContextVar[int | None] = ContextVar(
    'bybit_signed_once_recv_window', default=None)


def _log_timestamp_retry(endpoint: str, recv_window_ms: int) -> None:
    """Log that a signed request is signed anew after an expired timestamp."""
    logger.warning(
        "Bybit authenticated request timestamp expired on %s; "
        "retrying with a fresh signature and recv_window=%d ms",
        endpoint,
        recv_window_ms,
    )


@contextmanager
def timestamp_retry_while(gate: Callable[[], bool]) -> Iterator[None]:
    """Re-sign a POST the venue answered ``10002`` only while ``gate`` holds.

    A ``10002`` answer (the request timestamp is outside the receive
    window) means the venue processed nothing, and the transport signs the
    request anew (:meth:`~_RestMixin._call`). A write that a later write of
    the same venue state took over while it was out would then put obsolete
    values back: its writer sets the gate around the call, asked on the event
    loop before each retry and again right before the worker thread signs it
    (:func:`_asked_on_loop`), and a gate that no longer holds leaves the
    ``10002`` refusal as the answer.
    """
    token = _TIMESTAMP_RETRY_GATE.set(gate)
    try:
        yield
    finally:
        _TIMESTAMP_RETRY_GATE.reset(token)

# Bound for one async READ (GET) round trip. ``REST_TIMEOUT_S`` is a per-phase
# httpx timeout, so connect + read can stack past the sync engine's 30 s
# execute timeout; a read that outruns it is retained by the engine and parks
# every later read behind it, so no fresh read can go out until the wedge
# clears (measured live: bybit cycle 94 / inverse cycle 49 — a ~2.5 min venue
# REST outage left the first read in flight for 90 s). Reads are idempotent,
# so abandoning the wait and letting the engine park-and-retry is always
# safe. Must stay well below the engine's 30 s execute timeout. Writes are
# deliberately NOT bounded: abandoning a mid-flight order write manufactures
# disposition-unknown ambiguity, which the dispatch sites own.
_READ_DEADLINE_S = 20.0


def _epoch_ms() -> int:
    return int(time.time() * 1000)


def _asked_on_loop(loop: asyncio.AbstractEventLoop, gate: Callable[[], bool]) -> bool:
    """Ask a :func:`timestamp_retry_while` gate on ``loop``, whose state it reads.

    Called from the worker thread of a retry, which waits for the answer; on
    the loop itself (a caller that runs the worker inline) the gate is asked
    directly. A loop that does not answer within ``REST_TIMEOUT_S`` (closed,
    or stopped) counts as a gate that no longer holds: not sending is the
    side that puts nothing obsolete on the venue.
    """
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is loop:
        return gate()
    answer: concurrent.futures.Future[bool] = concurrent.futures.Future()

    def ask() -> None:
        if not answer.set_running_or_notify_cancel():
            return
        try:
            answer.set_result(gate())
        except BaseException as e:
            answer.set_exception(e)

    try:
        loop.call_soon_threadsafe(ask)
        return answer.result(timeout=REST_TIMEOUT_S)
    except (RuntimeError, TimeoutError):
        answer.cancel()
        return False


class _RestMixin(_BybitBase, ABC):
    """REST surface: signed request dispatcher + async wrapper."""

    def _lease_http_client(self) -> httpx.Client:
        """Return the shared ``httpx.Client`` for one request, building it on first use.

        Built lazily so plugin discovery / config generation never opens
        sockets. ``httpx.Client`` is thread-safe, so the async wrapper's
        worker threads may share it — connection pooling then works across
        paged downloads instead of re-handshaking TLS per request. Every
        lease is returned with :meth:`~_RestMixin._release_http_client`, so
        a retired client is closed only after its last request.
        """
        with self._http_lock:
            client = self._http_client
            if client is None:
                client = httpx.Client(
                    base_url=f"https://{self._hosts.rest}",
                    timeout=REST_TIMEOUT_S,
                )
                self._http_client = client
            self._http_leases[client] = self._http_leases.get(client, 0) + 1
            return client

    def _release_http_client(self, client: httpx.Client) -> None:
        """End one request's lease; close the client if it was retired meanwhile."""
        with self._http_lock:
            left = self._http_leases.get(client, 1) - 1
            if left > 0:
                self._http_leases[client] = left
                return
            self._http_leases.pop(client, None)
            if client is self._http_client:
                return
        client.close()

    def __call__(
        self,
        endpoint: str,
        params: dict[str, _JsonScalar] | None = None,
        *,
        method: str = "get",
        body: dict[str, _JsonScalar] | None = None,
        auth: bool = False,
    ) -> dict:
        """Call a Bybit v5 REST endpoint (synchronous).

        :param endpoint: Path below the host (e.g. ``"/v5/market/kline"``).
        :param params: Query parameters; ``None`` values are dropped.
        :param method: ``"get"`` or ``"post"``.
        :param body: JSON body for POST requests.
        :param auth: Sign the request with the configured API key pair.
        :return: The ``result`` object of the response envelope.
        :raises BybitAPIError: On a non-zero ``retCode``.
        :raises BybitConnectionError: On transport-level failures, and on an
            answer that is no response envelope (not JSON, not an object, or
            without an integer ``retCode``): a write's outcome is then unknown.
        :raises VenueWritesQuarantinedError: On a POST while the
            external-intervention quarantine forbids venue writes; nothing is sent.
        """
        query = {k: v for k, v in (params or {}).items() if v is not None}
        method_lc = method.lower()

        base_headers: dict[str, str] = {}
        content: str | None = None
        if method_lc == "post":
            content = json_module.dumps(body or {})
            base_headers["Content-Type"] = "application/json"
        payload = content if method_lc == "post" else urlencode(query)
        # A signed request the venue answered ``10002`` is signed anew, each
        # time with a wider receive window; one attempt of the gated retry
        # loop (:meth:`_call`) is signed once, with the window it set.
        once = _SIGNED_ONCE_RECV_WINDOW.get()
        recv_window_ms = RECV_WINDOW_MS if once is None else once
        timestamp_retries = TIMESTAMP_RETRY_COUNT if once is None else 0

        for attempt in range(timestamp_retries + 1):
            if method_lc == "post":
                # Every Bybit v5 POST mutates the account (create, amend,
                # cancel, cancel-all, trading-stop), so this is the single
                # transport gate of the external-intervention quarantine;
                # reads stay allowed. It runs on every attempt: a timestamp
                # retry is a fresh write, and the quarantine may latch while
                # the previous (venue-rejected, 10002) attempt was in flight.
                self.ensure_venue_writes_allowed(f"POST {endpoint}")
            headers = dict(base_headers)
            if auth:
                headers.update(self._sign_headers(payload or "", recv_window_ms))
            client = self._lease_http_client()
            try:
                res = client.request(
                    method_lc.upper(),
                    endpoint,
                    params=query or None,
                    content=content,
                    headers=headers,
                )
            except (httpx.TimeoutException, httpx.TransportError) as e:
                raise BybitConnectionError(f"Bybit HTTP transport error on {endpoint}: {e}") from e
            finally:
                self._release_http_client(client)
            try:
                envelope = res.json()
            except JSONDecodeError as e:
                raise BybitConnectionError(
                    f"Bybit returned non-JSON response on {endpoint} " f"(HTTP {res.status_code})"
                ) from e

            if not isinstance(envelope, dict):
                raise BybitConnectionError(
                    f"Bybit returned no response envelope on {endpoint} (HTTP {res.status_code})"
                )
            # Bybit answers every request it handled with an integer retCode.
            # Anything else (a gateway's own body, a mangled code) says nothing
            # of what it did with the request: neither a rejection nor a success.
            ret_code = envelope.get("retCode")
            if not isinstance(ret_code, int) or isinstance(ret_code, bool):
                raise BybitConnectionError(
                    f"Bybit returned no valid retCode ({ret_code!r}) on "
                    f"{endpoint} (HTTP {res.status_code})"
                )
            if ret_code == 0:
                return envelope.get("result") or {}
            if auth and ret_code == 10002 and attempt < timestamp_retries:
                recv_window_ms += TIMESTAMP_RECV_WINDOW_STEP_MS
                _log_timestamp_retry(endpoint, recv_window_ms)
                continue
            raise BybitAPIError(
                f"Bybit API error on {endpoint}: retCode={ret_code} " f"retMsg={envelope.get('retMsg', '')!r}",
                ret_code=ret_code,
                status_code=res.status_code,
            )
        raise AssertionError("Bybit timestamp retry loop exhausted without a response")

    async def _call(
        self,
        endpoint: str,
        params: dict[str, _JsonScalar] | None = None,
        *,
        method: str = "get",
        body: dict[str, _JsonScalar] | None = None,
        auth: bool = False,
    ) -> dict:
        """Async wrapper around the sync REST dispatcher.

        Offloading to a thread keeps the network call off the event loop
        without duplicating the signing / envelope logic in a second async
        client — the request rate of a single plugin instance is orders of
        magnitude below what :func:`asyncio.to_thread` can sustain. A GET is
        bounded by ``_READ_DEADLINE_S``: the orphaned worker thread finishes
        on its own request timeout and a concurrent fresh GET is safe.

        A signed POST awaited inside :func:`timestamp_retry_while` re-signs
        after a ``10002`` answer only while the gate holds, asked here on the
        event loop between the attempts, and asked again when the retry's
        worker is about to sign it (:meth:`_send_gated_attempt`).

        :raises BybitConnectionError: When a GET does not complete within
            ``_READ_DEADLINE_S``.
        """
        gate = _TIMESTAMP_RETRY_GATE.get()
        if gate is not None and auth and method.lower() == "post":
            loop = asyncio.get_running_loop()
            recv_window_ms = RECV_WINDOW_MS
            refusal: BybitAPIError | None = None
            for attempt in range(TIMESTAMP_RETRY_COUNT + 1):
                token = _SIGNED_ONCE_RECV_WINDOW.set(recv_window_ms)
                try:
                    return await asyncio.to_thread(
                        self._send_gated_attempt, loop, gate, refusal, endpoint, params,
                        method=method, body=body)
                except BybitAPIError as e:
                    if e.ret_code != 10002 or attempt == TIMESTAMP_RETRY_COUNT or not gate():
                        raise
                    refusal = e
                finally:
                    _SIGNED_ONCE_RECV_WINDOW.reset(token)
                recv_window_ms += TIMESTAMP_RECV_WINDOW_STEP_MS
                _log_timestamp_retry(endpoint, recv_window_ms)
            raise AssertionError("Bybit timestamp retry loop exhausted without a response")
        worker = asyncio.to_thread(
            self,
            endpoint,
            params,
            method=method,
            body=body,
            auth=auth,
        )
        if method.lower() != "get":
            return await worker
        try:
            return await asyncio.wait_for(worker, _READ_DEADLINE_S)
        except TimeoutError:
            raise BybitConnectionError(
                f"Bybit read {endpoint} did not complete within {_READ_DEADLINE_S:.0f}s"
            )

    def _send_gated_attempt(
        self,
        loop: asyncio.AbstractEventLoop,
        gate: Callable[[], bool],
        refusal: BybitAPIError | None,
        endpoint: str,
        params: dict[str, _JsonScalar] | None,
        *,
        method: str,
        body: dict[str, _JsonScalar] | None,
    ) -> dict:
        """Send one attempt of a signed POST of :meth:`_call`'s gated retry loop, in its worker.

        A retry (``refusal`` is the previous attempt's ``10002`` answer) asks
        the gate again right before it is signed: the worker may have waited
        for a free thread while the loop retired the write's position or a
        later write took the venue state over, and a retry signed then would
        be a fresh send of obsolete values. A gate that no longer holds leaves
        ``refusal`` as the answer.
        """
        if refusal is not None and not _asked_on_loop(loop, gate):
            raise refusal
        return self(endpoint, params, method=method, body=body, auth=True)

    def _sign_headers(
        self,
        payload: str,
        recv_window_ms: int = RECV_WINDOW_MS,
    ) -> dict[str, str]:
        """Build the ``X-BAPI-*`` header set for a signed request.

        :param payload: The urlencoded query string (GET) or the raw JSON
            body (POST) — the part after the fixed prefix in Bybit's
            signature recipe.
        :return: Headers carrying key, timestamp, recv window and signature.
        """
        assert self.config is not None
        timestamp = str(_epoch_ms())
        prefix = f"{timestamp}{self.config.api_key}{recv_window_ms}"
        signature = hmac.new(
            self.config.api_secret.encode(),
            (prefix + payload).encode(),
            hashlib.sha256,
        ).hexdigest()
        return {
            "X-BAPI-API-KEY": self.config.api_key,
            "X-BAPI-TIMESTAMP": timestamp,
            "X-BAPI-SIGN": signature,
            "X-BAPI-RECV-WINDOW": str(recv_window_ms),
        }

    def _close_http_client(self) -> None:
        """Drop the pooled HTTP client and close it once no request uses it (idempotent).

        The feed and the broker share the client, and the feed's reconnect
        retires it while broker reads run in worker threads: closing it at
        once would close their sockets under them (``ReadError: [Errno 9]
        Bad file descriptor`` on Linux). A request still holding a lease
        finishes on the retired client, which its last lease then closes;
        new requests build a fresh one.
        """
        with self._http_lock:
            client = self._http_client
            self._http_client = None
            if client is None or client in self._http_leases:
                return
        client.close()
