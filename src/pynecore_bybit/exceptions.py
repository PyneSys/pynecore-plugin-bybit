"""Bybit plugin exception hierarchy + ``retCode`` -> broker taxonomy mapping.

Provider-side failures subclass :class:`~pynecore.core.plugin.ProviderError`
so the ``pyne data`` CLI reports them as a clean one-line error instead of a
traceback, and so the live runner can classify transient faults through
:func:`~pynecore.core.plugin.is_retryable_provider_error`.

The broker mix-ins translate :class:`BybitAPIError` responses into the
:mod:`pynecore.core.broker.exceptions` taxonomy via
:func:`map_broker_error`; the code sets below carry only codes taken from
the official v5 error-code list, with the trade-path ones (170213 order-not-found,
170131 insufficient balance, 170141 duplicate clientOrderId) measured live
on the global demo on 2026-07-16. Unknown non-zero codes on an
order write default to :class:`ExchangeOrderRejectedError` — a safe
fail-closed reject, never a silent success.
"""

from pynecore.core.broker.exceptions import (
    AuthenticationError,
    BrokerError,
    ExchangeConnectionError,
    ExchangeOrderRejectedError,
    ExchangeRateLimitError,
    InsufficientMarginError,
)
from pynecore.core.plugin import ProviderError, is_retryable_provider_error


class BybitError(ProviderError):
    """Base class for every Bybit plugin exception."""


class BybitConnectionError(BybitError):
    """Transport-level failure (HTTP timeout, connection refused, WS drop).

    Retryable: the live runner waits and reconnects."""

    retryable = True


class BybitAdoptionBaselineError(BybitError):
    """The startup adoption baseline could not be committed.

    Raised from the engine-facing position read when the baseline's venue
    reads fail or its position snapshot never stabilizes. Returning an
    unbaselined snapshot instead would let the engine's ONE-SHOT startup
    adoption run without the fill cursors seeded; a later baseline retry
    would then seed any post-adoption fill's ``execId`` into the de-dup
    frontier without the engine ever booking it — silently losing the
    fill. Retryable: the read is idempotent, the engine parks the cycle
    and retries (startup fails loud, exactly like a failed position read).
    """

    retryable = True


class BybitPositionDataError(BybitError):
    """A position response contains an invalid numeric field.

    Position snapshots are exposure authority, so malformed or non-finite
    values must never degrade to an authoritative flat reading. Treat the
    snapshot as retryable input failure and leave the last valid state intact.
    """

    retryable = True


class BybitVenueTimeError(BybitError):
    """The venue's ``/v5/market/time`` answer holds no readable time.

    Raised by :meth:`~_PositionsMixin.fetch_venue_time`;
    the core counts it as a failed clock read, not as a transient fault.
    """


class BybitAPIError(BybitError):
    """The API answered with a non-zero ``retCode``.

    :ivar ret_code: The Bybit ``retCode`` value.
    :ivar status_code: The HTTP status of the answer, ``None`` when not known.
    """

    #: ``retCode`` values that signal a transient server-side condition —
    #: rate limiting (10006), internal errors (10016), timeouts (10000) and
    #: the WS/system-maintenance code (10018). Everything else is treated as
    #: a permanent request problem.
    _RETRYABLE_CODES = frozenset({10000, 10002, 10006, 10016, 10018})

    def __init__(self, message: str, *, ret_code: int, status_code: int | None = None):
        super().__init__(message)
        self.ret_code = ret_code
        self.status_code = status_code

    @property
    def retryable(self) -> bool:  # type: ignore[override]
        return self.ret_code in self._RETRYABLE_CODES


class BybitGonePositionWriteError(BybitAPIError):
    """A refusal of a trading-stop write whose position went while it was out.

    Any answered refusal, a "not modified" one (``34040``) included. The run
    saw the position the write addressed go before the answer came: the
    answer proves nothing of the position the venue holds now, whose trading
    stop may be a later write's, and the write changed nothing. Raised by
    :meth:`~_ExecutionMixin._post_trading_stop` in place of the venue's
    answer, with its ``retCode`` and message.
    """


class BybitOvertakenTradingStopRefusalError(BybitAPIError):
    """A refusal of a trading-stop write a later exit write took over while it was out.

    The refused write changed nothing, and the later write of the same
    position decides what it carries: the refusal says nothing of whether
    the position is protected. Among them a ``10002`` answer whose retry its
    gate refused (:func:`~pynecore_bybit.rest.timestamp_retry_while`).
    Raised by :meth:`~_ExecutionMixin._post_trading_stop` in place of the
    venue's answer, with its ``retCode`` and message, after the refusal's
    bookkeeping.
    """


class BybitTradingStopWriteUnknownError(BybitError):
    """A trading-stop write whose outcome is unknown: a server-side or transport failure.

    Raised by :meth:`~_ExecutionMixin._post_trading_stop` in place of the
    failure (chained as its cause).

    :ivar owner_write: The id of the exit write
        (:meth:`~_FailsafeMixin._owner_trading_stop`), for the readback and
        retry to tell whether it still holds the position's owner layer.
    :ivar superseded: The write no longer decides what the position carries:
        a later exit write took the owner layer over while it was out, or
        its position went. Neither its readback nor a resend applies to
        the position the venue holds now.
    :ivar ret_code: The ``retCode`` of a server-side failure; ``None`` for
        a transport failure.
    """

    def __init__(self, message: str, *, owner_write: int, superseded: bool,
                 ret_code: int | None = None):
        super().__init__(message)
        self.owner_write = owner_write
        self.superseded = superseded
        self.ret_code = ret_code


class BybitSymbolError(BybitError, ValueError):
    """The requested symbol could not be resolved to a tradable Bybit
    instrument in any supported category, or the instrument is not in
    ``Trading`` status.

    Also subclasses :class:`ValueError` so symbol-validation callers that
    catch ``ValueError`` keep routing it through their existing error path.
    """


class BybitUnsupportedTimeframeError(BybitError, ValueError):
    """Raised when the user-requested TradingView timeframe has no Bybit
    kline interval equivalent. Surfaced at startup so misconfigurations
    fail closed before the first REST call.

    Also subclasses :class:`ValueError` so timeframe-validation callers that
    catch ``ValueError`` keep routing it through their existing error path.
    """


# === retCode -> broker taxonomy ============================================

#: Credential-level rejects — terminal, reconnect cannot recover.
#: 10003 invalid API key, 10004 signature error, 10005 permission denied,
#: 10010 request IP not on the key's whitelist, 33004 API key expired
#: (the ~90-day demo-key expiry surfaces as this one).
AUTH_ERROR_CODES = frozenset({10003, 10004, 10005, 10010, 33004})

#: Rate-limit rejects — the caller should back off and retry.
RATE_LIMIT_CODES = frozenset({10006, 10018})

#: Insufficient balance/margin rejects — non-terminal intent-level rejects
#: the strategy can react to. 170131 is the spot "Balance insufficient"
#: code (verified live on the global demo); 110007 the derivatives
#: "available balance not enough" counterpart.
INSUFFICIENT_BALANCE_CODES = frozenset({170131, 110007})

#: "Order does not exist / already terminal" responses on cancel/amend —
#: benign no-ops under the idempotent cancel contract. 170213 spot
#: (verified live on the global demo), 110001 derivatives.
ORDER_NOT_FOUND_CODES = frozenset({170213, 110001})

#: Duplicate ``orderLinkId`` rejects — the idempotency dedup fired, the
#: original order landed. 170141 spot (measured live on the global demo:
#: "Duplicate clientOrderId."), 110072 derivatives (documented).
DUPLICATE_COID_CODES = frozenset({170141, 110072})

#: Server-side timeout / internal-error responses on a WRITE — ambiguous:
#: the request may have been booked before the error was produced, so the
#: dispatch paths must park these as disposition-unknown (and verify by
#: ``orderLinkId``) instead of treating them as a definitive reject.
#: 10000 "Server Timeout", 10016 "Server error".
AMBIGUOUS_DISPOSITION_CODES = frozenset({10000, 10016})


def is_benign_trading_stop_reject(exc: BybitAPIError) -> bool:
    """Whether a ``/v5/position/trading-stop`` reject is a benign no-op.

    Measured live on the global demo (2026-07-16):

    - Setting a level on a flat/vanished position rejects with the GENERIC
      parameter code 10001 and ``retMsg`` "can not set tp/sl/ts for zero
      position" — the leg is gone, the bracket is moot. The code alone is
      not safe to swallow (10001 also covers genuinely malformed
      requests), so the message is matched too.
    - Re-sending the current levels (idempotent re-amend, or clearing an
      already-clear bracket) rejects with 34040 "not modified".
    """
    if exc.ret_code == 34040:
        return True
    return is_trading_stop_zero_position_reject(exc)


def is_trading_stop_zero_position_reject(exc: BybitAPIError) -> bool:
    """Whether a trading-stop reject proves the addressed position is flat.

    The zero-position half of :func:`is_benign_trading_stop_reject`, split
    out for the netting attach path: there a vanished position is not a
    benign no-op but a moot exit (the engine skips the defensive close on
    the proven-flat signal), while 34040 "not modified" stays a plain
    idempotent success.
    """
    return exc.ret_code == 10001 and "zero position" in str(exc)


def is_trading_stop_level_crossed_reject(exc: BybitAPIError) -> bool:
    """Whether a trading-stop reject says the market already crossed the level.

    Bybit refuses a stop-loss or take-profit on the wrong side of the last
    price with the generic code 10001 and a ``retMsg`` naming ``base_price``
    (measured live on the global demo, 2026-10-13, BTCUSD inverse:
    "StopLoss:830533000 set for Buy position should lower than
    base_price:830529000??LastPrice"). The price moved through the level
    between the entry fill and the attach.
    """
    return exc.ret_code == 10001 and "base_price" in str(exc)


#: The conditional-order rejects of a trigger the last price already passed:
#: 110092 "expect Rising, but trigger_price <= current" (a buy stop), 110093
#: "expect Falling, but trigger_price >= current" (a sell stop). Measured on
#: the demo, 2026-11-23, SOLUSDT linear, ``triggerBy=LastPrice``.
TRIGGER_CROSSED_CODES = frozenset({110092, 110093})


def is_trigger_crossed_reject(exc: BybitAPIError) -> bool:
    """Whether an order create was refused because its trigger is already crossed."""
    return exc.ret_code in TRIGGER_CROSSED_CODES


#: Lower-cased ``retMsg`` phrases of a 10001 amend reject whose order already
#: matches the request (:func:`is_order_amend_unchanged_reject`).
_AMEND_UNCHANGED_PHRASES = ("order not modified", "order remains unchanged")


def is_order_amend_unchanged_reject(exc: BybitAPIError) -> bool:
    """Whether a ``/v5/order/amend`` reject means the order already matches.

    Re-sending an order's current price/qty rejects with the GENERIC
    parameter code 10001 and a ``retMsg`` saying so: "order not modified"
    on derivatives (measured live on the global demo, 2026-08-21, BTCUSD
    inverse exit amend), "The order remains unchanged as the parameters
    entered match the existing ones." on spot (bybit-spot cycle 454,
    2026-11-19, an ETHUSDT exit qty that rounds to the live one) — the
    order-amend equivalent of the trading-stop path's 34040. The amend's
    goal state already holds, so it is an idempotent success. The code
    alone is not safe to swallow (10001 also covers genuinely malformed
    requests), so the message is matched too.
    """
    message = str(exc).lower()
    return exc.ret_code == 10001 and any(
        phrase in message for phrase in _AMEND_UNCHANGED_PHRASES)


def is_reduce_only_zero_position_reject(exc: BybitAPIError) -> bool:
    """Whether a reduce-only order-create reject proves the position is flat.

    Measured live on the global demo (2026-07-20): a reduce-only exit /
    close leg dispatched against an already-flat position rejects with
    retCode 110017 and ``retMsg`` "current position is zero, cannot fix
    reduce-only order qty". The code alone is not safe to treat as
    proven-flat — 110017 also covers a reduce-only order whose quantity
    merely EXCEEDS a still-open position, where the position is NOT flat and
    a defensive close is still required — so the "position is zero" message
    is matched too (mirrors :func:`is_benign_trading_stop_reject`).
    """
    return exc.ret_code == 110017 and "position is zero" in str(exc)


def map_broker_error(exc: BybitAPIError) -> BrokerError | None:
    """Translate a Bybit ``retCode`` reject into the core broker taxonomy.

    Only the classes with an engine-visible semantic difference are mapped;
    ``None`` tells the caller to apply its context-specific default
    (typically :class:`ExchangeOrderRejectedError` on an order write).
    The not-found / duplicate code sets are NOT mapped here — those are
    control-flow signals the dispatch paths check explicitly.

    :param exc: The API error raised by the REST layer.
    :return: The mapped broker error, or ``None`` for the caller's default.
    """
    if exc.ret_code in AUTH_ERROR_CODES:
        return AuthenticationError(str(exc), reason=f"retCode={exc.ret_code}")
    if exc.ret_code in RATE_LIMIT_CODES:
        return ExchangeRateLimitError(str(exc), retry_after=1.0)
    if exc.ret_code == 10002:
        return ExchangeConnectionError(str(exc))
    if exc.ret_code in INSUFFICIENT_BALANCE_CODES:
        return InsufficientMarginError(str(exc))
    return None


def classify_read_error(exc: BybitError) -> BrokerError:
    """Map a REST failure on a venue READ into the broker taxonomy.

    Reads are idempotent, so everything transient collapses to
    :class:`ExchangeConnectionError` (the engine parks the cycle and
    retries next bar); credential/rate-limit rejects keep their
    specific classes via :func:`map_broker_error`.

    :param exc: The plugin error the read raised.
    :return: The broker-taxonomy error to raise in its place.
    """
    if isinstance(exc, BybitAPIError):
        mapped = map_broker_error(exc)
        if mapped is not None:
            return mapped
    return ExchangeConnectionError(str(exc))


def reject_error(exc: BybitAPIError) -> ExchangeOrderRejectedError:
    """Build the definitive order-reject for an unmapped trade ``retCode``."""
    return ExchangeOrderRejectedError(str(exc))


def traceback_wanted(exc: BaseException) -> bool:
    """Whether a swallowed venue-read failure should be logged with its traceback.

    A retryable transport fault (a dropped socket, a DNS miss, a venue 5xx) is
    fully described by its message — the endpoint and errno are in it, the
    HTTP-stack frames add nothing, and every traceback line inflates a live
    log's error count. An unclassified failure keeps the traceback that makes
    it debuggable.

    :param exc: The caught exception.
    :return: ``True`` when the log line should carry ``exc_info``.
    """
    return not is_retryable_provider_error(exc)
