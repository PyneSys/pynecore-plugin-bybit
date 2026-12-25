"""Static lookup tables, pure time helpers and exact decimal grid helpers
for the Bybit plugin.

Kept separate from ``provider.py`` so timeframe conversions and chunking
constants are reachable without importing the full provider mix-in. Internal
tuning knobs live here as module constants, deliberately NOT in the config
dataclass (see the ``config.py`` module docstring).
"""
import re
from datetime import UTC, datetime
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal
from hashlib import sha256
from typing import TYPE_CHECKING, NamedTuple

from pynecore.core.broker.models import LegType
from pynecore.core.broker.protection_guard import ProtectionLevels

if TYPE_CHECKING:
    from pynecore.core.broker.storage import OrderRow, SpotExecutionRow

    from .models import InstrumentInfo

# TradingView timeframe -> Bybit kline ``interval`` value. Bybit v5 serves
# minute intervals as plain numbers plus D/W/M; there is no 45-minute or
# 4-day bucket, so anything absent here is rejected at startup with
# ``BybitUnsupportedTimeframeError``.
TIMEFRAMES: dict[str, str] = {
    '1': '1',
    '3': '3',
    '5': '5',
    '15': '15',
    '30': '30',
    '60': '60',
    '120': '120',
    '240': '240',
    '360': '360',
    '720': '720',
    '1D': 'D',
    '1W': 'W',
    '1M': 'M',
}

TIMEFRAMES_INV: dict[str, str] = {v: k for k, v in TIMEFRAMES.items()}

# Bar duration in milliseconds per Bybit interval. ``M`` is absent on purpose:
# calendar months vary in length, use :func:`add_interval` /
# :func:`bar_close_ts` instead of a fixed step.
INTERVAL_MS: dict[str, int] = {
    '1': 60_000,
    '3': 180_000,
    '5': 300_000,
    '15': 900_000,
    '30': 1_800_000,
    '60': 3_600_000,
    '120': 7_200_000,
    '240': 14_400_000,
    '360': 21_600_000,
    '720': 43_200_000,
    'D': 86_400_000,
    'W': 604_800_000,
}

# ``GET /v5/market/kline`` serves at most this many candles per request.
KLINE_LIMIT: int = 1000

# Bybit v5 product categories the plugin serves. ``option`` is excluded:
# the kline endpoint does not accept it, so there is no data-provider path.
CATEGORY_SPOT: str = 'spot'
CATEGORY_LINEAR: str = 'linear'
CATEGORY_INVERSE: str = 'inverse'
CATEGORIES: tuple[str, ...] = (CATEGORY_SPOT, CATEGORY_LINEAR, CATEGORY_INVERSE)

# ``GET /v5/market/instruments-info`` page size (server maximum).
INSTRUMENTS_PAGE_LIMIT: int = 1000

# REST request timeout in seconds. Public market endpoints answer in well
# under a second; the generous value covers transient slowness without
# stalling the caller forever.
REST_TIMEOUT_S: float = 30.0

# ``X-BAPI-RECV-WINDOW`` for signed requests, in milliseconds.
RECV_WINDOW_MS: int = 5000

# Retries of a signed request the venue answered ``10002`` (the timestamp is
# outside the receive window), each with a fresh signature and the receive
# window widened by the step (milliseconds).
TIMESTAMP_RETRY_COUNT: int = 2
TIMESTAMP_RECV_WINDOW_STEP_MS: int = 2_500

# How far the venue clock can trail and lead the local clock (milliseconds).
# Bybit processes a signed request only while ``server_time - recv_window <=
# X-BAPI-TIMESTAMP < server_time + 1000``: a write the venue took was
# processed at a venue time after its local send time minus the first bound
# and before its local send time plus the widest receive window a retry
# sends, and a venue-clocked time seen in an answer or a push received at a
# local time lies before that local time plus the lead bound.
VENUE_CLOCK_TRAIL_MAX_MS: int = 1_000
VENUE_CLOCK_LEAD_MAX_MS: int = (RECV_WINDOW_MS
                                + TIMESTAMP_RETRY_COUNT * TIMESTAMP_RECV_WINDOW_STEP_MS)


class VenueClockBounds(NamedTuple):
    """How far the venue clock can trail and lead the local one, for one judgement (milliseconds).

    The stop-fill attribution compares venue-clocked execution times with
    local instants (a row's writing, a write's send and answer, a release)
    through these two bounds. The protocol proves the wide ones
    (:data:`VENUE_CLOCK_WIDE_BOUNDS`); a span of local time the core proved
    by measurement (:attr:`~BrokerPlugin.venue_clock_bound_ms`)
    narrows both (:func:`venue_clock_bounds`).

    :ivar trail_ms: How far the venue clock can trail the local one.
    :ivar lead_ms: How far the venue clock can lead the local one.
    """
    trail_ms: int
    lead_ms: int


#: The bounds the protocol proves (:data:`VENUE_CLOCK_TRAIL_MAX_MS`,
#: :data:`VENUE_CLOCK_LEAD_MAX_MS`): every judgement without a proven clock
#: uses them.
VENUE_CLOCK_WIDE_BOUNDS: VenueClockBounds = VenueClockBounds(VENUE_CLOCK_TRAIL_MAX_MS,
                                                             VENUE_CLOCK_LEAD_MAX_MS)


def venue_clock_bounds(bound_ms: int | None) -> VenueClockBounds:
    """The bounds of a judgement whose local span the core's clock hook answered ``bound_ms`` for.

    A proven bound narrows each wide bound to it, never widens one;
    ``None`` (no proof for the span) keeps :data:`VENUE_CLOCK_WIDE_BOUNDS`.
    """
    if bound_ms is None:
        return VENUE_CLOCK_WIDE_BOUNDS
    return VenueClockBounds(min(bound_ms, VENUE_CLOCK_TRAIL_MAX_MS),
                            min(bound_ms, VENUE_CLOCK_LEAD_MAX_MS))

# Outbound ``{"op": "ping"}`` cadence on WS connections. Bybit documents a
# 20-second ping recommendation; the server drops silent connections.
WS_PING_INTERVAL_S: float = 20.0

# Seconds of total inbound WS silence past which the stream is treated as
# half-open and force-closed. With pings answered every ~20 s, 60 s of
# silence means three missed pongs — a dead transport by Bybit's cadence.
WS_STALE_THRESHOLD_S: float = 60.0

# Unified trading account type — the only account type the broker mix-ins
# support (verified on the global demo: ``unifiedMarginStatus: 3``).
ACCOUNT_TYPE_UNIFIED: str = 'UNIFIED'

# ``GET /v5/execution/list`` accepts at most a 7-day ``startTime``/``endTime``
# window per request; the inventory catch-up walks longer gaps in windows of
# this size (milliseconds).
EXECUTION_WINDOW_MS: int = 7 * 86_400 * 1000

# ``GET /v5/execution/list`` page size (server maximum).
EXECUTION_PAGE_LIMIT: int = 100

# Overlap subtracted from the execution-history time cursor on every read
# (milliseconds). A time-scoped cursor can race a fill landing in the same
# millisecond as the previous read's newest row; the ledger dedups on
# ``execId``, so re-reading a short overlap is free and closes the race.
EXECUTION_CURSOR_OVERLAP_MS: int = 60_000

# Skew margin (ms) subtracted from a row's dispatch-start instant to open a
# per-order ``/v5/execution/list`` seed window. Generous enough to absorb
# clock skew + broker-clock vs local-clock offset + execution indexing lag;
# from that anchor the seed walks contiguous 7-day windows (the endpoint's
# span cap) up to the present, so even a GTC order that filled long after
# its creation has every ``execId`` collected.
EXECUTION_SINCE_SKEW_MS: int = 60_000

# Row ``extras`` key holding the wire-domain quantity this run's reducing
# fills (and the startup adoption clamp) netted out of an entry row. Netting
# lowers ``qty`` and ``filled_qty`` together: ``filled_qty`` stays the OWNED
# exposure and ``qty - filled_qty`` the working order's unfilled remainder,
# so a later execution of a still-working entry is booked, not dropped as
# already covered. Adding the offset back to ``filled_qty`` restores the
# venue order's cumulative executed quantity (:func:`venue_filled_qty`).
ENTRY_NETTED_QTY_EXTRA: str = 'netted_qty'

# Row ``extras`` flag of an entry row whose unfilled remainder was cancelled.
# The row has no working order left, so it is never tracked as one; it stays
# live and owns whatever the order executed until the venue's terminal order
# truth settles it (:data:`ENTRY_CANCEL_CUM_EXEC_EXTRA`).
ENTRY_REMAINDER_CANCELLED_EXTRA: str = 'remainder_cancelled'

# Row ``extras`` key of a remainder-cancelled entry: the venue's terminal
# ``cumExecQty`` (wire domain) the row's ``qty`` was normalized to. Absent
# while the executed quantity is unconfirmed (a REST cancel ACK carries no
# fill figure, and an execution may still be undelivered); the reconcile
# cadence then reads the order by ``orderLinkId`` until it is settled.
ENTRY_CANCEL_CUM_EXEC_EXTRA: str = 'cancel_cum_exec'

# Row ``extras`` key of an entry row whose terminal event (``cancelled`` /
# ``rejected``) went to the core without the venue's executed quantity
# (``ExchangeOrder.filled_qty_known=False``, nothing seen executed): the core
# kept the entry's mapping, legs and tentative state, and the same terminal
# event is owed again with the venue's figure. Payload: ``event_type`` and
# the push's ``cancel_type``. Cleared in the transaction that settles the
# row from the venue's ``cumExecQty``, after which the event goes out once.
ENTRY_TERMINAL_EVENT_OWED_EXTRA: str = 'terminal_event_owed'

# Row ``extras`` flag of an entry row the plugin handed to the engine's
# held-execution path (``BrokerPlugin.request_execution_hold``): its order
# ended at the venue, and what it executed is read back from the venue's
# history by the engine (``fetch_order_execution``), not delivered by the
# stream. The order has nothing left to vanish, so the disappearance pass
# leaves the row alone; it owns what the order executed once that is booked.
ENTRY_EXECUTION_HOLD_EXTRA: str = 'execution_hold'

# ``stopOrderType`` values a venue-materialised trading-stop execution can
# carry, mapped to the bracket leg they fire for. On a hedge account the
# bracket is a POSITION attribute (``/v5/position/trading-stop``): when it
# triggers, Bybit creates the closing market order ITSELF, with no
# ``orderLinkId`` and an ``orderId`` this run never journalled — so the
# dispatch-bookkeeping reverse map cannot see it and the bot's own
# protective close would be dropped as external activity (measured live:
# the S-X stop fired at 17:55, the fill was ignored twice, and the book
# stayed short 0.02 for 47 minutes, mis-sizing the next folded reversal).
# Only the ``Full``-mode types: the plugin writes every trading stop with
# ``tpslMode=Full``, so a ``PartialTakeProfit`` / ``PartialStopLoss`` fire
# is a stop someone else placed (measured: none of the 908 own venue
# bracket attributions in the lab journal carried a Partial type).
VENUE_STOP_ORDER_LEG: dict[str, LegType] = {
    'TakeProfit': LegType.TAKE_PROFIT,
    'StopLoss': LegType.STOP_LOSS,
    'TrailingStop': LegType.TRAILING_STOP,
}

# Journal event kind of one venue close of a handed-over entry's position
# delivered to the engine as the entry's close fill (``client_order_id`` =
# the entry row, payload ``exec_id`` and the wire-domain ``qty``). The
# adoption baseline folds a close that ran while the bot was down without an
# event; once the engine books the held entry's opening, its book holds what
# the venue closed meanwhile, so the close is delivered after the opening,
# once per ``execId``.
EXECUTION_HOLD_CLOSE_EVENT: str = 'execution_hold_close_delivered'

# Journal event kind of one close of the run's exposure that executed while
# the bot was down (an exit leg, a close, an own trading stop, a venue
# closeout), found by the adoption baseline and committed with it. The
# adopted position holds the close already; the record keeps the fill's
# figures, so it reaches the engine flagged as journaled before the restart
# until the engine has a receipt of it.
ADOPTED_CLOSE_EVENT: str = 'adopted_close_fill'

# Journal event kinds of the per-order fill recovery (the venue's
# ``cumExecQty`` of an order proves executions its row's cursor lacks). A
# target (``exchange_order_id`` = the venue ``orderId``, payload
# ``cum_exec_qty`` = the wire-domain goal) is written before the in-memory
# queue entry, in the transaction that retires the row when one does; a done
# record (same payload) is written once the executions are accounted. A
# restart reads the targets without a done record covering them: a row a
# process closed is not re-homed into the next one, so nothing else would
# ever read its order again.
FILL_RECOVERY_TARGET_EVENT: str = 'bybit_fill_recovery_target'
FILL_RECOVERY_DONE_EVENT: str = 'bybit_fill_recovery_done'

# Journal event of an owed terminal event (:data:`ENTRY_TERMINAL_EVENT_OWED_EXTRA`)
# that a delivery made ready (payload ``coid``, ``event_type``, the venue
# ``readback`` order object and the Pine ``identity``): the cancel settlement's
# history readback or a terminal ``order`` push with the figure. Written by
# :meth:`~pynecore_bybit.events._EventStreamMixin._deliver_owed_terminal_event`,
# the one place that clears the mark, in the transaction that settles the row. The settled
# row is read by nothing else again, so a restart re-delivers the ready events
# whose entry the engine still holds for its execution evidence
# (:meth:`~pynecore_bybit.reconcile._ReconcileMixin._owed_terminal_events_still_held`).
OWED_TERMINAL_EVENT_READY_EVENT: str = 'bybit_owed_terminal_event_ready'

# Row ``extras`` flag of an entry row the flat sweep closed: the venue showed
# the position flat (spot: the inventory below the least tradable quantity)
# while the row's fills were booked, so the position the entry opened has
# closed. Rows closed any other way (an exposure-netting FIFO consumption, a
# startup orphan pass, a disappearance verdict) do not carry it.
ENTRY_CLOSED_FLAT_EXTRA: str = 'closed_flat'

# Row ``extras`` key of a close row whose venue order ended: the venue's
# terminal ``orderStatus`` and ``cumExecQty`` (wire domain) it was settled
# from. Present only once the ending is journaled; it also makes the
# journaling idempotent across the ``order`` push and the reconcile backstop.
CLOSE_VENUE_END_EXTRA: str = 'venue_end'

# Row ``extras`` key of a row whose ``orderLinkId`` is the wire form
# (:func:`wire_link_id`) of a core client order id that does not fit Bybit's
# charset or length: the core's own id, which every order and fill event of
# the row reports as :attr:`~pynecore.core.broker.models.ExchangeOrder.client_order_id`.
# The core tells a netting close's fill from another close's by that id, also
# after a restart, so it is stored with the persist-first row.
CORE_CLIENT_ORDER_ID_EXTRA: str = 'core_coid'

# Audit event of a close row whose venue order ended after executing its whole
# quantity: the journal's completion event, written under the close's client
# order id with the venue's terminal ``cumExecQty`` in the payload. An ending
# with nothing or only part executed is journaled with the core's marks
# (:data:`~pynecore.core.broker.store_helpers.CLOSE_ENDED_UNFILLED_EVENT`,
# :data:`~pynecore.core.broker.store_helpers.CLOSE_ENDED_PARTIALLY_EVENT`).
CLOSE_EXECUTED_EVENT: str = 'confirmed'

# Row ``extras`` key holding every quantity (wire domain) the bot sent for a
# guarded resting order: its dispatch and each own amend, recorded before the
# request leaves. A venue view showing any other quantity was amended by
# someone else; an amend whose outcome stayed unknown is still the bot's own
# after a restart.
OWN_ORDER_QTYS_EXTRA: str = 'own_order_qtys'

# Bracket-ownership row ``extras`` key holding the trading stop's quantity in
# the wire domain (contracts on inverse). The row's own ``qty`` is the core's
# base quantity; a venue stop fire is split between the rows in wire units.
BRACKET_OWN_WIRE_QTY_EXTRA: str = 'wire_qty'

# Bracket-ownership row ``extras`` key: the epoch ms (local clock) the row's
# bracket has stood on the venue since, kept when the row is put back after a
# write that never took effect. Reopening a row restarts its
# ``created_ts_ms``, while the stop the venue carries is the one the row
# owned all along (:func:`bracket_stood_since_ms`).
BRACKET_OWN_STOOD_SINCE_EXTRA: str = 'stood_since_ms'

# Bracket-ownership row ``extras`` key: the epoch ms (local clock) a released
# row's bracket stood on the venue until, kept when the row is put back
# released after a write that never took effect. Closing the row again
# restarts its ``closed_ts_ms``, while the venue stopped carrying its bracket
# at the earlier release. ``0`` marks a row whose bracket never stood: its
# first attach never took effect (:func:`bracket_stood_until_ms`).
BRACKET_OWN_STOOD_UNTIL_EXTRA: str = 'stood_until_ms'

# Keyed store event holding, per superseded bracket-ownership row lifetime
# (keyed by :func:`bracket_lifetime_key`), the handover of a netting trading
# stop to the row of its replacement: a modify releases the old row right
# before the replacement's write leaves, while the venue carries the old stop
# until it takes that write. The payload names the position (``idx``), the
# replacement row's lifetime (``replacement``, its client order id, and
# ``replacement_since``, the time its bracket has stood since), the owner
# levels the superseded row's writer sent (``superseded``: take profit, stop
# loss, trailing distance) and those the replacement's write sends
# (``levels``), and ``until_ms``, the local time by which the venue was known
# to no longer carry the superseded row's levels (``None`` while pending).
# Scoped to the logical run, so a restart finds a handover an earlier process
# left pending.
BRACKET_HANDOVERS_EVENT: str = 'bybit_bracket_handovers'

# Keyed store event holding, per position (keyed by its ``positionIdx`` as
# text: ``'0'`` one-way, ``'1'`` / ``'2'`` the hedge legs), every trading-stop
# write the run's exits sent to it: ``writes``, a list of ``[write_id, sent_ms,
# answered_ms, take_profit, stop_loss, trailing, last_sent_ms, owners,
# prior, declared, sizes]``, oldest first (:class:`TradingStopWrite`): the write's own id
# within the record, when it left (local clock; journalled before it leaves),
# when the venue answered it as taken (``None`` while unknown), which of the
# three fields it puts on the position, the lifetimes
# (:func:`bracket_lifetime_key`) of the ownership rows whose bracket it
# attaches (none for a clear or a hedge leg's retirement), what the
# position carried for the run's exits right before it, as the protection
# guard's record of the position knew it landed (:class:`TradingStopPrior`:
# ``[[[holder, take_profit, stop_loss, trailing], ...], take_profit,
# stop_loss, trailing, at_ms]``, ``None`` when the guard knew none), and on a
# hedge leg, for each owner, the fields its own levels declare
# (``[[owner, take_profit, stop_loss, trailing], ...]``; a hedge write sends
# the leg's levels merged over every exit owning it), and for each owner the
# quantity its row held when the write left (``[[owner, qty, wire_qty], ...]``,
# the row's ``qty`` and its :data:`BRACKET_OWN_WIRE_QTY_EXTRA`, ``None``
# without one): a re-attach of the same row may change it. A write replaces
# the position's whole trading stop, whichever exit sent it: until the venue
# took it the position carries what stood before, and it took it no later than
# its answer plus :data:`VENUE_CLOCK_LEAD_MAX_MS` (venue clock). A write that
# never took effect is taken out again. Once answered, a write putting the same
# fields on for the same rows as the answered write right before it joins that
# one's entry: the earlier send, the earlier answer and the later send
# (``last_sent_ms``); which of two such writes the venue carries never changes
# what a fired stop is judged against. Native fail-safe writes are not listed:
# they send the owner levels of the newest exit write unchanged. Scoped to the
# logical run, so the writes of every process instance of it are one history.
TRADING_STOP_WRITES_EVENT: str = 'bybit_trading_stop_writes'

# The latest after a bracket-ownership row is written that the venue can
# answer the write putting its bracket on, when no write of the row was
# journalled (:data:`TRADING_STOP_WRITES_EVENT`; a row written before the
# journal held them): up to four requests run from the writing to that
# answer (a fail-safe write of the position awaited in front, the attach,
# and after an unknown outcome the readback and the retry), each in up to
# the timestamp retries' attempts, each attempt bounded by the per-phase
# timeouts (connect, write, read, pool) of :data:`REST_TIMEOUT_S`.
BRACKET_ATTACH_ANSWER_MAX_MS: int = 4 * (TIMESTAMP_RETRY_COUNT + 1) * 4 * int(REST_TIMEOUT_S * 1000)

# ``GET /v5/order/realtime`` page size (server maximum for one page).
OPEN_ORDERS_PAGE_LIMIT: int = 50

# Cadence of the reconcile pass piggybacked onto the ``watch_orders`` loop:
# spot runs the inventory reconcile (lease heartbeat + balance invariant),
# linear refreshes the venue position snapshot behind the flat sweep.
RECONCILE_CADENCE_S: float = 10.0

# Private-stream topics the broker mix-ins consume. The ``position`` topic
# is appended on the linear category only — spot has no position object.
PRIVATE_WS_TOPICS: tuple[str, ...] = ('order', 'execution', 'wallet')
PRIVATE_WS_TOPIC_POSITION: str = 'position'

# ``triggerDirection`` values of conditional (trigger) orders on the
# derivative categories: a buy stop triggers when the price RISES to the
# trigger, a sell stop when it FALLS — for entries and protective stops
# alike, the side determines the direction.
TRIGGER_DIRECTION_RISE: int = 1
TRIGGER_DIRECTION_FALL: int = 2

# Reconnect backoff schedule for the private WS (seconds); the last value
# repeats. The public stream's reconnects stay framework-driven — this is
# only for the plugin-owned private stream inside ``watch_orders``.
PRIVATE_WS_BACKOFF_S: tuple[float, ...] = (1.0, 2.0, 5.0, 10.0, 30.0)


# ``orderLinkId`` budget and charset (letters, digits, dash, underscore) —
# see the plugin's ``client_order_id_max_len`` declaration in ``_base.py``.
ORDER_LINK_ID_MAX_LEN: int = 36
_LINK_ID_INVALID = re.compile(r'[^A-Za-z0-9_-]')


def wire_link_id(coid: str) -> str:
    """Map a core client-order-id onto Bybit's ``orderLinkId`` charset.

    Bybit accepts up to 36 characters of letters, digits, dashes and
    underscores. Canonical dispatch ids already conform and pass through
    unchanged; the core one-way emulator's composed per-leg close ids
    (``{parent_coid}:{leg_id}``) carry a colon, which maps to an
    underscore. The mapping is deterministic, so a restart re-dispatch of
    the same emulator coid converges on the same wire id and the
    duplicate-reject + lookup path stays idempotent; canonical ids never
    contain an underscore, so a mapped id cannot collide with a
    directly-dispatched one. A (never expected) overlong result is
    shortened with a deterministic hash tail.
    """
    wire = _LINK_ID_INVALID.sub('_', coid)
    if len(wire) <= ORDER_LINK_ID_MAX_LEN:
        return wire
    digest = sha256(coid.encode('utf-8')).hexdigest()[:9]
    return f"{wire[:ORDER_LINK_ID_MAX_LEN - 10]}_{digest}"


def format_decimal(value: Decimal) -> str:
    """Serialize a decimal to Bybit's plain-string wire form.

    Exponent-free, trailing zeros stripped, ``-0`` collapsed — one value,
    one string, exactly the shape Bybit's JSON number-strings use.
    """
    if value == 0:
        return '0'
    text = format(value, 'f')
    if '.' in text:
        text = text.rstrip('0').rstrip('.')
    return text


def quantize_qty(qty: float, step_str: str) -> Decimal:
    """Floor ``qty`` onto the instrument's base-quantity grid, exactly.

    Uses the raw grid *string* (spot ``basePrecision`` / derivatives
    ``qtyStep``) so the arithmetic is exact for every grid Bybit quotes.
    Flooring (never rounding up) keeps a sell inside the held inventory
    and an entry inside the account's buying power.

    :param qty: Pine-side quantity (base units).
    :param step_str: Raw grid string from ``instruments-info``.
    :return: The floored quantity as an exact :class:`~decimal.Decimal`.
    """
    return _floor_to_step(Decimal(str(qty)), step_str)


def spot_executed_qty(fill: 'SpotExecutionRow', market: 'InstrumentInfo') -> Decimal:
    """The quantity the venue executed in a spot inventory ledger row.

    The ledger holds the base that moved, net of a fee charged in base.

    :param fill: The ledger row.
    :param market: The chart instrument.
    """
    moved = abs(Decimal(fill.base_delta))
    if fill.fee_currency != market.base_coin:
        return moved
    fee = Decimal(fill.fee_amount)
    return moved + fee if fill.side == 'buy' else moved - fee


def base_to_contracts(qty: float | Decimal, price: float | Decimal,
                      step_str: str) -> Decimal:
    """Map a Pine base-denominated quantity onto the inverse contract grid.

    Inverse order quantity is the USD notional in whole contracts
    (1 contract == 1 USD on the perpetuals), so ``contracts = qty * price``.
    Sizing at the reference price makes the venue's base-coin-settled PnL,
    marked at the exit price, equal the Pine-side linear ``qty * Δprice``
    accounting exactly: ``contracts*(1/entry - 1/exit)*exit ==
    qty*(exit - entry)``. Floors onto ``qtyStep`` like :func:`quantize_qty`.

    :param qty: Pine-side quantity (base units).
    :param price: Reference price (limit / trigger / last trade / position
        average — the caller picks the price the conversion must be exact at).
    :param step_str: Raw ``qtyStep`` string (``"1"`` on Bybit inverse).
    :return: The floored contract count as an exact :class:`~decimal.Decimal`.
    """
    qty_d = qty if isinstance(qty, Decimal) else Decimal(str(qty))
    price_d = price if isinstance(price, Decimal) else Decimal(str(price))
    return _floor_to_step(qty_d * price_d, step_str)


def base_to_contracts_reduce(qty: float | Decimal, price: float | Decimal,
                             step_str: str) -> Decimal:
    """Reduce-side sibling of :func:`base_to_contracts`: nearest grid multiple.

    Entry-side conversions floor (an open must stay inside the asked size
    and the buying power), but flooring a reduce accumulates dust: each
    partially-closing slice of a floored entry loses its own sub-contract
    remainder, and the base value of the final remainder — just under one
    contract — floors to ZERO, leaving a stranded venue contract no close
    can ever take back (measured on the inverse lane, 2026-08-21: a 305-
    contract entry closed 152+152, and the 1-contract residue's close
    converted to zero contracts forever). Rounding half-up makes the
    sequence self-correcting; the caller caps the result at the venue's
    current contract count, and the order is reduce-only besides, so the
    round-up can never grow exposure.
    """
    qty_d = qty if isinstance(qty, Decimal) else Decimal(str(qty))
    price_d = price if isinstance(price, Decimal) else Decimal(str(price))
    step = Decimal(step_str)
    if step <= 0:
        return qty_d * price_d
    return (qty_d * price_d / step).to_integral_value(ROUND_HALF_UP) * step


def contracts_to_base(contracts: float | Decimal, price: float | Decimal) -> float:
    """Value of an inverse-contract quantity in base coin at ``price``.

    The inverse of :func:`base_to_contracts` — used to report venue
    positions and fills back in the Pine base denomination
    (``base = contracts / price``).

    :param contracts: Contract count (USD notional).
    :param price: The price the conversion is anchored at (position average
        entry price for positions, execution price for fills).
    """
    contracts_d = contracts if isinstance(contracts, Decimal) else Decimal(str(contracts))
    price_d = price if isinstance(price, Decimal) else Decimal(str(price))
    return float(contracts_d / price_d)


def _floor_to_step(value: Decimal, step_str: str) -> Decimal:
    """Floor ``value`` onto the exact decimal grid of ``step_str``.

    The float-noise guard: a quantity that IEEE-754 arithmetic left a hair
    below a whole grid multiple — e.g. ``0.03 - 0.01 ==
    0.019999999999999997`` on a ``0.01`` grid, ratio ``1.9999999999999997``
    — must floor onto that multiple, not a full step below it. Snapping the
    ratio to nine decimals with ``ROUND_HALF_UP`` absorbs the representation
    error (tolerance ``5e-10`` of a step, far below any exchange grain)
    before the flooring ``ROUND_DOWN``, so a genuine sub-step remainder
    still floors down.
    """
    step = Decimal(step_str)
    if step <= 0:
        return value
    ratio = (value / step).quantize(Decimal('1e-9'), rounding=ROUND_HALF_UP)
    return ratio.to_integral_value(ROUND_DOWN) * step


def round_price(price: float, tick_str: str) -> Decimal:
    """Snap ``price`` to the instrument's tick grid (nearest, half up).

    :param price: Pine-side absolute price.
    :param tick_str: Raw ``priceFilter.tickSize`` string.
    :return: The snapped price as an exact :class:`~decimal.Decimal`.
    """
    tick = Decimal(tick_str)
    if tick <= 0:
        return Decimal(str(price))
    return (Decimal(str(price)) / tick).to_integral_value(ROUND_HALF_UP) * tick


def add_interval(ts: int, interval: str, n: int) -> int:
    """Return the epoch-milliseconds timestamp ``n`` bars after ``ts``.

    Fixed-length intervals advance arithmetically; calendar months advance
    on UTC month boundaries (Bybit ``M`` bars open on the first of the
    month, 00:00 UTC).

    :param ts: Bar-open epoch milliseconds (for ``M`` it must be a month start).
    :param interval: Bybit kline interval value.
    :param n: Number of bars to advance (may be 0).
    :return: Epoch milliseconds of the bar open ``n`` bars later.
    """
    step_ms = INTERVAL_MS.get(interval)
    if step_ms is not None:
        return ts + n * step_ms
    dt = datetime.fromtimestamp(ts / 1000.0, UTC)
    month_index = dt.year * 12 + (dt.month - 1) + n
    month_start = datetime(month_index // 12, month_index % 12 + 1, 1, tzinfo=UTC)
    return int(month_start.timestamp()) * 1000


def bar_close_ts(bar_start: int, interval: str) -> int:
    """Return the epoch-milliseconds close time of the bar opening at ``bar_start``.

    :param bar_start: Bar-open epoch milliseconds.
    :param interval: Bybit kline interval value.
    :return: Epoch milliseconds at which the bar closes (== next bar's open).
    """
    return add_interval(bar_start, interval, 1)


def venue_filled_qty(row: 'OrderRow') -> float:
    """The venue-domain fill cursor of a store row.

    The row's ``filled_qty`` plus the quantity netted out of it
    (:data:`ENTRY_NETTED_QTY_EXTRA`) — the figure comparable with the venue
    order's ``cumExecQty`` or its summed ``execQty``. Equal to
    ``filled_qty`` for a row nothing was netted from.

    :param row: The store row.
    :return: The order's cumulative executed quantity this run has booked
        (wire domain).
    """
    raw = (row.extras or {}).get(ENTRY_NETTED_QTY_EXTRA)
    try:
        netted = float(raw) if raw is not None else 0.0
    except (TypeError, ValueError):
        netted = 0.0
    return float(row.filled_qty) + netted


#: Protection-guard key prefix of a position trading stop; the suffix is the
#: ``positionIdx``.
TRADING_STOP_KEY_PREFIX = 'trading-stop:'


def bracket_stood_since_ms(row: 'OrderRow') -> int:
    """Epoch ms (local clock) a bracket-ownership row was persisted to own its bracket.

    The row is written before the write that puts its bracket on the venue
    leaves, so the bracket stood no earlier than this. It is the row's
    ``created_ts_ms`` unless the row carries an earlier start in
    :data:`BRACKET_OWN_STOOD_SINCE_EXTRA`.
    """
    since = (row.extras or {}).get(BRACKET_OWN_STOOD_SINCE_EXTRA)
    if isinstance(since, int) and not isinstance(since, bool) and 0 < since < row.created_ts_ms:
        return since
    return row.created_ts_ms


def bracket_stood_until_ms(row: 'OrderRow') -> int | None:
    """Epoch ms (local clock) a released bracket-ownership row's bracket stood until.

    ``None`` while the row is live. A released row's bracket stood until the
    row was closed, unless the row carries an earlier end in
    :data:`BRACKET_OWN_STOOD_UNTIL_EXTRA`: ``0`` when its bracket never
    stood on the venue at all.
    """
    if row.closed_ts_ms is None:
        return None
    until = (row.extras or {}).get(BRACKET_OWN_STOOD_UNTIL_EXTRA)
    if isinstance(until, int) and not isinstance(until, bool) and 0 <= until < row.closed_ts_ms:
        return until
    return row.closed_ts_ms


def bracket_wire_qty(row: 'OrderRow') -> float | None:
    """The wire quantity a bracket-ownership row records (:data:`BRACKET_OWN_WIRE_QTY_EXTRA`), ``None`` without one."""
    raw = (row.extras or {}).get(BRACKET_OWN_WIRE_QTY_EXTRA)
    return float(raw) if _is_number(raw) else None


def bracket_lifetime_key(row: 'OrderRow') -> str:
    """The key of one lifetime of a bracket-ownership row: its id and the time its bracket has stood since.

    An ownership id outlives a row: a hedge row's id is stable per exit and
    leg, and a restarted process re-dispatches a netting envelope under the
    same id, so the rows of several process instances of the run share it.
    Each of them stood from its own start (:func:`bracket_stood_since_ms`),
    which a put-back row keeps.
    """
    return f"{row.client_order_id}@{bracket_stood_since_ms(row)}"


class TradingStopWrite(NamedTuple):
    """One journalled trading-stop write of a position (:data:`TRADING_STOP_WRITES_EVENT`).

    :ivar write_id: The write's id within its record, unique there.
    :ivar sent_ms: When the write left (local clock).
    :ivar answered_ms: When the venue answered it as taken (local clock),
        ``None`` while unknown.
    :ivar fields: Whether it puts the take profit, the stop loss and the
        trailing stop on the position.
    :ivar last_sent_ms: When the last write this entry stands for left.
    :ivar owners: The lifetimes (:func:`bracket_lifetime_key`) of the
        ownership rows whose bracket it attaches.
    :ivar prior: What the position carried for the run's exits right before
        the write left; ``None`` when not known.
    :ivar declared: By owner, the fields its own levels declare, when they
        are not the write's (a hedge leg's write, merged over every exit
        owning the leg); an owner not listed declares the write's fields.
    :ivar sizes: By owner, the quantity its row held when the write left: the
        row's ``qty`` and its wire quantity
        (:data:`BRACKET_OWN_WIRE_QTY_EXTRA`, ``None`` without one).
    """
    write_id: int
    sent_ms: int
    answered_ms: int | None
    fields: tuple[bool, bool, bool]
    last_sent_ms: int
    owners: tuple[str, ...]
    prior: 'TradingStopPrior | None' = None
    declared: tuple[tuple[str, tuple[bool, bool, bool]], ...] = ()
    sizes: tuple[tuple[str, float, float | None], ...] = ()

    def as_list(self) -> list:
        """The journal form of the entry."""
        return [self.write_id, self.sent_ms, self.answered_ms, *self.fields,
                self.last_sent_ms, list(self.owners),
                None if self.prior is None else [
                    [[holder, *fields] for holder, fields in self.prior.holders],
                    *self.prior.fields, self.prior.at_ms],
                [[owner, *fields] for owner, fields in self.declared],
                [[owner, qty, wire] for owner, qty, wire in self.sizes]]

    def owner_fields(self, owner: str) -> tuple[bool, bool, bool]:
        """The fields ``owner``'s own levels declare in this write."""
        return dict(self.declared).get(owner, self.fields)

    def owner_size(self, owner: str) -> tuple[float, float | None] | None:
        """The quantity ``owner``'s row held when this write left, ``None`` when not journalled."""
        for key, qty, wire in self.sizes:
            if key == owner:
                return qty, wire
        return None


class TradingStopPrior(NamedTuple):
    """What a position carried for the run's exits right before a journalled write left.

    Read from the protection guard's record of the position's trading stop
    when the write is journalled, before the guard records the write itself:
    the levels of the newest write it knows landed, with no write of unknown
    outcome after it.

    :ivar holders: The lifetimes (:func:`bracket_lifetime_key`) of the
        ownership rows whose levels that write carried, each with the fields
        its own levels declared: on the one-way position the row of the exit
        that wrote it, on a hedge leg every live exit of the leg that stood
        by then (the core sends each write of a leg merged over all exits
        owning it); none for a clear or fail-safe levels only.
    :ivar fields: Whether the exits' own levels of that write (the owner
        layer, not a native fail-safe stop merged in) put the take profit,
        the stop loss and the trailing stop on the position.
    :ivar at_ms: The latest time the venue answered that write (local
        clock); ``0`` when the guard adopted the levels from a venue view.
    """
    holders: tuple[tuple[str, tuple[bool, bool, bool]], ...]
    fields: tuple[bool, bool, bool]
    at_ms: int


def _ms_or_none(raw: object) -> int | None:
    """A journalled epoch ms, ``None`` when absent or unreadable."""
    return raw if isinstance(raw, int) and not isinstance(raw, bool) else None


def trading_stop_writes(record: dict | None) -> list[TradingStopWrite]:
    """The readable writes of a :data:`TRADING_STOP_WRITES_EVENT` record, oldest first."""
    writes: list[TradingStopWrite] = []
    for item in (record or {}).get('writes') or ():
        if not isinstance(item, list) or len(item) != 11 or not isinstance(item[7], list) \
                or not isinstance(item[9], list) or not isinstance(item[10], list):
            continue
        prior = _trading_stop_prior(item[8])
        if item[8] is not None and prior is None:
            continue
        write_id, sent, last_sent = _ms_or_none(item[0]), _ms_or_none(item[1]), _ms_or_none(item[6])
        if write_id is None or sent is None or last_sent is None:
            continue
        answered = _ms_or_none(item[2])
        if item[2] is not None and answered is None:
            continue
        writes.append(TradingStopWrite(
            write_id, sent, answered, (item[3] is True, item[4] is True, item[5] is True),
            last_sent, tuple(owner for owner in item[7] if isinstance(owner, str)), prior,
            _owner_fields(item[9]), _owner_sizes(item[10])))
    return sorted(writes, key=lambda write: (write.sent_ms, write.write_id))


def _owner_fields(raw: list) -> tuple[tuple[str, tuple[bool, bool, bool]], ...]:
    """The readable ``[owner, take_profit, stop_loss, trailing]`` entries of a journalled list."""
    return tuple((entry[0], (entry[1] is True, entry[2] is True, entry[3] is True))
                 for entry in raw
                 if isinstance(entry, list) and len(entry) == 4 and isinstance(entry[0], str))


def _owner_sizes(raw: list) -> tuple[tuple[str, float, float | None], ...]:
    """The readable ``[owner, qty, wire_qty]`` entries of a journalled list."""
    return tuple((entry[0], float(entry[1]), None if entry[2] is None else float(entry[2]))
                 for entry in raw
                 if isinstance(entry, list) and len(entry) == 3 and isinstance(entry[0], str)
                 and _is_number(entry[1]) and (entry[2] is None or _is_number(entry[2])))


def _is_number(raw: object) -> bool:
    """Whether a journalled value is a number (not a bool)."""
    return isinstance(raw, (int, float)) and not isinstance(raw, bool)


def _trading_stop_prior(raw: object) -> TradingStopPrior | None:
    """The :class:`TradingStopPrior` of a journalled write; ``None`` when absent or unreadable."""
    if not isinstance(raw, list) or len(raw) != 5:
        return None
    holders, at_ms = raw[0], _ms_or_none(raw[4])
    if not isinstance(holders, list) or at_ms is None:
        return None
    return TradingStopPrior(_owner_fields(holders),
                            (raw[1] is True, raw[2] is True, raw[3] is True), at_ms)


def execution_sort_key(entry: dict) -> tuple[int, int]:
    """Sort key of an execution row: venue time, then ``seq``.

    Executions of one millisecond keep the venue's own order, which the
    position ledger needs to tell an add from a close at the same instant.
    """
    try:
        exec_ms = int(entry.get('execTime') or 0)
    except (TypeError, ValueError):
        exec_ms = 0
    try:
        seq = int(entry.get('seq') or 0)
    except (TypeError, ValueError):
        seq = 0
    return exec_ms, seq


def trading_stop_key(position_idx: int) -> str:
    """Guard key of the trading stop on one ``positionIdx``."""
    return f"{TRADING_STOP_KEY_PREFIX}{position_idx}"


def exit_leg_levels(leg_type: LegType, price: float) -> ProtectionLevels:
    """The protection one order-based exit leg carries.

    :param leg_type: :attr:`LegType.TAKE_PROFIT` (a limit at ``price``) or
        :attr:`LegType.STOP_LOSS` (a trigger at ``price``).
    :param price: The leg's limit / trigger price.
    """
    if leg_type is LegType.TAKE_PROFIT:
        return ProtectionLevels(limit=price)
    return ProtectionLevels(stop=price)


def trading_stop_levels(
        tp_price: float | None, sl_price: float | None,
        trail_distance: float | None,
) -> ProtectionLevels:
    """The protection one trading-stop write sets (``None``: cleared)."""
    return ProtectionLevels(
        stop=sl_price, limit=tp_price,
        trailing=trail_distance is not None,
        trail_distance=trail_distance,
    )
