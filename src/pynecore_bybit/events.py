"""Live order-event stream mix-in for the Bybit plugin (spot M2, linear M3,
inverse M4).

Implements :meth:`watch_orders` (``watch_orders = NATIVE``) over the private
WebSocket stream (``/v5/private``): the ``execution`` topic drives fills,
the ``order`` topic the created / cancelled / rejected transitions, both
translated into :class:`~pynecore.core.broker.models.OrderEvent` objects
with Pine identity reverse-mapped from the dispatch bookkeeping.

Division of labour between the two topics — deliberate, not redundant:

- **Fills come ONLY from ``execution``.** Its rows are per-execution
  slices with a stable ``execId``, exactly the incremental ``fill_qty`` +
  idempotency key the engine's duplicate-fill gate wants. Every fill is
  booked into the core spot-inventory ledger FIRST
  (:meth:`SpotInventoryManager.record_live_fill`, the outbox pattern) and
  emitted only when the ledger accepted it as new.
- **``order`` supplies the non-fill lifecycle** (created / cancelled /
  rejected). Its ``Filled`` / ``PartiallyFilled`` statuses are skipped —
  emitting them alongside the execution rows would double-apply fills.

The stream owns the private transport: it reconnects with bounded backoff
on any death and never raises for transient trouble — the engine's
``run_event_stream`` does not restart a failed stream, so an escaping
exception here would leave the bot fill-blind for the rest of the run.
The only deliberate raises are the manual-intervention signals
(:class:`~pynecore.core.broker.exceptions.BrokerManualInterventionError`
descendants: the inventory manager's conflict whose quarantine hook was
missing or failed, the disappearance tracker's unexpected cancel): the engine
latches the quarantine each one carries and opens the stream again, and the
process keeps running.

A per-category reconcile pass piggybacks on this loop at a fixed cadence,
mirroring the cTrader plugin's reconcile piggyback pattern: spot runs the
inventory reconcile (lease heartbeat + balance invariant + stream-gap
catch-up), the derivatives refresh the venue position snapshot behind the
entry-row flat sweep (the ``position`` WS topic keeps it fresh in
between).

Inverse execution pushes carry contract-denominated quantities: the
partial-vs-filled bookkeeping stays in that wire domain (it compares
exactly against the dispatched contracts), and the core-facing event
quantities convert to base at the dispatch's recorded anchor price — so a
full fill sums to exactly the base quantity the core dispatched. Each own
fill also folds into the inverse net-position mirror behind the
reduce-side conversions.
"""
import asyncio
import logging
from abc import ABC
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from decimal import Decimal
from time import monotonic, time as epoch_time
from typing import TYPE_CHECKING, NamedTuple

from pynecore.core.broker.exceptions import BrokerManualInterventionError
from pynecore.core.broker.models import (
    CANCEL_REASON_VENUE_OCA,
    CANCEL_REASON_VENUE_POSITION_CLEARED,
    CANCEL_REASON_VENUE_REDUCE_ONLY,
    CANCEL_REASON_VENUE_REJECTED,
    ExchangeOrder,
    LegType,
    OrderEvent,
    OrderStatus,
    OrderType,
)
from pynecore.core.broker.protection_guard import (
    POSITION_PROTECTION_LEVELS_EXTRA,
    PROTECTION_LEVELS_EXTRA,
)
from pynecore.core.broker.store_helpers import (
    BRACKET_OWN_STATE_RELEASED,
    CLOSE_ENDED_PARTIALLY_EVENT,
    CLOSE_ENDED_UNFILLED_EVENT,
    CLOSE_EXECUTED_QTY_KEY,
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    EXTRAS_KEY_BRACKET_OWN_LEG_ID,
    EXTRAS_KEY_BRACKET_OWN_STATE,
    STATE_BRACKET_OWN,
    iter_active_bracket_ownerships,
)
from pynecore.core.plugin import override

from ._base import _BybitBase
from .exceptions import BybitAdoptionBaselineError, BybitError, traceback_wanted
from .failsafe import _row_owns_field, _stand_intervals
from .protection import _ONE_WAY_IDX
from .helpers import (
    BRACKET_ATTACH_ANSWER_MAX_MS,
    BRACKET_OWN_STOOD_SINCE_EXTRA,
    BRACKET_OWN_STOOD_UNTIL_EXTRA,
    BRACKET_OWN_WIRE_QTY_EXTRA,
    CATEGORY_SPOT,
    CLOSE_EXECUTED_EVENT,
    CLOSE_VENUE_END_EXTRA,
    CORE_CLIENT_ORDER_ID_EXTRA,
    ENTRY_CANCEL_CUM_EXEC_EXTRA,
    ENTRY_CLOSED_FLAT_EXTRA,
    ENTRY_NETTED_QTY_EXTRA,
    ENTRY_REMAINDER_CANCELLED_EXTRA,
    ENTRY_TERMINAL_EVENT_OWED_EXTRA,
    EXECUTION_CURSOR_OVERLAP_MS,
    EXECUTION_PAGE_LIMIT,
    EXECUTION_SINCE_SKEW_MS,
    EXECUTION_WINDOW_MS,
    OWED_TERMINAL_EVENT_READY_EVENT,
    PRIVATE_WS_BACKOFF_S,
    PRIVATE_WS_TOPIC_POSITION,
    PRIVATE_WS_TOPICS,
    RECONCILE_CADENCE_S,
    VENUE_CLOCK_LEAD_MAX_MS,
    VENUE_CLOCK_TRAIL_MAX_MS,
    VENUE_CLOCK_WIDE_BOUNDS,
    TradingStopWrite,
    VenueClockBounds,
    trading_stop_writes,
    venue_clock_bounds,
    bracket_lifetime_key,
    bracket_stood_since_ms,
    bracket_stood_until_ms,
    execution_sort_key,
    venue_filled_qty,
)
from .state import _cum_exec_qty, _ended_cum_exec_qty, parse_exchange_order
from .ws import BybitWebSocket

if TYPE_CHECKING:
    from pynecore.core.broker.storage import OrderRow, SpotExecutionRow

    from .models import InstrumentInfo

logger = logging.getLogger(__name__)

#: ``order`` topic statuses translated to non-fill OrderEvents. Fill-type
#: statuses are absent on purpose — fills come from the execution topic.
_ORDER_STATUS_EVENTS = {
    'New': 'created',
    'Untriggered': 'created',
    'Cancelled': 'cancelled',
    'PartiallyFilledCanceled': 'cancelled',
    'Deactivated': 'cancelled',
    'Rejected': 'rejected',
}

def _venue_trimmed_qty(entry: dict, dispatched: float) -> float | None:
    """The size the venue cut an order down to, if it did.

    An execution row carries the order's own ``orderQty``; one below the
    dispatched size means the venue trimmed the order.

    :param entry: One execution row.
    :param dispatched: The wire-domain size this run dispatched.
    :return: The trimmed size, or ``None`` when the order kept its size or
        the row does not carry the field.
    """
    try:
        order_qty = float(entry.get('orderQty'))
    except (TypeError, ValueError):
        return None
    if not 0.0 < order_qty < dispatched - _FILL_EPS:
        return None
    return order_qty


#: ``cancelType`` values that mean the VENUE terminated the order (never a
#: user or operator action), mapped onto the engine's venue-driven cancel
#: reasons (the V5 ``cancelType`` enum):
#:
#: * ``CancelByReduceOnly``: a reduce-only order squeezed to nothing after
#:   the net position fell below the summed reduce-only quantity (measured
#:   live: a sibling bracket's SL fill shrank the shared inverse position
#:   and the venue amended this TP to the residual, then cancelled it).
#: * The OCO pair types: the sibling leg of a venue-linked pair triggered.
#: * The position-clearing types: the venue cleared the position the order
#:   worked on (TP/SL/trailing clear, liquidation and ADL preparation,
#:   settlement, delivery).
#: * The venue-refusal types: the venue terminated the order on its own
#:   rules (an unaffordable triggered order, margin and account checks,
#:   trading limits, rebalancing, an admin action, the disconnect-cancel
#:   protection).
#:
#: ``CancelByUser`` stays unmapped, and so does ``CancelBySmp``: self-match
#: prevention fires when another order of the same account crossed this
#: one — an order someone else placed.
_CANCEL_TYPE_REASONS = {
    'CancelByReduceOnly': CANCEL_REASON_VENUE_REDUCE_ONLY,
    'CancelByOCOTpCanceledBySlTriggered': CANCEL_REASON_VENUE_OCA,
    'CancelByOCOSlCanceledByTpTriggered': CANCEL_REASON_VENUE_OCA,
    'CancelByTpSlTsClear': CANCEL_REASON_VENUE_POSITION_CLEARED,
    'CancelByPrepareLiq': CANCEL_REASON_VENUE_POSITION_CLEARED,
    'CancelAllBeforeLiq': CANCEL_REASON_VENUE_POSITION_CLEARED,
    'CancelByPrepareAdl': CANCEL_REASON_VENUE_POSITION_CLEARED,
    'CancelAllBeforeAdl': CANCEL_REASON_VENUE_POSITION_CLEARED,
    'CancelBySettle': CANCEL_REASON_VENUE_POSITION_CLEARED,
    'CancelByDelivery': CANCEL_REASON_VENUE_POSITION_CLEARED,
    'CancelByCannotAffordOrderCost': CANCEL_REASON_VENUE_REJECTED,
    'CancelByPmTrialMmOverEquity': CANCEL_REASON_VENUE_REJECTED,
    'CancelByAccountBlocking': CANCEL_REASON_VENUE_REJECTED,
    'CancelByCrossSelfMuch': CANCEL_REASON_VENUE_REJECTED,
    'CancelByCrossReachMaxTradeNum': CANCEL_REASON_VENUE_REJECTED,
    'CancelByRebalance': CANCEL_REASON_VENUE_REJECTED,
    'CancelByAdmin': CANCEL_REASON_VENUE_REJECTED,
    'CancelByDCP': CANCEL_REASON_VENUE_REJECTED,
}

#: Small float slack when comparing cumulative fills against the dispatch
#: quantity — the quantities themselves come from exact decimal strings,
#: the slack only absorbs the float round-trip.
_FILL_EPS = 1e-9


#: Server pages drained per backfill window before the read is declared
#: inconclusive — mirrors the spot inventory port's page cap (200 pages x
#: 100 rows = 20k fills in one 7-day window, far beyond a single-symbol
#: bot's plausible fill rate; hitting it means the fail-closed path is the
#: honest answer).
_MAX_BACKFILL_WINDOW_PAGES = 200

#: Audit-event kind under which the durable derivative execution-backfill
#: watermark is persisted (read back at startup via
#: ``iter_events_by_kind_for_run_id`` — the storage layer's documented
#: activity-cursor rebuild mechanism).
_DERIV_EXEC_CURSOR_EVENT = 'deriv_exec_cursor'

#: ``stopOrderType`` values a venue-materialised trading-stop execution can
#: carry, mapped to the bracket leg they fire for. On a hedge account the
#: bracket is a POSITION attribute (``/v5/position/trading-stop``): when it
#: triggers, Bybit creates the closing market order ITSELF, with no
#: ``orderLinkId`` and an ``orderId`` this run never journalled — so the
#: dispatch-bookkeeping reverse map cannot see it and the bot's own
#: protective close would be dropped as external activity (measured live:
#: the S-X stop fired at 17:55, the fill was ignored twice, and the book
#: stayed short 0.02 for 47 minutes, mis-sizing the next folded reversal).
#: Only the ``Full``-mode types: the plugin writes every trading stop with
#: ``tpslMode=Full``, so a ``PartialTakeProfit`` / ``PartialStopLoss`` fire
#: is a stop someone else placed (measured: none of the 908 own venue
#: bracket attributions in the lab journal carried a Partial type).
_VENUE_STOP_ORDER_LEG = {
    'TakeProfit': LegType.TAKE_PROFIT,
    'StopLoss': LegType.STOP_LOSS,
    'TrailingStop': LegType.TRAILING_STOP,
}

#: A venue mechanism that closes the position on its own — a liquidation,
#: its takeover, auto-deleveraging, an admin close, a delivery — by
#: ``createType`` of a ``Trade`` execution or by ``execType``. Read at
#: adoption for the time the bot was down (:meth:`_unbooked_venue_closeouts`).
_VENUE_CLOSEOUT_CREATE_TYPES = frozenset({
    'CreateByLiq',
    'CreateByTakeOver_PassThrough',
    'CreateByAdl_PassThrough',
    'CreateByAdminClosing',
})
_VENUE_CLOSEOUT_EXEC_TYPES = frozenset({'AdlTrade', 'BustTrade', 'Delivery'})


def _handover_pending(handover: dict | None) -> bool:
    """Whether a trading-stop handover (:data:`~pynecore_bybit.helpers.BRACKET_HANDOVERS_EVENT`) is pending.

    A handover names its replacement row; until it records the time the
    venue was known to carry something else, the superseded stop may stand.
    """
    if handover is None or not handover.get('replacement'):
        return False
    until = handover.get('until_ms')
    return not isinstance(until, int) or isinstance(until, bool)


def _stand_order(row: 'OrderRow') -> tuple[int, int]:
    """Sort key of a bracket-ownership row: the time its bracket has stood since, then its writing."""
    return bracket_stood_since_ms(row), row.created_ts_ms


#: How far past this process's start an instant an earlier process of the run
#: recorded can lie (local clock): that process's clock led the venue's by
#: less than :data:`~pynecore_bybit.helpers.VENUE_CLOCK_TRAIL_MAX_MS` (the
#: venue refuses a request signed further ahead), it recorded the instant
#: before this process started, and the venue's clock then led this
#: process's by no more than :data:`~pynecore_bybit.helpers.VENUE_CLOCK_LEAD_MAX_MS`.
_EARLIER_PROCESS_REACH_MS = VENUE_CLOCK_TRAIL_MAX_MS + VENUE_CLOCK_LEAD_MAX_MS

#: The trading-stop field of a fired leg type, as the
#: :data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT` writes list them.
_LEG_FIELD = {LegType.TAKE_PROFIT: 0, LegType.STOP_LOSS: 1, LegType.TRAILING_STOP: 2}


def _bracket_end(
        row: 'OrderRow', handover: dict | None, bounds: VenueClockBounds,
) -> tuple[int, int | None] | None:
    """Until when the bracket of a released row can own a fire, on the venue clock.

    ``(released, possibly)``: the row's bracket stood until its release
    (:func:`~pynecore_bybit.helpers.bracket_stood_until_ms`, local clock: a
    row put back released keeps that end), and an execution up to
    ``possibly`` may have fired while the venue still carried it (``None``:
    no bound). The venue took the write that took the bracket off no later
    than its local answer plus the lead bound of ``bounds``. A row a modify
    superseded was released right before its replacement's write left: while
    the handover (:data:`~pynecore_bybit.helpers.BRACKET_HANDOVERS_EVENT`) is
    pending that write may still be taken, and once it is settled, its
    ``until_ms`` bounds the answer. Any other row was released once the
    write that took its bracket off was answered, or with no such write once
    its position went flat: its release bounds the answer.

    :return: ``None`` when the bracket never stood on the venue.
    """
    until = bracket_stood_until_ms(row)
    if until is None or until <= 0:
        return None
    if handover is not None and handover.get('replacement'):
        if _handover_pending(handover):
            return until, None
        return until, int(handover['until_ms']) + bounds.lead_ms
    return until, until + bounds.lead_ms


class _BracketStand(NamedTuple):
    """One row of the run whose bracket held a fired stop in one reading of it (:class:`_StopWorld`).

    :ivar representative: The row a claim is booked under.
    :ivar certain: Whether it held the execution in that reading, apart
        from the attach band (``banded``) and the band of a write that
        changed the fired field (``alone``).
    :ivar banded: Whether the run's writes surely put the fired field on
        while the venue may not have taken the first of them yet: the
        position then still carried what stood before.
    :ivar alone: Whether the venue may or may not have taken a write that
        took the fired field off the position or put it back: the fire is the
        run's when nothing else can have carried the field there.
    :ivar size: The representative's quantity when the execution fired, as
        its newest journalled write by then recorded it
        (:meth:`~pynecore_bybit.helpers.TradingStopWrite.owner_size`);
        ``None`` to read the row as it is.
    """
    representative: 'OrderRow'
    certain: bool
    banded: bool
    alone: bool
    size: tuple[float, float | None] | None = None


#: How the run's writes of a position held a fired field (:func:`_field_stand`):
#: whatever else stood on the position; unless what stood before them carried
#: it (:attr:`_BracketStand.banded`); only if nothing else can have carried it
#: (:attr:`_BracketStand.alone`); or for some venue clock offsets only.
_HOLD_SURE = 'sure'
_HOLD_BANDED = 'band'
_HOLD_ALONE = 'alone'
_HOLD_AMBIGUOUS = 'ambiguous'

#: A membership boundary's kind (:class:`_Boundary`): a row's writing, a
#: write of the row's exit changing whether its own levels declare the fired
#: field, a row's release.
_BOUNDARY_JOIN = 'join'
_BOUNDARY_DECLARE = 'declare'
_BOUNDARY_RELEASE = 'release'


#: The write id of the position's prior state as one write
#: (:func:`_position_hold`): no journalled write has it.
_PRIOR_WRITE_ID = -1


def _prior_write_id(at_ms: int) -> tuple[int, int]:
    """The identity a reading names the position's prior state answered at ``at_ms`` by (:func:`_field_stand`)."""
    return _PRIOR_WRITE_ID, at_ms


class _Boundary(NamedTuple):
    """A membership boundary of one row an execution may lie on either side of, by the venue clock bounds.

    :ivar at_ms: The local instant of the boundary: the row's writing, the
        send of the write changing its declaration, its release. The
        boundaries of one execution are passed in that order.
    :ivar key: The row's lifetime (:func:`~pynecore_bybit.helpers.bracket_lifetime_key`).
    :ivar kind: :data:`_BOUNDARY_JOIN`, :data:`_BOUNDARY_DECLARE` or
        :data:`_BOUNDARY_RELEASE`.
    :ivar write: The journalled write (``(sent_ms, write_id)``) the venue
        took on the far side of the boundary: the write changing the
        declaration, the one taking the row's bracket off; ``None`` when the
        journal does not show it.
    :ivar answered: Whether that write was answered: the venue took it no
        later than its answer plus the lead bound of the judgement
        (:class:`~pynecore_bybit.helpers.VenueClockBounds`).
    :ivar declared: For :data:`_BOUNDARY_DECLARE`, whether the row's own
        levels declare the fired field past it.
    """
    at_ms: int
    key: str
    kind: str
    write: tuple[int, int] | None
    answered: bool
    declared: bool = False


class _RowReading(NamedTuple):
    """Where one row stands against the boundaries of a fired stop (:func:`_stop_reading`).

    :ivar joined: Whether it was written by the execution; ``None`` when the
        execution lies within the venue clock bound of its writing.
    :ivar released: Whether it was released by the execution; ``None`` when
        the execution lies within the venue clock bound of its release.
    :ivar declared: Whether its own levels declared the fired field before
        its ``changes``.
    :ivar changes: Its writes within the venue clock bounds of the execution
        that changed whether it declares the fired field.
    :ivar attach: The journalled write (``(sent_ms, write_id)``) that put
        its bracket on the venue; ``None`` when the journal does not show it
        (:func:`_writing_unjournalled`).
    """
    joined: bool | None
    released: bool | None
    declared: bool
    changes: list[_Boundary]
    attach: tuple[int, int] | None


class _StopWorld(NamedTuple):
    """One reading of a fired stop: the run's brackets that held it, with the execution on one side of each boundary.

    :ivar groups: The brackets that held it (none: no row of the run).
    :ivar possible: Whether the run's writes may have carried the fired
        field in this reading (:func:`_field_stand`).
    """
    groups: list[_BracketStand]
    possible: bool


class _StopReading(NamedTuple):
    """Every reading of a fired stop the venue clock bounds leave open (:func:`_stop_reading`).

    :ivar worlds: One per side of the boundaries the execution lies within,
        the boundaries passed in their order.
    :ivar joined: Whether one of those boundaries is a row's writing.
    :ivar settled: Whether the journal shows every boundary's write
        answered, so a reading the run's writes cannot have carried the field
        in is impossible.
    :ivar unwritten: Whether one of those boundaries is the writing of a row
        whose writing the journal does not show
        (:func:`_writing_unjournalled`) and which may have put the fired field
        on then (:func:`_writing_may_have_declared`): whether it did is not
        known, so no reading tells whether it held the field from the writing.
    """
    worlds: list[_StopWorld]
    joined: bool
    settled: bool
    unwritten: bool = False


#: Why a reading booked what it did (:class:`_StopVerdict`).
_VERDICT_CLAIMED = 'claimed'
_VERDICT_NO_SHARE = 'no_share'
_VERDICT_NO_ROW = 'no_row'
_VERDICT_FAILSAFE_BAND = 'failsafe_band'
_VERDICT_BAND = 'band'
_VERDICT_SPLIT_REFUSED = 'split_refused'


class _StopVerdict(NamedTuple):
    """What a fired trading stop books (:meth:`_EventStreamMixin._venue_stop_verdict`).

    :ivar claims: ``(exit_id, from_entry, leg, claim_qty)`` per claim.
    :ivar ambiguous: Whether it is left to the disappearance reconcile.
    :ivar candidates: The rows the claims are booked under, in order.
    :ivar failsafe: The ``(exit_id, from_entry)`` of the native fail-safe
        stop claiming it, if that is what fired.
    :ivar excess: What it closed beyond the run's share.
    :ivar note: One of the ``_VERDICT_*`` reasons.
    :ivar detail: Detail for the log line.
    """
    claims: list[tuple[str, str | None, LegType, float]]
    ambiguous: bool
    candidates: 'list[OrderRow]'
    failsafe: tuple[str, str | None] | None
    excess: float
    note: str
    detail: str

    @property
    def booking(self) -> tuple:
        """What it books, to compare two readings by: the claims, ambiguity, fail-safe."""
        return (tuple((exit_id, from_entry, leg, round(qty, 9))
                      for exit_id, from_entry, leg, qty in self.claims),
                self.ambiguous, self.failsafe)


def _stop_reading(
        rows: 'list[OrderRow]', field: int, exec_ms: int, bounds: VenueClockBounds,
        handovers: dict[str, dict], histories: dict[int, list[TradingStopWrite]],
        legacy_answers: dict[str, int] | None = None,
) -> _StopReading:
    """The readings of which of ``rows`` held the fired ``field`` at ``exec_ms``.

    Membership is the set of rows the attribution saw when it judged the
    fire the moment it executed, read from the journal however late the fire
    is delivered: rows written by then, not yet released, whose own levels
    declared the fired field. What they declared is what their own levels
    put on in their newest journalled write by then
    (:meth:`~pynecore_bybit.helpers.TradingStopWrite.owner_fields`); before
    their first one what the position's prior state credits them with,
    else what the row declares.

    ``execTime`` is a venue-clocked stamp and the rows' writing, their
    writes and their release are local instants: the venue clock trails the
    local one by up to the trail bound of ``bounds`` and leads it by up to
    its lead bound (:class:`~pynecore_bybit.helpers.VenueClockBounds`). So
    an execution within those bounds of a boundary lies on either side of
    it (:class:`_Boundary`):

    * a row's writing: from the writing minus the trail bound on (the row is
      written before its attach leaves, and the venue takes that no earlier);
      from the writing on the row has joined;
    * a write of the row's exit changing whether it declares the field: from
      the write's send minus the trail bound to its answer plus the lead
      bound, without an answer for good;
    * a row's release: after it, up to the venue clock bound of
      :func:`_bracket_end`.

    Each side of each such boundary, passed in their local order, is a
    reading (:class:`_StopWorld`). The rows of one exit and leg are one
    bracket: only the newest of them that held it counts. A reading in which
    the run's writes cannot have carried the field (:func:`_field_stand`,
    the journal's writes taken or not taken as the reading's side of each
    boundary says) holds no bracket. An execution without a readable
    ``execTime`` (``exec_ms`` not positive) has one reading: the live rows
    declaring the field now, held when the position's newest writes carry it
    (within the attach band) and not otherwise, uncertain when they may or
    when a released row's handover is pending.

    :param bounds: The venue clock bounds of the judgement: the wide ones,
        or those the core proved for the local moments ``exec_ms`` can stand
        for (:meth:`~_EventStreamMixin._venue_clock_bounds`).
    :param histories: The journalled writes of every position, by
        ``positionIdx``.
    :param legacy_answers: By lifetime key, the latest time the venue answered
        a row written before the journal held its writes, when known
        (:func:`_legacy_write`).
    """
    legacy_answers = legacy_answers or {}
    own: dict[str, list[TradingStopWrite]] = {}
    held: dict[str, tuple[tuple[bool, bool, bool], int]] = {}
    for writes in histories.values():
        for write in writes:
            for owner in write.owners:
                own.setdefault(owner, []).append(write)
        prior = writes[0].prior if writes else None
        if prior is not None:
            held.update((holder, (fields, prior.at_ms)) for holder, fields in prior.holders)
    for writes in own.values():
        writes.sort(key=lambda each: (each.sent_ms, each.write_id))
    if exec_ms <= 0:
        return _undated_reading(rows, field, handovers, histories, own, legacy_answers)
    considered: list['OrderRow'] = []
    known: dict[str, _RowReading] = {}
    boundaries: list[_Boundary] = []
    unwritten = False
    for row in rows:
        key = bracket_lifetime_key(row)
        since = bracket_stood_since_ms(row)
        handover = handovers.get(key) if row.closed_ts_ms is not None else None
        end = None if row.closed_ts_ms is None else _bracket_end(row, handover, bounds)
        if row.closed_ts_ms is not None and end is None:
            continue
        if exec_ms < since - bounds.trail_ms:
            continue
        if end is not None and end[1] is not None and exec_ms > end[1]:
            continue
        writes = own.get(key, [])
        history = histories.get(_row_position_idx(row), [])
        considered.append(row)
        unjournalled = _writing_unjournalled(row, writes, history)
        joined: bool | None = True
        if exec_ms < since:
            joined = None
            first = writes[0] if writes else None
            boundaries.append(_Boundary(
                since, key, _BOUNDARY_JOIN,
                None if first is None else (first.sent_ms, first.write_id),
                first is not None and first.answered_ms is not None))
            unwritten = unwritten or (unjournalled and _writing_may_have_declared(
                row, field, writes, held.get(key)))
        released: bool | None = False
        if end is not None and exec_ms > end[0]:
            released = None
            removal = _bracket_removal(row, handover, history, own, rows)
            boundaries.append(_Boundary(
                end[0], key, _BOUNDARY_RELEASE,
                None if removal is None else (removal.sent_ms, removal.write_id),
                removal is not None and removal.answered_ms is not None
                and not _handover_pending(handover)))
        # What the row declared when it was written: its first journalled
        # write's own fields, else what it declares now.
        declared = (writes[0].owner_fields(key)[field] if writes and key not in held
                    else _row_fields(row)[field])
        changes: list[_Boundary] = []
        if key in held:
            fields, at_ms = held[key]
            sent_ms = min(at_ms, max(since, at_ms - BRACKET_ATTACH_ANSWER_MAX_MS))
            if fields[field] != declared:
                if exec_ms > at_ms + bounds.lead_ms:
                    declared = fields[field]
                elif exec_ms >= sent_ms - bounds.trail_ms:
                    changes.append(_Boundary(sent_ms, key, _BOUNDARY_DECLARE,
                                             _prior_write_id(at_ms), True, fields[field]))
        for write in writes:
            value = write.owner_fields(key)[field]
            if value == (changes[-1].declared if changes else declared):
                continue
            if exec_ms < write.sent_ms - bounds.trail_ms:
                break
            if write.answered_ms is not None and \
                    exec_ms > write.answered_ms + bounds.lead_ms:
                declared = value
                changes = []
                continue
            changes.append(_Boundary(write.sent_ms, key, _BOUNDARY_DECLARE,
                                     (write.sent_ms, write.write_id),
                                     write.answered_ms is not None, value))
        boundaries.extend(changes)
        attach = None if unjournalled or not writes else (writes[0].sent_ms, writes[0].write_id)
        known[key] = _RowReading(joined, released, declared, changes, attach)
    boundaries.sort(key=lambda boundary: (boundary.at_ms, boundary.key, boundary.kind))
    worlds = [_stop_world(considered, known, boundaries[:passed], boundaries[passed:], field,
                          exec_ms, bounds, histories, own, legacy_answers)
              for passed in range(len(boundaries) + 1)]
    return _StopReading(
        worlds, any(boundary.kind == _BOUNDARY_JOIN for boundary in boundaries),
        all(boundary.write is not None and boundary.answered
            for boundary in boundaries if boundary.kind != _BOUNDARY_JOIN), unwritten)


def _writing_unjournalled(
        row: 'OrderRow', writes: list[TradingStopWrite], history: list[TradingStopWrite],
) -> bool:
    """Whether the journal does not show the write that put a row's bracket on the venue.

    ``writes`` are the row's own journalled writes, ``history`` its
    position's. A row without one stood by a write the journal missed; one
    standing before the position's first journalled write that knew what the
    position carried right before it
    (:class:`~pynecore_bybit.helpers.TradingStopPrior`) stood by a write sent
    before the journal held them, unless that write attached it after the
    prior state landed (the rows :func:`_position_hold` counts a write for).
    What its levels put on then is not known: its own levels and its
    journalled writes show only what it declared later.
    """
    if not writes:
        return True
    first = history[0] if history else None
    prior = first.prior if first is not None else None
    if first is None or prior is None:
        return False
    since = bracket_stood_since_ms(row)
    return since <= first.sent_ms and not (
        bracket_lifetime_key(row) in first.owners and since > prior.at_ms)


def _writing_may_have_declared(
        row: 'OrderRow', field: int, writes: list[TradingStopWrite],
        held: tuple[tuple[bool, bool, bool], int] | None,
) -> bool:
    """Whether a row's writing the journal does not show (:func:`_writing_unjournalled`) may have put ``field`` on.

    On a hedge leg every journalled write records each owner's own levels
    (:meth:`~pynecore_bybit.helpers.TradingStopWrite.owner_fields`) and the
    position's prior state credits each standing exit with its own
    (:class:`~pynecore_bybit.helpers.TradingStopPrior`): the row put the field
    on only if its own levels declare it now, in one of its journalled writes
    or in that credit. On the one-way position a write records only the
    whole trading stop of the exit that sent it, and the prior state credits
    only the exit whose write landed last, with no way to tell its attach
    from a later modify of it: what the row put on when it was written is
    not known for any field.

    :param writes: The row's own journalled writes.
    :param held: What the position's prior state credits the row with, and
        when it landed; ``None`` without a credit.
    """
    if _row_position_idx(row) == _ONE_WAY_IDX:
        return True
    key = bracket_lifetime_key(row)
    return (_row_fields(row)[field]
            or any(write.owner_fields(key)[field] for write in writes)
            or (held is not None and held[0][field]))


def _stop_world(
        rows: 'list[OrderRow]', known: dict[str, _RowReading],
        passed: list[_Boundary], ahead: list[_Boundary], field: int, exec_ms: int,
        bounds: VenueClockBounds, histories: dict[int, list[TradingStopWrite]],
        own: dict[str, list[TradingStopWrite]], legacy_answers: dict[str, int],
) -> _StopWorld:
    """The reading of a fired stop with the boundaries ``passed`` behind the execution and those ``ahead`` not.

    One consistent state of the venue: the writes of the boundaries
    ``passed`` taken by the execution, those ``ahead`` not. The venue takes a
    position's writes in the order they left, so a row whose bracket a
    journalled write put on the venue after one the reading has not taken
    yet did not stand then, though it was written: it is no member. See
    :func:`_stop_reading`.
    """
    behind = set(passed)
    taken = frozenset(boundary.write for boundary in passed
                      if boundary.kind != _BOUNDARY_JOIN and boundary.write is not None)
    untaken = frozenset(boundary.write for boundary in ahead
                        if boundary.kind != _BOUNDARY_JOIN and boundary.write is not None)
    members: dict[tuple, 'OrderRow'] = {}
    for row in sorted(rows, key=_stand_order):
        reading = known[bracket_lifetime_key(row)]
        declared = reading.declared
        redeclared = False
        for change in reading.changes:
            if change in behind:
                declared = change.declared
                redeclared = True
        joined = reading.joined
        if joined is None:
            joined = any(boundary.kind == _BOUNDARY_JOIN and boundary.key
                         == bracket_lifetime_key(row) for boundary in passed)
        released = reading.released
        if released is None:
            released = any(boundary.kind == _BOUNDARY_RELEASE and boundary.key
                           == bracket_lifetime_key(row) for boundary in passed)
        if not joined or released or not declared:
            continue
        if not redeclared and reading.attach is not None:
            sent = {(write.sent_ms, write.write_id)
                    for write in histories.get(_row_position_idx(row), [])}
            if any(write in sent and write < reading.attach for write in untaken):
                continue
        members[(row.pine_entry_id, row.from_entry, _row_position_idx(row))] = row
    groups: list[_BracketStand] = []
    possible = False
    for idx in sorted({_row_position_idx(row) for row in rows}):
        standing = [row for row in members.values() if _row_position_idx(row) == idx]
        hold = _position_hold(
            standing or [row for row in rows if _row_position_idx(row) == idx],
            [row for row in rows if _row_position_idx(row) == idx], histories.get(idx, []),
            own, field, exec_ms, bounds, legacy_answers, taken, untaken)
        if hold is None:
            continue
        possible = True
        for row in standing:
            key = bracket_lifetime_key(row)
            sent = [write for write in own.get(key, []) if write.sent_ms <= exec_ms]
            groups.append(_BracketStand(
                row, True, hold == _HOLD_BANDED, hold in (_HOLD_ALONE, _HOLD_AMBIGUOUS),
                sent[-1].owner_size(key) if sent else None))
    return _StopWorld(sorted(groups, key=lambda group: _stand_order(group.representative)),
                      possible)


def _undated_reading(
        rows: 'list[OrderRow]', field: int, handovers: dict[str, dict],
        histories: dict[int, list[TradingStopWrite]], own: dict[str, list[TradingStopWrite]],
        legacy_answers: dict[str, int],
) -> _StopReading:
    """The one reading of a fired stop without a readable ``execTime`` (see :func:`_stop_reading`)."""
    live = [row for row in rows if row.closed_ts_ms is None and _row_fields(row)[field]]
    pending = [row for row in rows if row.closed_ts_ms is not None and _row_fields(row)[field]
               and _handover_pending(handovers.get(bracket_lifetime_key(row)))]
    groups: list[_BracketStand] = []
    for idx in sorted({_row_position_idx(row) for row in live + pending}):
        standing = [row for row in live + pending if _row_position_idx(row) == idx]
        hold = _position_hold(standing, [row for row in rows if _row_position_idx(row) == idx],
                              histories.get(idx, []), own, field, 0, VENUE_CLOCK_WIDE_BOUNDS,
                              legacy_answers)
        if hold is None:
            continue
        certain = hold != _HOLD_AMBIGUOUS and not any(
            row in pending for row in standing)
        groups.extend(_BracketStand(row, certain, certain and hold == _HOLD_BANDED, False)
                      for row in standing if row in live or not certain)
    return _StopReading([_StopWorld(sorted(groups, key=lambda group: _stand_order(
        group.representative)), bool(groups))], False, False)


def _bracket_removal(
        row: 'OrderRow', handover: dict | None, history: list[TradingStopWrite],
        own: dict[str, list[TradingStopWrite]], rows: 'list[OrderRow]',
) -> TradingStopWrite | None:
    """The journalled write that took a released row's bracket off the venue, ``None`` when not shown.

    A row a modify superseded was released right before its replacement's
    write left (:data:`~pynecore_bybit.helpers.BRACKET_HANDOVERS_EVENT`):
    that write, the replacement's first. Any other row was released once the
    write taking its bracket off was answered: the position's newest write
    sent by the release that the row does not own.
    """
    key = bracket_lifetime_key(row)
    if handover is not None and handover.get('replacement'):
        replacement = f"{handover['replacement']}@{handover.get('replacement_since')}"
        writes = own.get(replacement, [])
        return writes[0] if writes and any(
            bracket_lifetime_key(other) == replacement for other in rows) else None
    until = bracket_stood_until_ms(row)
    sent = [write for write in history
            if until is not None and write.sent_ms <= until and key not in write.owners]
    return max(sent, key=lambda each: (each.sent_ms, each.write_id)) if sent else None


def _sized(row: 'OrderRow', size: tuple[float, float | None] | None) -> 'OrderRow':
    """``row`` holding the quantity ``size`` (``qty``, wire quantity) instead of its own; ``row`` itself without one."""
    if size is None:
        return row
    extras = {key: value for key, value in (row.extras or {}).items()
              if key != BRACKET_OWN_WIRE_QTY_EXTRA}
    if size[1] is not None:
        extras[BRACKET_OWN_WIRE_QTY_EXTRA] = size[1]
    return replace(row, qty=size[0], extras=extras)


def _overwritten_lifetimes(
        rows: 'list[OrderRow]', histories: dict[int, list[TradingStopWrite]],
) -> 'list[OrderRow]':
    """The earlier lifetimes of ownership rows a later lifetime of the same id overwrote, rebuilt released.

    An exit attached again under the id of a released row (its pinned
    dispatch anchor) writes that row anew: the earlier lifetime then lives
    on only as the owner of its journalled writes
    (:data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`, keyed by
    :func:`~pynecore_bybit.helpers.bracket_lifetime_key`). Each such owner
    no row of ``rows`` holds is rebuilt from a row of its id: standing from
    its lifetime's start, released when the venue answered the first write
    of its position after its own last one that it does not own (the row is
    released once the write taking it off was answered), else right before
    the id's next lifetime started.
    """
    keys = {bracket_lifetime_key(row) for row in rows}
    by_id: dict[str, list['OrderRow']] = {}
    for row in rows:
        by_id.setdefault(row.client_order_id, []).append(row)
    rebuilt: list['OrderRow'] = []
    for writes in histories.values():
        owners = {owner for write in writes for owner in write.owners} - keys
        for owner in sorted(owners):
            coid, _, raw_since = owner.rpartition('@')
            if not raw_since.isdigit() or coid not in by_id:
                continue
            since = int(raw_since)
            later = [row for row in by_id[coid] if bracket_stood_since_ms(row) > since]
            if not later:
                continue
            template = min(later, key=bracket_stood_since_ms)
            last_own = max((write.sent_ms, write.write_id) for write in writes
                           if owner in write.owners)
            removal = [write.answered_ms for write in writes
                       if (write.sent_ms, write.write_id) > last_own
                       and owner not in write.owners and write.answered_ms is not None]
            end = min([*removal, bracket_stood_since_ms(template) - 1])
            if end < since:
                continue
            extras = {key: value for key, value in (template.extras or {}).items()
                      if key not in (BRACKET_OWN_STOOD_SINCE_EXTRA, BRACKET_OWN_STOOD_UNTIL_EXTRA)}
            extras[EXTRAS_KEY_BRACKET_OWN_STATE] = BRACKET_OWN_STATE_RELEASED
            rebuilt.append(replace(template, created_ts_ms=since, updated_ts_ms=end,
                                   closed_ts_ms=end, extras=extras))
            keys.add(owner)
    return rebuilt


def _row_position_idx(row: 'OrderRow') -> int:
    """The ``positionIdx`` a bracket-ownership row's bracket stands on (its leg id)."""
    try:
        return int(str((row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_LEG_ID)))
    except ValueError:
        return 0


def _position_hold(
        standing: 'list[OrderRow]', rows: 'list[OrderRow]', history: list[TradingStopWrite],
        own: dict[str, list[TradingStopWrite]], field: int, exec_ms: int,
        bounds: VenueClockBounds, legacy_answers: dict[str, int],
        taken: frozenset[tuple[int, int]] = frozenset(),
        untaken: frozenset[tuple[int, int]] = frozenset(),
) -> str | None:
    """How the run's trading stop of one position held the fired ``field`` at ``exec_ms``.

    Judged by :func:`_field_stand` with the venue clock ``bounds`` over the
    position's writes from the time
    the oldest ``standing`` row's bracket has stood since. What the history
    does not show counts as one write each: a row without a journalled
    write adds the write its bracket stood by (:func:`_legacy_write`). When
    the position's first journalled write falls in that span and knew what
    the position carried right before it
    (:class:`~pynecore_bybit.helpers.TradingStopPrior`), every row whose
    bracket stood before that write adds its write too (not one that write
    attaches and that stood only after the venue answered the prior state:
    it has no past the history misses), and the prior state
    counts as the newest write before it: the exits' own fields of the write
    that put it there, answered when the guard learnt it landed. When that
    write left is not known, only that it left after the rows' writes and
    no earlier than :data:`~pynecore_bybit.helpers.BRACKET_ATTACH_ANSWER_MAX_MS`
    before its answer: until the venue surely took it, what the rows' writes
    put on may still have stood; after that, the prior state alone.
    Without an ``execTime`` the fire is placed nowhere: the field is held
    within the attach band when the newest writes carry it, possibly
    otherwise. ``taken`` and ``untaken`` are journalled writes (``(sent_ms,
    write_id)``) the venue took, and had not taken, by the execution in the
    reading judged (:func:`_field_stand`). One of them that left before that
    span bounds it from outside: taken, it is behind every write of the span;
    not taken, none of the span's writes, which left after it, was taken
    either.
    """
    start = min(bracket_stood_since_ms(row) for row in standing)
    writes = [write for write in history if write.sent_ms >= start]
    earlier = {(write.sent_ms, write.write_id) for write in history if write.sent_ms < start}
    if untaken & earlier:
        untaken = untaken | {(write.sent_ms, write.write_id) for write in writes}
    taken = taken - earlier
    untaken = untaken - earlier
    first = history[0] if history and history[0].sent_ms >= start else None
    prior = first.prior if first is not None else None
    legacy: list[TradingStopWrite] = []
    for row in rows:
        key = bracket_lifetime_key(row)
        since = bracket_stood_since_ms(row)
        if since < start or (own.get(key) and (
                prior is None or first is None or since > first.sent_ms
                or (key in first.owners and since > prior.at_ms))):
            continue
        legacy.append(_legacy_write(row, legacy_answers.get(key)))
    writes.extend(legacy)
    if prior is not None:
        sent = min(prior.at_ms, max([prior.at_ms - BRACKET_ATTACH_ANSWER_MAX_MS,
                                     *(write.sent_ms for write in legacy)]))
        writes.append(TradingStopWrite(
            _PRIOR_WRITE_ID, sent, prior.at_ms, prior.fields, sent,
            tuple(key for key, _ in prior.holders)))
    if exec_ms <= 0:
        newest = _field_stand(writes, field, 2 ** 62, bounds)
        if newest == _HOLD_SURE:
            return _HOLD_BANDED
        return _HOLD_AMBIGUOUS if any(write.fields[field] for write in writes) else None
    return _field_stand(writes, field, exec_ms, bounds, taken, untaken)


def _row_fields(row: 'OrderRow') -> tuple[bool, bool, bool]:
    """Which trading-stop fields a bracket-ownership row declares now (:data:`_LEG_FIELD`).

    Read by :func:`~pynecore_bybit.failsafe._row_owns_field`.
    """
    return (_row_owns_field(row, LegType.TAKE_PROFIT), _row_owns_field(row, LegType.STOP_LOSS),
            _row_owns_field(row, LegType.TRAILING_STOP))


def _legacy_write(row: 'OrderRow', answered_ms: int | None) -> TradingStopWrite:
    """The one write a row's bracket stood by before its first journalled write counts as.

    The fields the row declares, sent at its writing and answered by the
    time the guard record on the row shows a write of it landed
    (``answered_ms``, see :func:`_legacy_write_answers`),
    else within :data:`~pynecore_bybit.helpers.BRACKET_ATTACH_ANSWER_MAX_MS`.
    """
    since = bracket_stood_since_ms(row)
    latest = since + BRACKET_ATTACH_ANSWER_MAX_MS
    answered = latest if answered_ms is None else max(since, min(answered_ms, latest))
    return TradingStopWrite(0, since, answered, _row_fields(row),
                            since, (bracket_lifetime_key(row),))


def _legacy_write_answers(rows: 'list[OrderRow]') -> dict[str, int]:
    """By lifetime key, the latest time a write of each row was answered, as its guard record shows.

    The protection guard persists its record of a key on the row the
    levels belong to (:data:`~pynecore.core.broker.protection_guard.PROTECTION_LEVELS_EXTRA`,
    or the position-scoped key's): a record holding a landed write
    (``confirmed``) was last written (``written_at``) no earlier than that
    write's answer. Read for the rows written before the journal held
    their writes (:func:`_legacy_write`), whose answer is otherwise only
    bounded by :data:`~pynecore_bybit.helpers.BRACKET_ATTACH_ANSWER_MAX_MS`.
    """
    answers: dict[str, int] = {}
    for row in rows:
        extras = row.extras or {}
        for name in (PROTECTION_LEVELS_EXTRA, POSITION_PROTECTION_LEVELS_EXTRA):
            record = extras.get(name)
            if not isinstance(record, dict) or record.get('confirmed') is None:
                continue
            written_at = record.get('written_at')
            if isinstance(written_at, (int, float)) and not isinstance(written_at, bool) \
                    and written_at > 0:
                answered = int(written_at * 1000) + 1
                key = bracket_lifetime_key(row)
                answers[key] = min(answers.get(key, answered), answered)
    return answers


def _field_stand(
        writes: list[TradingStopWrite], field: int, exec_ms: int, bounds: VenueClockBounds,
        taken: frozenset[tuple[int, int]] = frozenset(),
        untaken: frozenset[tuple[int, int]] = frozenset(),
) -> str | None:
    """What a position's writes left in ``field`` on the venue when a fire executed at ``exec_ms``.

    The venue may have taken the writes sent no later than ``exec_ms`` plus
    the trail bound of ``bounds``, and surely took those answered no later
    than ``exec_ms`` minus its lead bound
    (:class:`~pynecore_bybit.helpers.VenueClockBounds`). The position
    then carried the newest write it surely took or one taken after that;
    with none surely taken, possibly still what stood before the first one.

    :return: :data:`_HOLD_SURE` when every write it may have carried put the
        field on; :data:`_HOLD_BANDED` when they all did but it may still have
        carried what stood before the first one (the attach band, which also
        holds while no write left yet); ``None`` when none of them did: the
        field was not the run's. When some did and some did not (a write
        adding or dropping the field may or may not have been taken):
        :data:`_HOLD_ALONE` when each of them was answered, so the venue took
        it by its answer plus the clock bound; :data:`_HOLD_AMBIGUOUS` while
        one of them is unanswered (sent, its outcome unknown). A write putting
        no field on the position whose outcome is unknown is settled by a
        later one putting none on either that the venue answered (a clear
        taken or answered "not modified", or a proof of a bare position):
        by then the position carried nothing, whenever the earlier one landed.

    A reading may know more (:func:`_stop_reading`): writes the venue had
    ``taken`` by the execution, so it carried one of them or a later one, and
    writes it had not (``untaken``), so it carried one before them. A
    ``taken`` write it cannot have taken yet makes the reading impossible:
    ``None``.
    """
    # The prior state is the newest write before the journalled ones: after
    # the rows' own writes counted from their writing (:func:`_legacy_write`).
    writes = sorted(writes, key=lambda each: (
        each.sent_ms, 0.5 if each.write_id == _PRIOR_WRITE_ID else each.write_id))
    settled: list[TradingStopWrite] = []
    for write in writes:
        if write.answered_ms is None and not any(write.fields):
            later = [other.answered_ms for other in writes
                     if other.answered_ms is not None and not any(other.fields)
                     and (other.sent_ms, other.write_id) > (write.sent_ms, write.write_id)]
            if later:
                write = write._replace(answered_ms=min(later))
        settled.append(write)
    writes = settled
    window = [write for write in writes if write.sent_ms <= exec_ms + bounds.trail_ms]
    ids = [_prior_write_id(write.answered_ms or 0) if write.write_id == _PRIOR_WRITE_ID
           else (write.sent_ms, write.write_id) for write in window]
    if any(write not in ids for write in taken):
        return None
    surely = [position for position, write in enumerate(window)
              if write.answered_ms is not None
              and write.answered_ms + bounds.lead_ms <= exec_ms]
    starts = [*surely[-1:], *(ids.index(write) for write in taken)]
    start = max(starts) if starts else None
    end = min((ids.index(write) for write in untaken if write in ids), default=len(window))
    possible = window[start or 0:end]
    if start is not None and not possible:
        return None
    if not possible:
        return _HOLD_BANDED
    carried = [write.fields[field] for write in possible]
    if not any(carried):
        return None
    if not all(carried):
        if any(write.answered_ms is None for write in possible):
            return _HOLD_AMBIGUOUS
        return _HOLD_ALONE
    return _HOLD_SURE if start is not None else _HOLD_BANDED


def _unproven_stop_replaced(
        writes: 'list[TradingStopWrite]', start_ms: int, exec_ms: int, bounds: VenueClockBounds,
) -> bool:
    """Whether one of a position's ``writes`` replaced its stop of unproven origin by the fire.

    One the venue answered that left late enough to be taken after the
    share started at the venue time ``start_ms`` (its send minus the trail
    bound of ``bounds`` no earlier than it) and was answered early enough
    to be taken by the venue-clocked ``exec_ms`` (its answer plus the lead
    bound). Narrower bounds keep every write the wider ones count.
    """
    return any(
        write.answered_ms is not None
        and write.sent_ms - bounds.trail_ms >= start_ms
        and write.answered_ms + bounds.lead_ms <= exec_ms
        for write in writes
    )


class _EventStreamMixin(_BybitBase, ABC):
    """Order-event PUSH stream: private ``order`` + ``execution`` topics."""

    @override
    async def watch_orders(self) -> AsyncIterator[OrderEvent]:
        """Stream order status updates, driving the inventory reconcile inline.

        Runs for the lifetime of the strategy on the broker event loop.
        The private WS is (re)opened here with bounded backoff; each
        iteration blocks on the frame queue only until the next reconcile
        deadline, so a quiet stream cannot starve the invariant check and
        a busy stream cannot starve it either (deadline checked at the
        loop top). While the stream is down the reconcile keeps its
        cadence between the reconnect attempts: its REST reads and the
        execution backfill are the only way a fill of the outage reaches
        the engine before the stream is back.
        """
        await self._ensure_broker_started()
        market = await asyncio.to_thread(self._broker_market)
        is_deriv = market.category != CATEGORY_SPOT
        await self._observe_resume_baseline(market)
        loop = asyncio.get_running_loop()
        next_reconcile = loop.time() + RECONCILE_CADENCE_S
        next_reconnect = loop.time()
        reconnect_attempt = 0
        while True:
            # Every pass hands its events over through the outbox, yielded
            # one at a time: an event leaves it only as it is yielded, so a
            # pass that raises, or a stream closed between two events,
            # strands none of the rest.
            while self._event_outbox:
                yield self._event_outbox.pop(0)
            self._raise_inventory_conflict()
            self._event_outbox.extend(self._retry_spot_bookings(market))
            self._event_outbox.extend(self._replay_pre_adoption_frames(market))
            if self._event_outbox:
                continue
            ws = self._private_ws
            if ws is None or not ws.is_open:
                if is_deriv:
                    # Until the backfill has re-read the window the stream
                    # was down (or not open yet), the position ledgers prove
                    # nothing: the views of that window are lost too. Armed
                    # again on every pass of the outage, which lasts until now.
                    self._ledger_stream_opened_ms = int(epoch_time() * 1000)
                if loop.time() >= next_reconnect:
                    error = await self._open_private_ws(market)
                    if error is None:
                        if reconnect_attempt:
                            logger.info("Bybit private WS reconnected after %d attempt(s)",
                                        reconnect_attempt)
                        reconnect_attempt = 0
                        if is_deriv:
                            self._ledger_stream_opened_ms = int(epoch_time() * 1000)
                            # A (re)connect closes the stream-gap: any fill
                            # that landed while the private PUSH was down is
                            # read back from the durable execution cursor.
                            # The first open at startup only seeds the
                            # watermark (nothing prior is the bot's gap);
                            # every later open recovers the outage window.
                            self._event_outbox.extend(
                                await self._run_deriv_fill_backfill(market))
                            if self._event_outbox:
                                continue
                    else:
                        delay = PRIVATE_WS_BACKOFF_S[
                            min(reconnect_attempt, len(PRIVATE_WS_BACKOFF_S) - 1)]
                        reconnect_attempt += 1
                        logger.warning(
                            "Bybit private WS connect failed (attempt %d, retry in %.0fs): %s",
                            reconnect_attempt, delay, error,
                        )
                        next_reconnect = loop.time() + delay
            now = loop.time()
            if now >= next_reconcile:
                self._event_outbox.extend(await self._run_deriv_reconcile(market)
                                          if is_deriv
                                          else await self._run_spot_reconcile(market))
                next_reconcile = loop.time() + RECONCILE_CADENCE_S
                continue
            queue = self._private_events
            if queue is None:
                # The stream is down: pace to the earlier of the next
                # reconcile and the next reconnect attempt.
                await asyncio.sleep(min(next_reconcile, next_reconnect) - now)
                continue
            try:
                frame = await asyncio.wait_for(queue.get(), timeout=next_reconcile - now)
            except TimeoutError:
                continue
            if frame is None:
                # Transport died — drop it and let the top of the loop
                # reconnect with backoff.
                await self._close_private_ws()
                continue
            if self._adoption_gate_active(market):
                # The startup adoption baseline (F2) has not committed yet:
                # translating this frame now could emit a fill the baseline
                # is concurrently folding into the adopted snapshot (its
                # stable-pass walks reach every execution up to the verify
                # read), double-applying the slice when the engine drains
                # the queue after adoption. Park the frame; the loop top
                # replays it once the baseline latches, when the seeded
                # ``execId`` frontier decides ownership atomically. Bybit's
                # private WS never replays missed history, so nothing here
                # is a restart replay the engine's pre-drain would need.
                self._pre_adoption_frames.append(frame)
                continue
            # The gate may have cleared while this frame sat in the queue:
            # replay the parked frames FIRST so arrival order is preserved.
            self._event_outbox.extend(self._replay_pre_adoption_frames(market))
            self._event_outbox.extend(self._translate_private_frame(frame, market))

    def _adoption_gate_active(self, market: 'InstrumentInfo') -> bool:
        """Whether private-frame translation must wait for the F2 baseline.

        Derivatives with persistence only: the baseline latches inside the
        engine's startup ``get_position`` read, and until it does, any
        translated fill could be double-owned (adopted into the position
        snapshot AND queued as an OrderEvent). Spot has no adoption
        baseline, and without a store the baseline never runs — neither
        may park frames, or they would be parked forever.
        """
        return (market.category != CATEGORY_SPOT
                and self.store_ctx is not None
                and not self._adoption_baselined)

    def _replay_pre_adoption_frames(
            self, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Translate the parked frames once the F2 baseline has latched.

        Replayed in arrival order through the normal translator. The
        baseline seeded every adopted execution into ``_seen_exec_ids``,
        so a replayed fill the adopted snapshot already owns is dropped
        and only genuinely post-adoption activity is emitted — each fill
        ends up with exactly one owner. No-op while the gate is still
        active or nothing is parked.
        """
        if not self._pre_adoption_frames or self._adoption_gate_active(market):
            return []
        parked = self._pre_adoption_frames
        self._pre_adoption_frames = []
        events: list[OrderEvent] = []
        start = len(self._event_outbox)
        for index, frame in enumerate(parked):
            try:
                events.extend(self._translate_private_frame(frame, market))
            except BaseException:
                # The frames translated before keep their committed events;
                # the ones after the failing frame are replayed next turn.
                self._hand_over_failed_pass(start, events)
                self._pre_adoption_frames = parked[index + 1:] + self._pre_adoption_frames
                raise
        return events

    def _hand_over_failed_pass(self, start: int, events: list[OrderEvent]) -> None:
        """Move the committed events of a pass that raised to the outbox, in order.

        A pass (a frame translation, a reconcile or backfill pass, the
        pre-adoption replay) collects the events whose state it committed and
        returns them; when it raises they go to
        :attr:`~_BybitBase._event_outbox` instead. Passes nest (the replay
        translates frames, the derivative reconcile runs the backfill and the
        per-order recovery), and a nested pass that raises hands its own
        committed prefix over first. Every event the enclosing pass collected
        was committed before that prefix, so it is inserted at ``start``, the
        outbox's length when the enclosing pass began: the outbox keeps the
        commit order the engine has to apply the events in.

        :param start: :attr:`~_BybitBase._event_outbox`'s length when the
            pass began.
        :param events: The events the pass collected before it raised.
        """
        self._event_outbox[start:start] = events

    def _raise_inventory_conflict(self) -> None:
        """Raise the spot inventory conflict the manager armed, on the engine's channel.

        The manager arms it when its quarantine hook was missing or failed
        (:meth:`~SpotInventoryManager.consume_pending_halt`,
        taken once). Raised out of the event stream, the engine latches the
        quarantine it carries
        (:attr:`~SpotInventoryConflictError.kind`)
        and opens the stream again; nothing stops the process.
        """
        manager = self._spot_manager
        if manager is None:
            return
        conflict = manager.consume_pending_halt()
        if conflict is not None:
            raise conflict

    def soak_subscribe_account_updates(
            self, callback: Callable[[dict], None],
    ) -> Callable[[], None]:
        """Observe raw private account frames without consuming the event queue."""
        self._private_account_update_subscribers.add(callback)

        def unsubscribe() -> None:
            self._private_account_update_subscribers.discard(callback)

        return unsubscribe

    async def soak_wait_account_updates_started(self) -> None:
        """Wait until the authenticated private account stream is subscribed."""
        await self._private_account_updates_started.wait()

    def soak_set_account_update_task(self, task: asyncio.Task[None]) -> None:
        """Bind the production ``watch_orders`` task started by the direct canary."""
        if self._soak_account_update_task is not None:
            raise RuntimeError("Bybit direct account-update task is already bound")
        self._soak_account_update_task = task

    async def soak_close_account_updates(self) -> None:
        """Close and reap the private account stream used by a direct canary."""
        task = self._soak_account_update_task
        self._soak_account_update_task = None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await self._close_private_ws()

    def _publish_private_account_update(self, frame: dict) -> None:
        for callback in tuple(self._private_account_update_subscribers):
            try:
                callback(frame)
            except (LookupError, RuntimeError, TypeError, ValueError):
                logger.exception("Bybit private account-update observer failed")

    # --- private transport ------------------------------------------------------

    async def _open_private_ws(self, market: 'InstrumentInfo') -> BybitError | None:
        """One attempt to (re)open + authenticate the private stream.

        Never raises for transient trouble: credential validity was
        already proven by the account-identity latch at startup, so a
        failing private connect is recoverable and :meth:`watch_orders`
        retries it forever, paced by :data:`PRIVATE_WS_BACKOFF_S` — giving
        up on it would leave the bot blind to the fills of its open exposure.

        :return: ``None`` once the stream is open, else the connect error.
        """
        self._raise_inventory_conflict()
        host = self._hosts.ws_private
        if not host:
            raise BrokerManualInterventionError(
                f"Bybit region {self.config.region!r} has no private "
                f"stream host; set the ws_private_host override"
            )
        queue: asyncio.Queue[dict | None] = asyncio.Queue()

        def _on_message(data: dict, q: asyncio.Queue = queue) -> None:
            self._publish_private_account_update(data)
            q.put_nowait(data)

        async def _on_closed(q: asyncio.Queue = queue) -> None:
            q.put_nowait(None)

        ws = BybitWebSocket(
            f"wss://{host}/v5/private",
            on_message=_on_message,
            on_closed=_on_closed,
        )
        topics = list(PRIVATE_WS_TOPICS)
        if market.category != CATEGORY_SPOT:
            # The position topic feeds the last-known-size cache the
            # entry-row flat sweep keys off; spot has no position object.
            topics.append(PRIVATE_WS_TOPIC_POSITION)
        try:
            await ws.open(api_key=self.config.api_key,
                          api_secret=self.config.api_secret)
            await ws.subscribe(topics)
        except asyncio.CancelledError:
            await asyncio.shield(ws.close())
            raise
        except BybitError as e:
            await ws.close()
            return e
        except BaseException:
            await ws.close()
            raise
        self._private_ws = ws
        self._private_events = queue
        self._private_account_updates_started.set()
        return None

    async def _close_private_ws(self) -> None:
        """Drop the private transport (idempotent)."""
        ws = self._private_ws
        self._private_ws = None
        self._private_events = None
        self._private_account_updates_started.clear()
        if ws is not None:
            await ws.close()

    # --- inbound translation ------------------------------------------------------

    def _translate_private_frame(
            self, frame: dict, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Translate one private-stream frame into OrderEvents."""
        topic = str(frame.get('topic') or '')
        if topic == 'execution':
            return self._translate_executions(frame, market)
        if topic == 'order':
            return self._translate_order_rows(frame, market)
        if topic == PRIVATE_WS_TOPIC_POSITION:
            self._ingest_position_frame(frame, market)
        return []

    def _ingest_position_frame(
            self, frame: dict, market: 'InstrumentInfo',
    ) -> None:
        """Fold one ``position`` push into the net-size cache (derivatives).

        No OrderEvent is emitted — position accounting is driven by fills;
        the push keeps the flat sweep's view fresh between reconcile
        snapshots and shows the trading stops to the protection guard.
        """
        rows = [
            entry for entry in frame.get('data') or ()
            if str(entry.get('symbol') or '') == market.symbol
            and str(entry.get('category') or market.category) == market.category
        ]
        if not rows:
            return
        self._ingest_position_sizes(rows)
        self._ledger_advance(market)
        self._close_entry_rows_when_flat(market)
        self._observe_position_rows(rows, market, read_started_at=None)

    def _translate_executions(
            self, frame: dict, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Book + emit the fill slices of one ``execution`` push.

        Each execution's booking commits on its own
        (:meth:`_book_execution_once`): when a later one, or the flat sweep
        after them, raises, the events of the ones already booked go to
        :attr:`~_BybitBase._event_outbox`, since nothing would book them
        again.

        A spot execution is entered into the inventory ledger first, which
        commits it as delivered and dedups every later copy. It joins
        :attr:`~_BybitBase._spot_bookings_pending` before that entry (the
        ledger may raise after its commit) and stays there until its order
        booking lands; a later copy (or :meth:`_retry_spot_bookings`) books it
        from there. A fill the ledger held before the entry
        (:meth:`_spot_fill_in_ledger`) does not join it: it was booked or
        adopted already, so a failing dedup check leaves it unbooked.
        """
        events: list[OrderEvent] = []
        start = len(self._event_outbox)
        try:
            self._translate_executions_into(frame, market, events)
            if events:
                self._close_entry_rows_when_flat(market)
        except BaseException:
            self._hand_over_failed_pass(start, events)
            raise
        return events

    def _retry_spot_bookings(self, market: 'InstrumentInfo') -> list[OrderEvent]:
        """Book the spot executions whose inventory entry committed without their booking.

        :return: The fill events of the bookings that landed now.
        """
        pending = list(self._spot_bookings_pending.values())
        if not pending:
            return []
        return self._translate_executions({'data': pending}, market)

    def _spot_fill_in_ledger(self, product_id: str, fill_id: str) -> bool:
        """Whether the spot inventory ledger already holds a fill, under any run.

        :param product_id: The inventory port's product id.
        :param fill_id: The execution's fill id.
        """
        store_ctx = self.store_ctx
        if store_ctx is None:
            raise RuntimeError("Bybit spot inventory requires broker persistence")
        return store_ctx.spot_execution_owner(self.account_id, product_id, fill_id) is not None

    def _translate_executions_into(
            self, frame: dict, market: 'InstrumentInfo', events: list[OrderEvent],
    ) -> None:
        """The per-execution steps of :meth:`_translate_executions`, appending to ``events``."""
        manager = self._spot_manager
        port = self._spot_port
        with self._ledger_batch(market):
            for entry in frame.get('data') or ():
                if str(entry.get('symbol') or '') != market.symbol:
                    continue
                if str(entry.get('category') or market.category) != market.category:
                    # The same symbol name can exist in several categories
                    # (spot and linear BTCUSDT) — activity of the other
                    # category must not be attributed to this run.
                    continue
                if str(entry.get('execType') or 'Trade') != 'Trade':
                    # Non-trade executions (linear ``Funding`` / ``Settle`` /
                    # ADL / bust / block-trade rows) carry no order fill of
                    # the run: funding is a settle-coin cashflow the wallet
                    # read reflects, the size-changing exotics surface
                    # through the venue-authoritative position read. No
                    # OrderEvent slot exists for a fill-less cash event
                    # (cTrader skips swaps the same way); the position
                    # ledger still learns them.
                    self._note_non_trade_execution(entry, market)
                    continue
                exec_id = str(entry.get('execId') or '')
                if not exec_id or exec_id in self._seen_exec_ids:
                    continue
                coid = self._own_order_link_id(
                    str(entry.get('orderLinkId') or ''), str(entry.get('orderId') or ''),
                )
                pine_id, from_entry, leg_type = self._resolve_identity(
                    coid or None, str(entry.get('orderId') or '') or None,
                )
                claims: list[tuple[str, str | None, LegType, float]] = []
                audit: list[tuple[str, str | None, str | None, dict]] = []
                ambiguous = False
                if leg_type is None:
                    # Second chance: a venue-materialised trading-stop close
                    # carries no coid and an unknown orderId, but the durable
                    # bracket-ownership row(s) prove it is ours — a pyramid's
                    # shared 'Full' stop closes several exits in one order and
                    # arrives as multiple claims.
                    claims, ambiguous = self._attribute_venue_bracket_execution(
                        entry, market, audit=audit,
                    )
                if leg_type is None and not claims:
                    # External activity (manual trade, another bot): it must
                    # not move this strategy's position (the engine adopts the
                    # venue's position change). The balance invariant is the
                    # guard that catches base-asset interference; a close of
                    # the run's derivative share is reported.
                    if self.store_ctx is not None:
                        self.store_ctx.log_event(
                            'external_activity_ignored',
                            exchange_order_id=str(entry.get('orderId') or '') or None,
                            payload={'exec_id': exec_id},
                        )
                    self._note_external_execution(entry, market, ambiguous=ambiguous)
                    continue
                if manager is not None and port is not None:
                    execution = port.to_execution(entry)
                    if execution is None:
                        # Unparsable (already logged by the port).
                        self._seen_exec_ids.add(exec_id)
                        continue
                    # Owed before the inventory entry: the manager commits it
                    # as delivered and may raise afterwards (its fold refresh),
                    # and the copy that finds it committed must still book it.
                    # A fill the ledger held before this entry is not owed:
                    # its booking took it (or the startup fold adopted it), so
                    # a raising dedup check must not turn it into a booking.
                    was_pending = exec_id in self._spot_bookings_pending
                    if not was_pending and not self._spot_fill_in_ledger(
                            port.product_id, execution.fill_id):
                        self._spot_bookings_pending[exec_id] = entry
                    if not manager.record_live_fill(execution) and not was_pending:
                        # A replay the inventory ledger and the order
                        # booking both took already — do not emit.
                        self._spot_bookings_pending.pop(exec_id, None)
                        self._seen_exec_ids.add(exec_id)
                        continue
                events.extend(self._book_execution_once(
                    exec_id, entry, market, coid=coid, pine_id=pine_id,
                    from_entry=from_entry, leg_type=leg_type, claims=claims,
                    audit=audit,
                ))
                self._spot_bookings_pending.pop(exec_id, None)

    def _book_execution_once(
            self, exec_id: str, entry: dict, market: 'InstrumentInfo', *, coid: str,
            pine_id: str | None, from_entry: str | None,
            leg_type: LegType | None,
            claims: list[tuple[str, str | None, LegType, float]],
            audit: 'list[tuple[str, str | None, str | None, dict]] | None' = None,
    ) -> list[OrderEvent]:
        """Book one own execution atomically; its ``execId`` is seen only once it is.

        The journal writes of the booking (:meth:`_book_own_execution`) and
        the audit events of its claims form one store transaction, and the
        ``execId`` joins the de-dup frontier
        (:attr:`~_BybitBase._seen_exec_ids`) only after that transaction
        committed and the events exist. A failed write leaves the journal as
        it was and the execution unseen, so the stream, the backfill or the
        per-order recovery books it on the next read instead of skipping it
        as delivered. The in-memory figures the booking advances before its
        writes (the order's running cumulative, the inverse net-position
        mirror, the undelivered fill ids) are restored with it, so the retry
        books the slice once. So is the position ledgers' state
        (:meth:`_ledger_state_snapshot`): the booking enters the execution
        there, claims its ``execId`` and may take give-up credits whose
        journal record rolls back with it. The bare trading-stop baselines
        of the shares the execution started are set only after the commit
        (:meth:`_baseline_started_shares`).

        :param exec_id: The execution's ``execId``.
        :param audit: The claims' audit events
            (:meth:`_attribute_venue_bracket_execution`), journalled with the
            booking: the record a restart reads as the fire's booking never
            commits without it.
        :return: The fill event(s), see :meth:`_book_own_execution`.
        """
        filled_cum = dict(self._filled_cum)
        inverse_net = (self._inverse_net_contracts, self._inverse_net_base)
        undelivered = {key: set(ids) for key, ids in self._undelivered_fill_ids.items()}
        ledger = (self._ledger_state_snapshot()
                  if market.category != CATEGORY_SPOT and self.store_ctx is not None
                  else None)
        self._share_baselines_due = []
        try:
            if self.store_ctx is None:
                events = self._book_own_execution(
                    entry, market, coid=coid, pine_id=pine_id,
                    from_entry=from_entry, leg_type=leg_type, claims=claims,
                )
            else:
                with self._journal_transaction():
                    events = self._book_own_execution(
                        entry, market, coid=coid, pine_id=pine_id,
                        from_entry=from_entry, leg_type=leg_type, claims=claims,
                    )
                    for kind, client_order_id, exchange_order_id, payload in audit or ():
                        self.store_ctx.log_event(
                            kind, client_order_id=client_order_id,
                            exchange_order_id=exchange_order_id, payload=payload,
                        )
        except BaseException:
            self._filled_cum = filled_cum
            self._inverse_net_contracts, self._inverse_net_base = inverse_net
            self._undelivered_fill_ids = undelivered
            if ledger is not None:
                self._restore_ledger_state(ledger)
            self._share_baselines_due = []
            raise
        self._seen_exec_ids.add(exec_id)
        self._baseline_started_shares()
        return events

    def _book_own_execution(
            self, entry: dict, market: 'InstrumentInfo', *, coid: str,
            pine_id: str | None, from_entry: str | None,
            leg_type: LegType | None,
            claims: list[tuple[str, str | None, LegType, float]],
    ) -> list[OrderEvent]:
        """Build the fill event(s) of one own execution and enter it into the ledger.

        A venue-bracket execution with claims splits into one event per
        owning exit; any other own execution is one event. The position
        ledger learns the whole execution with the change its booking made
        to the run's journal share.
        """
        before = self._journal_leg_shares() if market.category != CATEGORY_SPOT else {}
        self._ledger_credit_taken = 0.0
        events: list[OrderEvent] = []
        if claims:
            for slice_entry, s_pine, s_from, s_leg in \
                    self._venue_bracket_claim_slices(entry, claims):
                event = self._fill_event(
                    slice_entry, market, coid=coid, pine_id=s_pine,
                    from_entry=s_from, leg_type=s_leg,
                )
                if event is not None:
                    events.append(event)
        else:
            assert leg_type is not None
            event = self._fill_event(
                entry, market, coid=coid, pine_id=pine_id,
                from_entry=from_entry, leg_type=leg_type,
            )
            if event is not None:
                events.append(event)
        if market.category != CATEGORY_SPOT and self.store_ctx is not None:
            after = self._journal_leg_shares()
            self._note_share_start(entry, before, after, market)
            self._note_own_execution(
                entry, market,
                reducing=bool(claims) or leg_type is not LegType.ENTRY,
                share={idx: after.get(idx, 0.0) - before.get(idx, 0.0)
                       for idx in set(before) | set(after)},
                credit=self._ledger_credit_taken,
            )
        return events

    def _bracket_ownership_rows(self) -> list['OrderRow']:
        """The bracket-ownership rows a fired stop may be the bracket of: live and released.

        A released row's bracket stood when the stop fired however late the
        execution is delivered, and a row written after the execution did
        not, live or released: an execution delivered late (an outage
        backfill) is never the fire of a bracket attached since. The live rows
        are this process's (a restart re-homes them), the released ones those
        of every process of the run, rows of one id among them, and the
        earlier lifetimes a re-attach under the same id overwrote, rebuilt
        from the journal (:func:`_overwritten_lifetimes`). Which of them
        stood at an execution is judged by :meth:`_venue_stop_verdict`.
        """
        assert self.store_ctx is not None
        rows = list(iter_active_bracket_ownerships(self.store_ctx))
        # Measured live (cycle 309): a 15-minute network outage held the
        # fired stop's execution back while the reversal cancelled the
        # brackets and released their rows; the backfill delivered it
        # afterwards, found no live row and dropped the run's own stop as
        # external, leaving the book short against a flat venue.
        rows.extend(
            row for row in self.store_ctx.iter_orders_in_state_for_run_id(STATE_BRACKET_OWN)
            if row.closed_ts_ms is not None
            and (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_STATE) == BRACKET_OWN_STATE_RELEASED
        )
        return rows + _overwritten_lifetimes(rows, self._trading_stop_histories())

    def _attribute_venue_bracket_execution(
            self, entry: dict, market: 'InstrumentInfo', *,
            audit: 'list[tuple[str, str | None, str | None, dict]] | None' = None,
    ) -> tuple[list[tuple[str, str | None, LegType, float]], bool]:
        """Attribute a coid-less trading-stop execution to the owning bracket(s).

        Second-chance identity resolution for executions
        :meth:`_resolve_identity` could not map: a position-attribute
        bracket's closing order (hedge-leg amend or the netting
        trading-stop) carries no ``orderLinkId`` and an unknown
        ``orderId`` — but the durable bracket-ownership row this run
        persisted BEFORE attaching (:data:`_VENUE_STOP_ORDER_LEG` explains
        the shape) proves the protection that fired is ours. Only a
        reduce execution (``closedSize > 0``) with a known
        ``stopOrderType``, on this symbol, matching ownership rows of the
        execution's side (:meth:`_bracket_ownership_rows`) that put the fired
        field on the venue (:meth:`~_FailsafeMixin._row_owns_fired_field`)
        and stood when it executed (:meth:`_venue_stop_verdict`), is claimed; a
        manual venue-UI close carries no ``stopOrderType`` and stays external. A fired stop or
        trailing stop whose field no live ownership row of the position puts
        on the venue (none at all, or only rows of other fields, such as a
        take-profit-only exit) is the native fail-safe stop of a parent when
        one stood on the position as it executed
        (:meth:`~_FailsafeMixin._failsafe_stop_label_at`): it is claimed
        like a single row, under the parent's entry and the exit of its stop
        leg. One that only some venue clock offsets within the clock bound
        put inside such a stand claims nothing and is ambiguous.

        Returns ``(claims, ambiguous)``, the claims as ``(exit_id,
        from_entry, leg, claim_qty)``. One matching row claims the whole
        slice. SEVERAL matching rows on the
        SAME broker leg are the pyramid shape: every exit amends the one
        shared position attribute, so when the ``tpslMode`` 'Full' stop
        fires it closes ALL of them in one venue order — measured live on
        cycle 31, where refusing left the whole journal exposure stale
        and cascaded into a venue/book mismatch. When the slice covers
        the rows' total quantity (grid tolerance), the fill is split
        row-by-row in insertion (FIFO) order — the TV semantics of every
        pyramid exit closing its own entry. A partial slice of a
        multi-row bracket and a genuinely double-sided state (both
        brackets momentarily live mid-reversal, or distinct legs) still
        refuse to guess and leave the disappearance pass to reconcile: no
        claims, ``ambiguous`` set — the execution may well be the bot's own,
        so it must never be read as someone else's close. So does an
        execution whose ``execTime`` precedes the writing of a matching row
        or falls after the venue may have taken the write that took its
        bracket off (within the clock bounds :func:`_stop_reading`
        allows): the row's bracket stood by then only for some venue clock
        offsets, and the stop that fired may be one the venue carried before
        the attach or after the removal, the bot's own fail-safe stop
        included. The rows of one exit's stop a modify handed over are one
        bracket, joined while they carry the fired field: the venue carried
        one of them at a time, so a fire inside their joined lifetime is the
        exit's own.

        A ``Full`` stop closes the whole leg, foreign exposure merged into it
        included, and the venue may fill it in several executions. The run
        claims its own share — its journal share of the leg — across all of
        them, whatever the rows cover: an entry with no exit of its own (or
        a pyramid entry that filled before its exit was attached) is closed
        by the same stop, and its part rides on the newest row's claim (the
        core closes the run's trades FIFO). Only the rest is foreign. An
        execution after the earlier ones of the same stop order took the
        run's whole share claims nothing (zero-quantity claims: the stop is
        still the run's own, it closed foreign exposure only). A run that
        holds nothing on the leg by its ledger-proven share
        (:meth:`_leg_share_proven`), with nothing claimed before, claims
        nothing at all: the execution is judged as foreign activity, which
        takes nothing of the run's share.

        :param audit: Receives the audit events of the claims, as
            ``(kind, client order id, exchange order id, payload)``, for the
            booking to journal in the transaction of the fill
            (:meth:`_book_execution_once`): a booking that fails or never
            commits leaves no record of a claim the restart would read as
            booked. Without it, no audit event is recorded.
        """
        if self.store_ctx is None:
            return [], False
        if str(entry.get('orderLinkId') or ''):
            return [], False
        leg = _VENUE_STOP_ORDER_LEG.get(str(entry.get('stopOrderType') or ''))
        if leg is None:
            return [], False
        try:
            closed_size = float(entry.get('closedSize') or 0.0)
            exec_qty = float(entry.get('execQty') or 0.0)
            # Read by each reading's verdict (:meth:`_world_verdict`): an
            # unreadable price leaves the fire unattributed here.
            float(entry.get('execPrice') or 0.0)
        except (TypeError, ValueError):
            return [], False
        if closed_size <= 0.0 or exec_qty <= 0.0:
            return [], False
        exec_side = str(entry.get('side') or '').lower()
        # No symbol filter: the ownership writers journal under the ENGINE
        # symbol (the chart ticker, e.g. 'ETHUSDT.P') while ``market.symbol``
        # is the venue wire name ('ETHUSDT') — a wire-symbol filter matches
        # nothing (measured live on cycle 33: the TP/SL trading-stop fills
        # fell through to external_activity_ignored and the book desynced
        # +0.01 on the next folded reversal). The store iteration is
        # run-scoped and a run trades exactly one symbol, so the unfiltered
        # walk is exact.
        # Only a row that puts the fired field on the venue can own the fire:
        # a take-profit-only exit never fired a stop.
        exec_ms = execution_sort_key(entry)[0]
        verdict = self._venue_stop_verdict(entry, market, exec_side, leg, exec_ms,
                                           self._bracket_ownership_rows())
        if verdict.note == _VERDICT_FAILSAFE_BAND:
            logger.warning(
                "Bybit venue trading-stop execution %s on %s executed within the "
                "venue clock bound of a native fail-safe stop's stand boundary "
                "— it may be the fail-safe's or another stop's, leaving it to "
                "the disappearance reconcile",
                entry.get('execId'), market.symbol,
            )
        elif verdict.note == _VERDICT_NO_ROW:
            logger.warning(
                "Bybit venue trading-stop execution %s (%s %s closed=%s) on "
                "%s matches no live bracket-ownership row — treating as "
                "external activity",
                entry.get('execId'), entry.get('side'),
                entry.get('execQty'), entry.get('closedSize'), market.symbol,
            )
        elif verdict.note == _VERDICT_BAND:
            logger.warning(
                "Bybit venue trading-stop execution %s on %s executed within the "
                "venue clock bound of a bracket-ownership row's writing, write or "
                "release — it may be that bracket's or another stop's, leaving "
                "it to the disappearance reconcile",
                entry.get('execId'), market.symbol,
            )
        elif verdict.note == _VERDICT_SPLIT_REFUSED:
            logger.warning(
                "Bybit venue trading-stop execution %s matches %d live "
                "bracket-ownership rows on %s (%s) — refusing to guess, leaving "
                "it to the disappearance reconcile",
                entry.get('execId'), len(verdict.candidates), market.symbol, verdict.detail,
            )
        if not verdict.claims:
            return [], verdict.ambiguous
        claims = verdict.claims
        if verdict.excess > 0.0:
            # The shared stop also closed exposure the run does not own (a
            # same-direction add someone else merged into the leg): only the
            # run's share is booked, the rest is the foreign party's.
            logger.warning(
                "Bybit venue trading-stop execution %s on %s closed %s, %s "
                "more than this run's share — booking only the run's part",
                entry.get('execId'), market.symbol, exec_qty, verdict.excess,
            )
        if audit is None:
            return claims, False
        order_id = str(entry.get('orderId') or '') or None
        if verdict.excess > 0.0:
            audit.append((
                'venue_bracket_fill_foreign_excess', None, order_id,
                {'exec_id': str(entry.get('execId') or ''),
                 'exec_qty': exec_qty, 'excess': verdict.excess,
                 'stop_order_type': str(entry.get('stopOrderType') or '')},
            ))
        failsafe = verdict.failsafe
        if failsafe is not None:
            audit.append((
                'native_failsafe_fill_attributed', None, order_id,
                {
                    'exec_id': str(entry.get('execId') or ''),
                    'stop_order_type': str(entry.get('stopOrderType') or ''),
                    'exit_id': failsafe[0],
                    'from_entry': failsafe[1],
                    'claim_qty': claims[0][3],
                },
            ))
        for row, claim in zip(verdict.candidates, claims):
            audit.append((
                'venue_bracket_fill_attributed', row.client_order_id, order_id,
                {
                    'exec_id': str(entry.get('execId') or ''),
                    'stop_order_type': str(entry.get('stopOrderType') or ''),
                    'exit_id': row.pine_entry_id,
                    'from_entry': row.from_entry,
                    'claim_qty': claim[3],
                    'split': len(verdict.candidates) > 1,
                },
            ))
        return claims, False

    def _venue_stop_verdict(
            self, entry: dict, market: 'InstrumentInfo', exec_side: str, leg: LegType,
            exec_ms: int, rows: 'list[OrderRow]',
    ) -> '_StopVerdict':
        """What a fired trading stop books, over every reading the venue clock bounds leave open.

        The ownership rows (the run's: :meth:`_bracket_ownership_rows`) of the
        execution's side are read by :func:`_stop_reading` against the
        journalled handovers and the positions' writes, and each reading is
        judged (:meth:`_world_verdict`). Within the venue clock bound before the
        writing of a row the journal does not show written, which may have put
        the fired field on then, it may be a stop the venue carried before the
        attach or the row's own: ambiguous. Readings that book the same are that
        booking. When they differ, the execution lies within the venue clock
        bound of a boundary between them: before a row's writing it may be a
        stop the venue carried before the attach, and is ambiguous; around a
        write or a release, the readings the run's writes cannot have carried
        the fired field in are impossible when the journal shows every write
        of those boundaries answered and nothing else can have carried the
        field (a native fail-safe stop, :meth:`~_FailsafeMixin._failsafe_stop_may_stand`,
        or a stop of unproven origin, :meth:`_unproven_stop_may_stand`), and
        what the rest book alike is the booking; otherwise ambiguous. The live
        attribution and the restart adoption both read a fire through here, so
        they agree on it.

        The fire is read with the wide venue clock bounds first, and a
        verdict they decide is the verdict. Only a fire they leave ambiguous
        is read again with the bounds the core proved for it
        (:meth:`_venue_clock_bounds`), the checks for something else carrying
        the field and the fail-safe's label included, and that reading
        decides it. Except when a wide reading had the run's writes possibly
        carry the fired field, and with the proven bounds no reading has them
        carry it while nothing else can have carried it either: by the
        elimination above the fire would be impossible, and it stays
        ambiguous. So the proven bounds only ever decide a fire the wide ones
        leave open.
        """
        side_rows = [row for row in rows
                     if (row.side or '').lower() == exec_side and row.pine_entry_id is not None]
        field = _LEG_FIELD[leg]
        handovers = self._bracket_handover_records()
        histories = self._trading_stop_histories()
        legacy_answers = _legacy_write_answers(side_rows)
        wide_reading = _stop_reading(side_rows, field, exec_ms, VENUE_CLOCK_WIDE_BOUNDS,
                                     handovers, histories, legacy_answers)
        wide = self._reading_verdict(entry, market, exec_side, leg, exec_ms, wide_reading,
                                     VENUE_CLOCK_WIDE_BOUNDS)
        if not wide.ambiguous:
            return wide
        bounds = self._venue_clock_bounds(exec_ms)
        if bounds == VENUE_CLOCK_WIDE_BOUNDS:
            return wide
        reading = _stop_reading(side_rows, field, exec_ms, bounds, handovers, histories,
                                legacy_answers)
        if any(world.possible for world in wide_reading.worlds) \
                and not any(world.possible for world in reading.worlds) \
                and not self._others_may_stand(entry, exec_side, leg, exec_ms, bounds):
            return wide
        return self._reading_verdict(entry, market, exec_side, leg, exec_ms, reading, bounds)

    def _others_may_stand(
            self, entry: dict, exec_side: str, leg: LegType, exec_ms: int,
            bounds: VenueClockBounds,
    ) -> bool:
        """Whether something beside the run's brackets may have carried the field a fired stop executed on.

        A native fail-safe stop (:meth:`~_FailsafeMixin._failsafe_stop_may_stand`)
        or a stop of unproven origin (:meth:`_unproven_stop_may_stand`), by
        the venue clock ``bounds`` of the judgement.
        """
        return (self._failsafe_stop_may_stand(entry, exec_side, leg, bounds)
                or self._unproven_stop_may_stand(self._closed_leg(exec_side), exec_ms,
                                                 bounds != VENUE_CLOCK_WIDE_BOUNDS))

    def _reading_verdict(
            self, entry: dict, market: 'InstrumentInfo', exec_side: str, leg: LegType,
            exec_ms: int, reading: '_StopReading', bounds: VenueClockBounds,
    ) -> '_StopVerdict':
        """What a fired trading stop books over the readings of one :func:`_stop_reading` (:meth:`_venue_stop_verdict`).

        :param bounds: The venue clock bounds the reading was made with; the
            checks for something else carrying the field use them too.
        """
        others: list[bool] = []

        def others_may_stand() -> bool:
            if not others:
                others.append(self._others_may_stand(entry, exec_side, leg, exec_ms, bounds))
            return others[0]

        if reading.unwritten:
            return _StopVerdict([], True, [], None, 0.0, _VERDICT_BAND, '')
        verdicts = [self._world_verdict(entry, market, exec_side, leg, world.groups,
                                        others_may_stand, bounds)
                    for world in reading.worlds]
        if all(verdict.booking == verdicts[0].booking for verdict in verdicts):
            return verdicts[0]
        if not reading.joined and reading.settled and not others_may_stand():
            possible = [verdict for verdict, world in zip(verdicts, reading.worlds)
                        if world.possible]
            if possible and all(verdict.booking == possible[0].booking for verdict in possible):
                return possible[0]
        return _StopVerdict([], True, [], None, 0.0, _VERDICT_BAND, '')

    def _world_verdict(
            self, entry: dict, market: 'InstrumentInfo', exec_side: str, leg: LegType,
            groups: list[_BracketStand], others_may_stand: Callable[[], bool],
            bounds: VenueClockBounds,
    ) -> '_StopVerdict':
        """What one reading of a fired trading stop books (:meth:`_venue_stop_verdict`).

        One bracket claims the whole slice, several on the same broker leg
        split it oldest first when it covers their quantities, each as it
        held it when the stop fired (see
        :meth:`_attribute_venue_bracket_execution`). Without one, the native
        fail-safe stop standing on the position owns it
        (:meth:`~_FailsafeMixin._failsafe_stop_label_at`). A bracket held only
        within the attach band or around a write that changed the fired field
        holds the fire when nothing else can have carried the fired field
        there (``others_may_stand``), else the reading is ambiguous. The
        fail-safe's label is read with the venue clock ``bounds`` of the
        reading (:meth:`~_FailsafeMixin._failsafe_stop_label_within`).
        """
        exec_qty = float(entry.get('execQty') or 0.0)
        exec_price = float(entry.get('execPrice') or 0.0)
        candidates = [group.representative for group in groups]
        # A native fail-safe stop has no ownership row: the journalled time it
        # stood on the position names the parent it protected. An exit's stop
        # field wins the merged trading stop, so the fire is the fail-safe's
        # only when no row of the position puts the fired field there.
        if candidates:
            failsafe, failsafe_ambiguous = None, False
        elif bounds == VENUE_CLOCK_WIDE_BOUNDS:
            failsafe, failsafe_ambiguous = self._failsafe_stop_label_at(entry, exec_side)
        else:
            failsafe, failsafe_ambiguous = self._failsafe_stop_label_within(
                entry, exec_side, bounds)
        if not candidates and failsafe_ambiguous:
            return _StopVerdict([], True, [], None, 0.0, _VERDICT_FAILSAFE_BAND, '')
        if not candidates and failsafe is None:
            return _StopVerdict([], False, [], None, 0.0, _VERDICT_NO_ROW, '')
        tolerance = market.qty_step / 2 if market.qty_step > 0 else _FILL_EPS
        # What the earlier executions of this stop order already claimed:
        # the journal share below is net of them.
        claimed = self._venue_stop_claimed(entry)
        # A give-up that ran ahead of this execution clamped the run's share
        # off the journal, wholly or in part; its open credit is the part of
        # the share the stop may still have closed. Both are net of the
        # earlier executions: the fill booking takes the credit first.
        share = (abs(self._journal_leg_shares().get(self._closed_leg(exec_side), 0.0))
                 + self._ledger_reduce_credit_open(entry, exec_side, market))
        # With the leg's share proven by the position ledger, a run holding
        # nothing there had nothing the stop could close: a claim would book
        # a phantom exit fill. Without that proof the journal may lag the
        # venue, and the rows' quantity stands in for the share.
        proven = self._leg_share_proven(exec_side, market)
        if share <= tolerance and claimed <= tolerance and proven:
            return _StopVerdict([], False, candidates, failsafe, 0.0, _VERDICT_NO_SHARE, '')
        # Until the venue takes the run's first write the position carries
        # the stop that stood before it; around a write that took the fired
        # field off or put it back, the run's field for some venue clock
        # offsets and none of the run's for the others. Every exit's write is
        # one of the position's, so the fire is the run's when nothing else
        # can have carried the fired field there.
        if not all(group.certain for group in groups) or (
                any(group.banded or group.alone for group in groups) and others_may_stand()):
            return _StopVerdict([], True, candidates, failsafe, 0.0, _VERDICT_BAND, '')
        claims: list[tuple[str, str | None, LegType, float]]
        if failsafe is not None or len(candidates) == 1:
            if failsafe is not None:
                exit_id, owner_entry = failsafe
            else:
                only = candidates[0]
                assert only.pine_entry_id is not None
                exit_id, owner_entry = only.pine_entry_id, only.from_entry
            claim_qty = exec_qty
            if share > tolerance:
                claim_qty = min(exec_qty, share)
            elif claimed > tolerance:
                claim_qty = 0.0
            claims = [(exit_id, owner_entry, leg, claim_qty)]
        else:
            leg_ids = {
                (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_LEG_ID)
                for row in candidates
            }
            # Each row's quantity as it held it when the stop fired: a
            # re-attach of the same row since may have changed it.
            row_qtys = [self._ownership_wire_qty(_sized(group.representative, group.size),
                                                 market, exec_price)
                        for group in groups]
            total = sum(row_qtys)
            exhausted = claimed >= total - tolerance
            if len(leg_ids) != 1 or (exec_qty < total - tolerance and not exhausted):
                return _StopVerdict(
                    [], True, candidates, None, 0.0, _VERDICT_SPLIT_REFUSED,
                    f"legs={sorted(str(x) for x in leg_ids)}, total={total}, exec={exec_qty}")
            # The run's own part: its journal share, which the rows may not
            # cover whole (an entry with no exit of its own, a pyramid entry
            # that filled before its exit was attached); without one, what
            # the rows left unclaimed.
            if share > tolerance:
                own = min(exec_qty, share)
            elif proven:
                own = 0.0
            else:
                own = min(exec_qty, max(0.0, total - claimed))
            claims = []
            used = claimed
            left = own
            for row, row_qty in zip(candidates, row_qtys):
                assert row.pine_entry_id is not None
                part = min(max(0.0, row_qty - used), left)
                used = max(0.0, used - row_qty)
                left -= part
                claims.append((row.pine_entry_id, row.from_entry, leg, part))
            if left > 0.0:
                # The core closes the run's trades FIFO whatever exit a fill
                # names: the part no row covers rides on the newest exit.
                pine_id, from_entry, _, part = claims[-1]
                claims[-1] = (pine_id, from_entry, leg, part + left)
        excess = exec_qty - sum(claim[3] for claim in claims)
        return _StopVerdict(claims, False, candidates, failsafe,
                            excess if excess > tolerance else 0.0, _VERDICT_CLAIMED, '')

    def _trading_stop_histories(self) -> dict[int, list[TradingStopWrite]]:
        """The journalled trading-stop writes of every position, by ``positionIdx``.

        See :data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`.
        """
        histories: dict[int, list[TradingStopWrite]] = {}
        for key, record in self._trading_stop_write_records().items():
            try:
                idx = int(key)
            except ValueError:
                continue
            histories[idx] = trading_stop_writes(record)
        return histories

    def _venue_clock_bounds(self, *venue_ms: int) -> VenueClockBounds:
        """The venue clock bounds of a judgement placing the venue-clocked times ``venue_ms`` against local instants.

        The attribution compares a venue time ``v`` (an ``execTime``) with
        local instants ``t`` (a row's writing, a write's send or answer, a
        release, a fail-safe stand's edge) through how far the venue clock
        can trail and lead the local one. By the wide bounds the local
        moment ``v`` stands for lies in ``[v - lead, v + trail]``
        (:data:`~pynecore_bybit.helpers.VENUE_CLOCK_LEAD_MAX_MS`,
        :data:`~pynecore_bybit.helpers.VENUE_CLOCK_TRAIL_MAX_MS`). Only a
        comparison with a ``t`` inside that span can come out differently
        under narrower bounds: one further away the wide bounds decide
        already, the same way, and a narrower bound decides at least what a
        wider one does. A fail-safe stand is placed against that very span.
        So the core's clock hook
        (:attr:`~BrokerPlugin.venue_clock_bound_ms`)
        is asked for the span of every time in ``venue_ms`` together: from
        the earliest minus the lead bound to the latest plus the trail bound,
        cut at now, as the hook proves no span reaching past now. The cut
        drops nothing: every instant the judgement reads was recorded by now,
        a bound derived from one (a legacy write's latest answer) stands for
        an instant that was, and the fire was delivered after it executed. A
        bound ``B`` the hook proves narrows both wide bounds to it
        (:func:`~pynecore_bybit.helpers.venue_clock_bounds`).

        The hook proves this process's clock only, and the journal does not
        say which process recorded an instant: writes, rows and handovers
        are scoped to the logical run. An instant an earlier process
        recorded lies before this process's start plus
        :data:`_EARLIER_PROCESS_REACH_MS`, so a span starting before that
        keeps the wide bounds, without asking. So does a judgement without
        the hook wired or without a readable venue time.
        """
        hook = self.venue_clock_bound_ms
        if hook is None or not venue_ms or min(venue_ms) <= 0:
            return VENUE_CLOCK_WIDE_BOUNDS
        from_ms = min(venue_ms) - VENUE_CLOCK_LEAD_MAX_MS
        to_ms = min(max(venue_ms) + VENUE_CLOCK_TRAIL_MAX_MS, int(epoch_time() * 1000))
        if from_ms < self._process_started_ms + _EARLIER_PROCESS_REACH_MS or to_ms < from_ms:
            return VENUE_CLOCK_WIDE_BOUNDS
        return venue_clock_bounds(hook(from_ms, to_ms))

    def _unproven_stop_may_stand(self, idx: int, exec_ms: int, proven: bool) -> bool:
        """Whether a stop of unproven origin may still have stood on position ``idx`` at ``exec_ms``.

        The position carried a stop the bot never set when the run's share
        joined it (:meth:`~_ProtectionMixin._trading_stop_origin_unproven`),
        at the venue time of the execution that started the share. A
        trading-stop write the venue took replaces the position's whole
        trading stop: once one of the run's journalled writes of the position
        (:data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`) left late
        enough to be taken after the share started (its send minus the trail
        bound no earlier than that start) and was answered early enough for
        the venue to have taken it by the venue-clocked ``exec_ms`` (its
        answer plus the lead bound), that stop is gone. Without the share's
        start (a restart) or the execution's time nothing proves it. Both
        venue times are placed against the writes' local instants
        (:func:`_unproven_stop_replaced`): with the wide bounds, and in a
        ``proven`` judgement (:meth:`_venue_stop_verdict`) a stop they leave
        standing again with the bounds proven for the local moments either
        time can stand for (:meth:`_venue_clock_bounds`).
        """
        if not self._trading_stop_origin_unproven(idx):
            return False
        start = self._share_start.get(idx)
        if start is None or exec_ms <= 0:
            return True
        writes = self._trading_stop_histories().get(idx, [])
        if _unproven_stop_replaced(writes, start[1], exec_ms, VENUE_CLOCK_WIDE_BOUNDS):
            return False
        if not proven:
            return True
        bounds = self._venue_clock_bounds(start[1], exec_ms)
        return bounds == VENUE_CLOCK_WIDE_BOUNDS or not _unproven_stop_replaced(
            writes, start[1], exec_ms, bounds)

    def _leg_share_proven(self, side: str, market: 'InstrumentInfo') -> bool:
        """Whether the journal share of the leg a reduce on ``side`` closes is proven.

        Once the adoption baseline committed and the leg's position ledger
        started, the journal holds the run's share as the ledger judged it:
        every flat sweep waits for it, and a give-up leaves its netting as an
        open credit (:meth:`_ledger_reduce_credit_open`).
        """
        if self.store_ctx is None or market.category == CATEGORY_SPOT \
                or not self._adoption_baselined:
            return False
        ledger = self._leg_ledgers.get(self._closed_leg(side))
        return ledger is not None and ledger.started

    def _ownership_wire_qty(
            self, row: 'OrderRow', market: 'InstrumentInfo', exec_price: float,
    ) -> float:
        """A bracket-ownership row's quantity in the wire domain of the executions.

        The row's ``qty`` is the core's base quantity; the attach records the
        wire quantity beside it (:data:`BRACKET_OWN_WIRE_QTY_EXTRA`). On
        inverse a row without it converts at its parent entry's anchor, else
        at the execution price: a split in base would hand a contract-sized
        fill almost wholly to the last exit.
        """
        raw = (row.extras or {}).get(BRACKET_OWN_WIRE_QTY_EXTRA)
        if isinstance(raw, (int, float)) and not isinstance(raw, bool):
            return float(raw)
        if not market.is_inverse:
            return float(row.qty)
        anchor: Decimal | None = None
        if row.from_entry is not None:
            entry_coid = self._entry_coid_for(row.from_entry)
            if entry_coid is not None:
                anchor = self._inverse_anchor_for(entry_coid)
        price = float(anchor) if anchor is not None else exec_price
        return float(row.qty) * price

    def _venue_stop_claimed(self, entry: dict) -> float:
        """What the other executions of ``entry``'s stop order claimed for the run.

        Read from the ``venue_bracket_fill_attributed`` audit trail of the
        run (every process instance), so an execution of the same stop that
        arrives after a restart still sees the claims made before it.
        """
        order_id = str(entry.get('orderId') or '')
        if not order_id or self.store_ctx is None:
            return 0.0
        exec_id = str(entry.get('execId') or '')
        claimed = 0.0
        for _ik, _coid, eoid, payload in \
                self.store_ctx.iter_events_by_kind_for_run_id('venue_bracket_fill_attributed'):
            if eoid != order_id or payload.get('exec_id') == exec_id:
                continue
            qty = payload.get('claim_qty')
            if isinstance(qty, (int, float)) and not isinstance(qty, bool):
                claimed += float(qty)
        return claimed

    async def _unbooked_venue_stop_executions(
            self, market: 'InstrumentInfo', floor_ms: int,
    ) -> list[dict]:
        """The run's own fired trading stops no process of the run booked, up to ``floor_ms``.

        A position TP/SL or trailing stop that fires while the bot is down
        is a coid-less venue execution under an order id no journal row
        holds: the adoption baseline's per-order walk never reads it, and
        the execution backfill starts at the adoption floor. Read here from
        the symbol's execution history, from the earliest time the bracket of
        a live bracket-ownership row has stood since
        (:func:`~pynecore_bybit.helpers.bracket_stood_since_ms`: the row is
        persisted before its attach, so its stop cannot fire earlier, and a
        row put back after a write that never took effect keeps that start),
        or a released one the live attribution reads
        (:meth:`_bracket_ownership_rows`: its stop may have fired before its
        release, or while a pending handover's write was in flight) stood
        while the oldest live entry row holding a fill existed (a fire before
        that row was written closed exposure no live entry row holds, and the
        adoption nets a fire only from the exposure the rows held when it
        ran, :func:`~pynecore_bybit.positions._exposure_when_executed`), or a
        journalled native fail-safe stop's stand interval with a stop level
        or a trailing distance began
        (:meth:`~_FailsafeMixin._failsafe_stop_records`: a fail-safe stands
        without any bracket-ownership row), no earlier than the run's last
        backfill watermark, below which every execution was attributed
        already, up to the floor. Kept: a reduce
        with a position ``stopOrderType`` the run's brackets own by the live
        attribution's reading (:meth:`_own_venue_stop_execution`), whose
        ``execId`` no attribution of the run recorded: neither a bracket's
        (``venue_bracket_fill_attributed``) nor a native fail-safe stop's
        (``native_failsafe_fill_attributed``), as the read window may reach
        back over fires the live stream booked already.

        :raises BybitAdoptionBaselineError: When a history window cannot be
            read completely.
        """
        if self.store_ctx is None or market.category == CATEGORY_SPOT:
            return []
        owners = self._bracket_ownership_rows()
        starts = [bracket_stood_since_ms(row) for row in owners
                  if row.side in ('buy', 'sell') and row.closed_ts_ms is None]
        entries = [row.created_ts_ms for row in self.store_ctx.iter_live_orders()
                   if (row.extras or {}).get('kind') in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING)
                   and row.filled_qty > _FILL_EPS]
        if entries:
            handovers = self._bracket_handover_records()
            held_since = min(entries)
            for row in owners:
                if row.side not in ('buy', 'sell') or row.closed_ts_ms is None:
                    continue
                # The read window reaches every fire any process of the run
                # may judge the row's: the wide bounds.
                end = _bracket_end(row, handovers.get(bracket_lifetime_key(row)),
                                   VENUE_CLOCK_WIDE_BOUNDS)
                if end is not None and (end[1] is None or end[1] >= held_since):
                    starts.append(max(bracket_stood_since_ms(row), held_since))
        starts.extend(
            interval[0] for record in self._failsafe_stop_records().values()
            for interval in _stand_intervals(record)
            if interval[2] is not None or interval[3] is not None
        )
        if not starts:
            return []
        return await self._unbooked_executions(
            market, min(starts), floor_ms,
            ('venue_bracket_fill_attributed', 'native_failsafe_fill_attributed'),
            lambda entry: self._own_venue_stop_execution(entry, market, owners),
        )

    async def _unbooked_venue_closeouts(
            self, market: 'InstrumentInfo', floor_ms: int,
    ) -> list[dict]:
        """The venue's own closes of the run's position while the bot was down, up to ``floor_ms``.

        A liquidation, auto-deleveraging, an admin close or a delivery
        (:data:`_VENUE_CLOSEOUT_CREATE_TYPES`, :data:`_VENUE_CLOSEOUT_EXEC_TYPES`)
        carries no coid and no size of the leg it closed: how much of it was
        the run's share cannot be told once someone else holds the leg too.
        Read from the oldest live entry row on, like
        :meth:`_unbooked_venue_stop_executions`; kept: a close on the side of
        a live entry row older than it, whose ``execId`` no adoption of the
        run recorded.

        :raises BybitAdoptionBaselineError: When a history window cannot be
            read completely.
        """
        if self.store_ctx is None or market.category == CATEGORY_SPOT:
            return []
        entries = [row for row in self.store_ctx.iter_live_orders()
                   if (row.extras or {}).get('kind') in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING)
                   and row.filled_qty > _FILL_EPS]
        if not entries:
            return []
        return await self._unbooked_executions(
            market, min(row.created_ts_ms for row in entries), floor_ms,
            ('venue_closeout_while_down',),
            lambda entry: self._venue_closeout_execution(entry, market, entries),
        )

    async def _unbooked_executions(
            self, market: 'InstrumentInfo', oldest_ms: int, floor_ms: int,
            booked_kinds: tuple[str, ...], keep: Callable[[dict], bool],
    ) -> list[dict]:
        """The executions ``keep`` selects from ``oldest_ms`` up to ``floor_ms``
        whose ``execId`` no event of the run of a ``booked_kinds`` kind recorded.

        The read starts no earlier than the run's last backfill watermark:
        below it every execution was attributed already.

        :raises BybitAdoptionBaselineError: When a history window cannot be
            read completely.
        """
        assert self.store_ctx is not None
        start = oldest_ms - EXECUTION_SINCE_SKEW_MS
        watermark = self._load_deriv_exec_watermark(market)
        if watermark is not None:
            start = max(start, watermark - EXECUTION_CURSOR_OVERLAP_MS)
        booked = {
            str(payload.get('exec_id') or '') for kind in booked_kinds
            for _ik, _coid, _eoid, payload in self.store_ctx.iter_events_by_kind_for_run_id(kind)
        }
        found: dict[str, dict] = {}
        while start < floor_ms:
            end = min(start + EXECUTION_WINDOW_MS, floor_ms)
            entries, conclusive = await self._drain_deriv_exec_window(market, start, end)
            if not conclusive:
                raise BybitAdoptionBaselineError(
                    "adoption baseline: execution history read failed for "
                    f"{market.symbol} ({start}..{end})",
                )
            for entry in entries:
                exec_id = str(entry.get('execId') or '')
                if exec_id and exec_id not in booked and exec_id not in found and keep(entry):
                    found[exec_id] = entry
            start = end
        return sorted(found.values(), key=execution_sort_key)

    @staticmethod
    def _venue_closeout_execution(
            entry: dict, market: 'InstrumentInfo', entries: list['OrderRow'],
    ) -> bool:
        """Whether ``entry`` is the venue closing a side the live entry rows ``entries`` own."""
        if str(entry.get('symbol') or '') != market.symbol:
            return False
        if str(entry.get('category') or market.category) != market.category:
            return False
        exec_type = str(entry.get('execType') or 'Trade')
        if exec_type not in _VENUE_CLOSEOUT_EXEC_TYPES and not (
                exec_type == 'Trade'
                and str(entry.get('createType') or '') in _VENUE_CLOSEOUT_CREATE_TYPES):
            return False
        try:
            closed_size = float(entry.get('closedSize') or 0.0)
            exec_ms = int(entry.get('execTime') or 0)
        except (TypeError, ValueError):
            return False
        if closed_size <= 0.0:
            return False
        entry_side = 'buy' if str(entry.get('side') or '').lower() == 'sell' else 'sell'
        return any(row.side == entry_side
                   and row.created_ts_ms - EXECUTION_SINCE_SKEW_MS <= exec_ms
                   for row in entries)

    def _own_venue_stop_execution(
            self, entry: dict, market: 'InstrumentInfo', owners: list['OrderRow'],
    ) -> bool:
        """Whether ``entry`` is a fired trading stop of one of the ownership rows ``owners``.

        Judged by the live attribution's own reading
        (:meth:`_venue_stop_verdict`; the adoption passes the rows the live
        attribution reads, :meth:`_bracket_ownership_rows`), so a restart
        keeps exactly the fires the live stream would have claimed for the
        run's brackets, whatever its share left to book. A fire the readings
        the venue clock bounds leave open book differently, or one inside an
        attach band another stop may have filled, may be another stop's and is
        not kept: the venue snapshot clamp settles it. A fire no row owns is
        kept only as the native fail-safe stop of a parent
        (:meth:`~_FailsafeMixin._failsafe_stop_label_at`). A fire without a
        readable ``execTime`` is never kept.
        """
        if str(entry.get('symbol') or '') != market.symbol:
            return False
        if str(entry.get('category') or market.category) != market.category:
            return False
        if str(entry.get('execType') or 'Trade') != 'Trade':
            return False
        if str(entry.get('orderLinkId') or ''):
            return False
        leg = _VENUE_STOP_ORDER_LEG.get(str(entry.get('stopOrderType') or ''))
        if leg is None:
            return False
        try:
            closed_size = float(entry.get('closedSize') or 0.0)
            exec_qty = float(entry.get('execQty') or 0.0)
            exec_ms = int(entry.get('execTime') or 0)
        except (TypeError, ValueError):
            return False
        if closed_size <= 0.0 or exec_qty <= 0.0 or exec_ms <= 0:
            return False
        side = str(entry.get('side') or '').lower()
        verdict = self._venue_stop_verdict(entry, market, side, leg, exec_ms, owners)
        return verdict.note in (_VERDICT_CLAIMED, _VERDICT_NO_SHARE, _VERDICT_SPLIT_REFUSED)

    @staticmethod
    def _venue_bracket_claim_slices(
            entry: dict, claims: list[tuple[str, str | None, LegType, float]],
    ) -> list[tuple[dict, str, str | None, LegType]]:
        """Cut one venue-bracket execution into per-claim entry slices.

        Each claim gets a shallow copy of the raw execution row with
        ``execQty`` (and a pro-rated ``execFee``, remainder on the last
        slice so the total is exact) replaced by its share, ready for the
        shared :meth:`_fill_event` builder. A single whole-slice claim
        passes the original row through untouched.

        Every slice also gets its OWN ``execId`` (the venue id suffixed
        with the owning exit and entry): the core's duplicate-fill gate
        keys on :attr:`~pynecore.core.broker.models.OrderEvent.fill_id`,
        so slices sharing the venue execution id would book only the
        first one — measured live on cycle 219, where a three-exit
        pyramid stop left the book two legs short of flat, the reversal
        close no-op'd against the already-flat venue and the position
        state was finally cleared as an "external close". The suffix is
        derived from the ownership rows, so the live stream and the
        reconnect backfill produce the same ids for the same execution
        and a replay still dedups.
        """
        try:
            exec_qty = float(entry.get('execQty') or 0.0)
        except (TypeError, ValueError):
            exec_qty = 0.0
        total_qty = sum(claim[3] for claim in claims)
        if total_qty <= _FILL_EPS:
            # The run's stop closed foreign exposure only: no fill of the run.
            return []
        if len(claims) == 1 and abs(total_qty - exec_qty) <= _FILL_EPS:
            pine_id, from_entry, leg, _ = claims[0]
            return [(entry, pine_id, from_entry, leg)]
        try:
            total_fee = float(entry.get('execFee') or 0.0)
        except (TypeError, ValueError):
            total_fee = 0.0
        # The fee is pro-rated over the whole execution: a part closing
        # foreign exposure carries its own share of it, never booked here.
        if exec_qty > 0.0 and total_qty < exec_qty:
            total_fee *= total_qty / exec_qty
        exec_id = str(entry.get('execId') or '')
        slices: list[tuple[dict, str, str | None, LegType]] = []
        fee_left = total_fee
        for index, (pine_id, from_entry, leg, qty) in enumerate(claims):
            if index == len(claims) - 1:
                fee = fee_left
            else:
                fee = total_fee * (qty / total_qty) if total_qty > 0 else 0.0
                fee_left -= fee
            slice_id = (exec_id if len(claims) == 1
                        else f"{exec_id}#{pine_id}#{from_entry or ''}")
            slices.append((
                {**entry, 'execQty': repr(qty), 'execFee': repr(fee),
                 'execId': slice_id},
                pine_id, from_entry, leg,
            ))
        return slices

    def _close_entry_rows_when_flat(self, market: 'InstrumentInfo') -> None:
        """Close the fully filled entry rows once the position is gone.

        Entry rows live as long as the position they opened (parent-row
        lifecycle, cTrader pattern) — see :meth:`_fill_event`. The
        flatness source is category-specific: spot reads the inventory
        ledger (sub-grid fee dust counts as flat, matching
        :meth:`get_position`); linear reads the last-known venue position
        cache, which starts unknown — the sweep never fires on ignorance.
        A one-way flat view the position ledger cannot explain yet waits for
        its executions (:meth:`_sweep_waits_for_ledger`): it may show the
        run's own close before that close is booked.
        A row still carrying the engine's ``defensive_close_pending``
        marker is left for a later sweep: the engine clears the marker
        when the defensive close settles, and closing the row before that
        would orphan the restart replay of the marker.
        """
        if self.store_ctx is None:
            return
        if market.category != CATEGORY_SPOT:
            if not self._deriv_is_flat() or self._sweep_waits_for_ledger():
                return
            # The same gate as the sweep's: a flat position carries no trading
            # stop, a handed-over one neither.
            self._venue_proved_bare(_ONE_WAY_IDX)
        else:
            manager = self._spot_manager
            if manager is None:
                return
            net = manager.fold.net_base
            if net > 0 and (market.qty_step <= 0 or float(net) >= market.qty_step):
                return
        for row in self.store_ctx.iter_live_orders():
            extras = row.extras or {}
            if extras.get('kind') not in (ENTRY_KIND_POSITION,
                                          ENTRY_KIND_WORKING):
                continue
            if 'defensive_close_pending' in extras:
                continue
            if row.filled_qty >= row.qty - _FILL_EPS:
                # Retire the row AND clear the intent envelope in one step,
                # exactly like the startup orphan pass
                # (``_retire_startup_orphans`` / ``_clear_intent_anchor``):
                # ``close_order`` alone leaves the ``envelopes`` anchor
                # behind, so a later re-entry of the same Pine id would
                # rebuild the SAME (now spent) ``orderLinkId`` from it. The
                # freshness gate above guarantees this only fires on a
                # genuine flat, where the intent is truly done. The flag
                # records that the position the row's booked fills opened
                # is gone (:data:`ENTRY_CLOSED_FLAT_EXTRA`).
                with self._journal_transaction():
                    if venue_filled_qty(row) > _FILL_EPS:
                        self.store_ctx.upsert_order(
                            row.client_order_id,
                            extras={**extras, ENTRY_CLOSED_FLAT_EXTRA: True},
                        )
                    self.store_ctx.close_order(row.client_order_id)
                    if row.intent_key:
                        self.store_ctx.record_complete(row.intent_key)

    def _reduce_entry_ownership(self, side: str, qty: float) -> None:
        """Apply one reducing derivative fill to this run's durable entry rows.

        Entry rows carry the run-owned slice across restart (hedge-mode
        ownership cannot be reconstructed from Bybit's two account-wide
        aggregate legs at all, and one-way adoption/K3 read the live rows'
        signed sum). The flat sweep only retires rows on a genuine flat: a
        reversal is non-flat after its residual opens, and a partially
        closed position holds live entry rows whose consumed exposure would
        otherwise keep counting — a cycle ending mid-position then reads a
        book that owns closes the venue already executed (measured on the
        inverse lane, 2026-08-21: book 305 contracts vs venue 1). Netting
        every reducing fill keeps the rows truthful in all modes; quantities
        are wire-domain on both sides, so no anchor conversion is involved.

        Consume the opposite-side entry rows FIFO through
        :meth:`_net_entry_row`: a partial reduction lowers the owned quantity
        (a still-working entry keeps its unfilled remainder), a full
        reduction of a settled row retires only that physical row. It
        deliberately does not complete the shared intent key because a
        same-ID reversal may already own a fresh residual entry envelope
        under that key.
        """
        if self.store_ctx is None or qty <= 0.0:
            return
        entry_side = 'buy' if side == 'sell' else 'sell'
        remaining = qty
        rows = sorted(
            (
                row for row in self.store_ctx.iter_live_orders()
                if row.side == entry_side
                and (row.extras or {}).get('kind')
                in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING)
                and row.filled_qty > _FILL_EPS
            ),
            key=lambda row: row.created_ts_ms,
        )
        for row in rows:
            if remaining <= _FILL_EPS:
                break
            consumed = min(remaining, row.filled_qty)
            self._net_entry_row(row, consumed)
            remaining -= consumed

    def _net_entry_row(self, row: 'OrderRow', consumed: float) -> None:
        """Net ``consumed`` owned exposure out of one entry row.

        ``qty`` and ``filled_qty`` drop together, so ``filled_qty`` stays the
        owned exposure while ``qty - filled_qty`` keeps a still-working
        order's unfilled remainder: its later executions are booked instead
        of being skipped as already covered. The cumulative netted quantity
        is recorded under :data:`ENTRY_NETTED_QTY_EXTRA`, from which
        :func:`venue_filled_qty` restores the venue-domain cursor that
        comparisons against the order's ``cumExecQty`` need. A row left with
        neither owned exposure nor a working remainder is retired (only the
        physical row — see :meth:`_reduce_entry_ownership`).

        :param row: The live entry row.
        :param consumed: The owned quantity to net out (wire domain, at most
            ``row.filled_qty``).
        """
        if self.store_ctx is None or consumed <= 0.0:
            return
        qty = row.qty - consumed
        if qty <= _FILL_EPS:
            self.store_ctx.close_order(row.client_order_id)
            return
        extras = dict(row.extras or {})
        extras[ENTRY_NETTED_QTY_EXTRA] = (
            venue_filled_qty(row) - row.filled_qty + consumed
        )
        self.store_ctx.upsert_order(
            row.client_order_id,
            qty=qty,
            filled_qty=max(0.0, row.filled_qty - consumed),
            extras=extras,
        )

    def _retire_cancelled_row(
            self, coid: str, venue_cum_exec: float | None = None,
            order_id: str | None = None, venue_status: str | None = None,
    ) -> None:
        """Retire the row of a cancelled order, keeping an entry's exposure owned.

        A cancel ends only the order's unfilled remainder. An entry row that
        executed anything still carries live exposure, and entry rows own
        that exposure for the lifetime of the position: hedge-mode run
        scoping and restart adoption read the live rows' fill cursors, and
        the flat sweep (:meth:`_close_entry_rows_when_flat`) retires them.
        Every other row (exit / close legs) is closed at once; a close row
        whose venue order the caller read first journals how it ended
        (:meth:`_journal_close_ending`) — or, when that order carries no
        usable executed quantity, stays live for the next push or the
        disappearance readback to settle — and a derivative row whose cursor
        lags the venue's ``cumExecQty`` is queued for the per-order fill
        recovery (:meth:`~_ReconcileMixin._note_unbooked_fills`) first.

        An entry row is flagged :data:`ENTRY_REMAINDER_CANCELLED_EXTRA` and
        settled from the venue's terminal ``cumExecQty``:

        * Unknown (a REST cancel ACK): an execution may have landed before
          the cancel and still be undelivered, so the row is neither
          normalized nor closed — its ``qty`` keeps room for that execution
          and the fill paths book it as usual. The private ``order`` push or
          the reconcile cadence (:meth:`_settle_cancelled_entries`) supplies
          the figure.
        * Zero: the entry never executed — the row is closed, with the zero
          recorded under :data:`ENTRY_CANCEL_CUM_EXEC_EXTRA` as the proof.
        * Positive: ``qty`` is normalized to the executed quantity (net of
          the exposure reducing fills consumed) — a settled position row once
          its cursor covers it, the same normalization the adoption baseline
          applies to a dead partially filled entry — and a cursor lagging
          the figure queues the per-order fill recovery.

        Idempotent, and a no-op for an unknown or already closed row, so a
        REST cancel ACK and the venue's terminal ``order`` echo can both
        call it in either order. Each settlement is one store transaction
        with the durable recovery target it queues: a failed write leaves
        the row as it was.

        :param coid: The cancelled order's ``orderLinkId``.
        :param venue_cum_exec: The venue order's terminal ``cumExecQty``
            (wire domain), ``None`` when the caller does not hold it.
        :param order_id: The venue ``orderId``, for the per-order fill
            recovery; the row's recorded order id when omitted.
        :param venue_status: The venue order's terminal ``orderStatus`` when
            the caller read the order object, ``None`` otherwise.
        """
        if self.store_ctx is None:
            return
        row = self.store_ctx.get_order(coid)
        if row is None or row.closed_ts_ms is not None:
            return
        # Read the row again after the guard dropped the order's own record
        # from its extras: writing the earlier copy back would restore it.
        self._forget_protection(coid)
        row = self.store_ctx.get_order(coid)
        if row is None:
            return
        extras = dict(row.extras or {})
        market = self._market
        ref = order_id or row.exchange_order_id or str(extras.get('order_id') or '')
        if extras.get('kind') not in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING):
            if (extras.get('kind') == 'close' and venue_status is not None
                    and venue_cum_exec is None):
                # The order object cannot say how the close ended, so the
                # row stays live: a later push or the disappearance
                # readback carries the figure that journals the ending.
                # A closed row would be read by neither.
                return
            # One transaction: the row never closes without its ending
            # journaled and its recovery target durable.
            with self._journal_transaction():
                if extras.get('kind') == 'close' and venue_status is not None:
                    self._journal_close_ending(coid, venue_status, venue_cum_exec)
                if (venue_cum_exec is not None and market is not None
                        and market.category != CATEGORY_SPOT and ref):
                    # The row closes now, but executions its cursor lacks
                    # still owe their trade and fee records: the per-order
                    # recovery reads them by ``orderId`` past the backfill
                    # window, and a restart from its durable target.
                    self._note_unbooked_fills(row, ref, Decimal(str(venue_cum_exec)))
                self.store_ctx.close_order(coid)
            return
        if venue_cum_exec is None:
            if not extras.get(ENTRY_REMAINDER_CANCELLED_EXTRA):
                extras[ENTRY_REMAINDER_CANCELLED_EXTRA] = True
                self.store_ctx.upsert_order(coid, extras=extras)
            return
        # ``cumExecQty`` is venue-domain; the row is net of the exposure
        # reducing fills consumed from it.
        netted = venue_filled_qty(row) - row.filled_qty
        executed = max(float(row.filled_qty), venue_cum_exec - netted)
        if executed <= _FILL_EPS:
            # The zero executed figure is the proof that the order ended
            # without a fill; the cancel probe reads it back from the row.
            with self._journal_transaction():
                extras[ENTRY_CANCEL_CUM_EXEC_EXTRA] = 0.0
                self.store_ctx.upsert_order(coid, extras=extras)
                self.store_ctx.close_order(coid)
            return
        extras[ENTRY_REMAINDER_CANCELLED_EXTRA] = True
        extras[ENTRY_CANCEL_CUM_EXEC_EXTRA] = venue_cum_exec
        with self._journal_transaction():
            self.store_ctx.upsert_order(coid, qty=executed, extras=extras)
            if market is not None and market.category != CATEGORY_SPOT and ref:
                self._note_unbooked_fills(row, ref, Decimal(str(venue_cum_exec)))

    def _journal_close_ending(
            self, coid: str, venue_status: str, venue_cum_exec: float | None,
    ) -> None:
        """Journal how the venue order of a close row ended, from its order object.

        A close whose outcome the core holds (a partial-bracket trigger close
        the venue acknowledged without a fill, one whose dispatch answer was
        lost, or one an earlier process sent) is settled only from this
        journal: a filled quantity or a ``confirmed`` event under its client
        order id means it executed, the core's ended-unfilled and
        ended-partially marks how it ended without executing in full, and an
        ended row without any of them that nothing tells. A cancel or reject
        of the order (an ``order`` push, or the disappearance pass's
        ``orderLinkId`` read) carries the venue's terminal ``cumExecQty``, the
        order's cumulative executed quantity, which decides:

        * ``Cancelled``, ``Deactivated`` or ``Rejected`` with a ``cumExecQty``
          of ``0`` — the close executed nothing:
          :data:`~pynecore.core.broker.store_helpers.CLOSE_ENDED_UNFILLED_EVENT`
          (the row keeps its state: the venue accepted the order, it did not
          refuse it);
        * any of those or ``PartiallyFilledCanceled`` with a positive
          ``cumExecQty`` below the row's quantity — the close executed that
          much and no more:
          :data:`~pynecore.core.broker.store_helpers.CLOSE_ENDED_PARTIALLY_EVENT`
          with the figure (wire domain, the row's quantity unit);
        * a ``cumExecQty`` reaching the row's quantity — the close executed:
          a :data:`CLOSE_EXECUTED_EVENT`;
        * ``PartiallyFilledCanceled`` with a ``cumExecQty`` of ``0``
          (contradictory), a missing or unparsable ``cumExecQty``, or a status
          that is not one of the four ended ones — nothing is journaled.

        The executed figure is never written into the row's ``filled_qty``:
        that cursor counts the executions booked, and the per-order recovery
        compares it with the venue's ``cumExecQty`` to find the ones a stream
        gap dropped. The verdict is written once per row
        (:data:`CLOSE_VENUE_END_EXTRA`), together with the venue figures it
        came from; the row itself is closed by the caller.

        :param coid: The close row's client order id (``orderLinkId``).
        :param venue_status: The venue order's ``orderStatus``.
        :param venue_cum_exec: The venue order's ``cumExecQty`` (wire domain),
            ``None`` when absent or unparsable.
        """
        if self.store_ctx is None:
            return
        row = self.store_ctx.get_order(coid)
        if row is None or row.closed_ts_ms is not None:
            return
        extras = dict(row.extras or {})
        if extras.get('kind') != 'close' or CLOSE_VENUE_END_EXTRA in extras:
            return
        if (_ORDER_STATUS_EVENTS.get(venue_status) not in ('cancelled', 'rejected')
                or venue_cum_exec is None or venue_cum_exec < 0.0):
            return
        executed = venue_cum_exec > _FILL_EPS
        if not executed and venue_status == 'PartiallyFilledCanceled':
            return
        extras[CLOSE_VENUE_END_EXTRA] = {
            'order_status': venue_status, 'cum_exec_qty': venue_cum_exec,
        }
        payload = {'order_status': venue_status, 'cum_exec_qty': venue_cum_exec}
        if not executed:
            kind = CLOSE_ENDED_UNFILLED_EVENT
        elif venue_cum_exec < row.qty - _FILL_EPS:
            kind = CLOSE_ENDED_PARTIALLY_EVENT
            payload[CLOSE_EXECUTED_QTY_KEY] = venue_cum_exec
        else:
            kind = CLOSE_EXECUTED_EVENT
        with self._journal_transaction():
            self.store_ctx.upsert_order(coid, extras=extras)
            self.store_ctx.log_event(
                kind, client_order_id=coid, exchange_order_id=row.exchange_order_id,
                intent_key=row.intent_key, payload=payload,
            )

    def _core_client_order_id(self, order_link_id: str | None) -> str | None:
        """The core's client order id behind an ``orderLinkId``.

        A row dispatched under the wire form of a core id
        (:func:`~pynecore_bybit.helpers.wire_link_id`) keeps the core's id
        (:data:`~pynecore_bybit.helpers.CORE_CLIENT_ORDER_ID_EXTRA`); every
        other id is the core's own. Read from the journal row, so a restart
        and the REST recovery paths answer like the live push.

        :param order_link_id: The venue's ``orderLinkId``, ``None`` when absent.
        :return: The id the core allocated, ``None`` without an ``orderLinkId``.
        """
        if not order_link_id or self.store_ctx is None:
            return order_link_id or None
        row = self.store_ctx.get_order_for_run_id(order_link_id)
        core = (row.extras or {}).get(CORE_CLIENT_ORDER_ID_EXTRA) if row is not None else None
        return core if isinstance(core, str) and core else order_link_id

    def _inherited_fill_event(
            self, row: 'OrderRow', entry: dict, market: 'InstrumentInfo',
    ) -> OrderEvent | None:
        """The fill event of an entry execution an earlier process journaled.

        The adoption baseline found the execution on a live derivative entry
        row and seeded it into the de-dup frontier, so no other path delivers
        it; the engine never took it (no booked fill receipt). It is in the
        position this process starts with, so it goes out flagged
        :attr:`~pynecore.core.broker.models.OrderEvent.journaled_before_restart`:
        the engine records its receipt and books only its fee, onto the
        entry's open trades, once across restarts (the receipt). Nothing of
        the plugin's own state moves: the baseline already accounted the
        execution. Same quantities and fee normalization as the live builder
        (:meth:`_fill_event`).

        :param row: The entry's journal row, its cursor already seeded.
        :param entry: The execution row (``/v5/execution/list``).
        :param market: The chart instrument (a derivative category).
        :return: The event, ``None`` for an unparsable execution or a row
            whose identity does not resolve to an entry.
        """
        try:
            exec_qty = float(entry.get('execQty') or 0.0)
            exec_price = float(entry.get('execPrice') or 0.0)
            fee = float(entry.get('execFee') or 0.0)
            ts_ms = int(entry.get('execTime') or 0)
        except (TypeError, ValueError):
            return None
        fill_id = str(entry.get('execId') or '')
        if exec_qty <= 0.0 or exec_price <= 0.0 or not fill_id:
            return None
        coid = row.client_order_id
        pine_id, from_entry, leg_type = self._resolve_identity(coid, row.exchange_order_id)
        if leg_type is not LegType.ENTRY:
            return None
        total_qty = row.qty + venue_filled_qty(row) - row.filled_qty
        cumulative = venue_filled_qty(row)
        fill_qty = exec_qty
        fee_currency = market.settle_coin
        if market.is_inverse:
            factor = float(self._inverse_anchor_for(coid, fallback=exec_price) or exec_price)
            fill_qty = exec_qty / factor
            total_qty = total_qty / factor
            cumulative = cumulative / factor
            fee = fee * exec_price
            fee_currency = market.quote_coin
        is_full = cumulative >= total_qty - _FILL_EPS
        order = ExchangeOrder(
            id=row.exchange_order_id or str(entry.get('orderId') or ''),
            symbol=self.symbol or market.symbol,
            side=str(entry.get('side') or row.side).lower(),
            order_type=OrderType.MARKET,
            qty=total_qty,
            filled_qty=min(total_qty, cumulative),
            remaining_qty=max(0.0, total_qty - cumulative),
            price=None,
            stop_price=None,
            average_fill_price=exec_price,
            status=OrderStatus.FILLED if is_full else OrderStatus.PARTIALLY_FILLED,
            timestamp=ts_ms / 1000.0 if ts_ms else epoch_time(),
            fee=fee,
            fee_currency=fee_currency,
            reduce_only=False,
            client_order_id=self._core_client_order_id(coid),
        )
        return OrderEvent(
            order=order,
            event_type='filled' if is_full else 'partial',
            fill_price=exec_price,
            fill_qty=fill_qty,
            timestamp=order.timestamp,
            pine_id=pine_id,
            from_entry=from_entry,
            leg_type=leg_type,
            fee=fee,
            fee_currency=fee_currency,
            fill_id=fill_id,
            journal_fill_qty=exec_qty,
            journaled_before_restart=True,
        )

    def _fill_event(
            self, entry: dict, market: 'InstrumentInfo', *,
            coid: str, pine_id: str | None, from_entry: str | None,
            leg_type: LegType,
    ) -> OrderEvent | None:
        """Build the OrderEvent of one execution slice.

        Quantities compare in the wire domain (exact against the
        dispatched value); on inverse the core-facing event converts to
        base through :meth:`_inverse_fill_anchor` (full-cover snap, the
        dispatch's recorded anchor, the parent entry's anchor, the
        execution price) and the slice folds into the net-position mirror. The
        settle-coin fee normalizes to the quote currency at the execution
        price — the core books the numeric fee in the quote P&L domain.
        """
        try:
            exec_qty = float(entry.get('execQty') or 0.0)
            exec_price = float(entry.get('execPrice') or 0.0)
            fee = float(entry.get('execFee') or 0.0)
            ts_ms = int(entry.get('execTime') or 0)
        except (TypeError, ValueError):
            logger.error("Bybit execution push unparsable: %r", entry)
            return None
        if exec_qty <= 0.0 or exec_price <= 0.0:
            return None
        if market.category != CATEGORY_SPOT and ts_ms:
            # Remember the venue time of this strategy's own derivative fill:
            # the flat sweep must not trust a ``position`` snapshot that
            # predates it (:meth:`_deriv_is_flat`).
            self._last_own_fill_ms = max(self._last_own_fill_ms, ts_ms)
        order_id = str(entry.get('orderId') or '')
        side = str(entry.get('side') or '').lower()
        total_qty = self._dispatch_qty.get(coid, exec_qty)
        cumulative = self._filled_cum.get(coid, 0.0) + exec_qty
        self._filled_cum[coid] = cumulative
        entry_credit_due = (leg_type is LegType.ENTRY
                            and market.category != CATEGORY_SPOT
                            and self._ledger_entry_credit_due(entry, market))
        journal_before = self._run_owned_signed_size() if entry_credit_due else 0.0
        # What reducing fills netted out of the row (wire domain): the order's
        # own quantities on the event are the row's plus this.
        netted = 0.0
        if self.store_ctx is not None and coid:
            # A MARKET entry / CLOSE that parked on an unknown-disposition
            # response and then filled never re-enters ``get_open_orders``,
            # so its engine park would linger until the next restart; the
            # fill is the proof it landed. ``record_unpark`` is idempotent
            # (DELETE-by-coid), a no-op for the common not-parked fill.
            self.store_ctx.record_unpark(coid)
            row = self.store_ctx.get_order(coid)
            if row is not None:
                # The in-memory running sum is venue-domain; the row's
                # cursor is net of the exposure reducing fills consumed.
                netted = venue_filled_qty(row) - row.filled_qty
                total_qty = row.qty
                cumulative = max(cumulative - netted, row.filled_qty + exec_qty)
                self.store_ctx.set_filled(coid, min(total_qty, cumulative))
        trimmed = (_venue_trimmed_qty(entry, total_qty)
                   if leg_type is not LegType.ENTRY else None)
        if trimmed is not None:
            # The venue cut a reduce-only order down to the position left to
            # reduce and reports it Filled at that size (measured live:
            # bybit-inverse cycle 225, a 165-contract close on a 164-contract
            # position); the order is complete, not partially filled.
            total_qty = trimmed
            if self.store_ctx is not None and coid \
                    and self.store_ctx.get_order(coid) is not None:
                self.store_ctx.upsert_order(coid, qty=trimmed)
        is_full = cumulative >= total_qty - _FILL_EPS
        fill_qty = exec_qty
        reducing_deriv = (leg_type is not LegType.ENTRY
                          and market.category != CATEGORY_SPOT)
        # A reduce the position ledger already booked as venue truth (it
        # gave up waiting for this very execution) is not netted twice.
        credit = (self._ledger_reduce_credit(entry, side, exec_qty, market)
                  if reducing_deriv else 0.0)
        # Linear execution rows carry no ``feeCurrency`` — the fee is
        # always the settle coin (empty for spot, where the row has it).
        fee_currency = str(entry.get('feeCurrency') or '') or market.settle_coin
        if market.category == CATEGORY_SPOT:
            # Bybit charges the spot buy-side fee in the BASE coin, so the
            # base actually RECEIVED on a buy (or SHED on a sell) differs
            # from the gross executed quantity by that fee. The core
            # inventory ledger books the fee-adjusted base delta and
            # ``get_position`` synthesizes the resulting net inventory
            # (see :mod:`pynecore.core.broker.spot_inventory` and
            # :meth:`get_position`), so the engine position must track the
            # SAME net quantity. Emitting the gross quantity would let a
            # legitimate ``strategy.close`` size itself from a position the
            # ledger never held and oversell it, driving the fold negative
            # into a ``spot_ledger_negative_inventory`` quarantine. A
            # quote-currency fee does not move the base inventory. The
            # order-completion tracking above stays in the gross wire domain
            # (``is_full`` / ``filled_qty`` compare against the dispatched
            # quantity); only the position-moving ``fill_qty`` is netted.
            spot_fee_ccy = str(entry.get('feeCurrency') or '') or (
                market.base_coin if side == 'buy' else market.quote_coin
            )
            if spot_fee_ccy == market.base_coin:
                fill_qty = exec_qty - fee if side == 'buy' else exec_qty + fee
        if market.is_inverse:
            factor = float(self._inverse_fill_anchor(
                coid, from_entry=from_entry, side=side, contracts=exec_qty,
                exec_price=exec_price, reducing=leg_type is not LegType.ENTRY,
            ))
            fill_qty = exec_qty / factor
            total_qty = total_qty / factor
            cumulative = cumulative / factor
            netted = netted / factor
            # The credited part left the mirror with the journal netting
            # of the give-up that booked it ahead.
            self._apply_inverse_fill(side, exec_qty - credit,
                                     fill_qty * (exec_qty - credit) / exec_qty)
            # Inverse fees are charged in the settle coin, but the core
            # books the numeric fee in the quote-currency P&L domain —
            # normalize at the execution price (the fee's own fill).
            fee = fee * exec_price
            fee_currency = market.quote_coin
        if coid and is_full:
            # A fully filled order rests no more: nothing of it to guard.
            self._forget_protection(coid)
        if self.store_ctx is not None and coid and is_full \
                and leg_type is not LegType.ENTRY:
            # Exit / close rows are done once fully filled. ENTRY rows stay
            # LIVE for the lifetime of the position they opened (mirroring
            # the cTrader plugin): the engine persists its defensive-close
            # pending marker on the parent ENTRY row and replays it from
            # the live rows after a restart, so closing the row at fill
            # time would orphan that recovery path. The flat sweep in
            # :meth:`_close_entry_rows_when_flat` closes them once the
            # ledger position is gone.
            self.store_ctx.close_order(coid)
        if reducing_deriv:
            # Every derivative reducing fill — fanned close leg, venue-
            # materialised trading-stop or dispatched TP/SL exit leg — nets
            # the entry rows it consumed; without this the durable
            # entry-row ownership keeps counting exposure the venue already
            # closed, and the next restart's adoption (or a cycle-end book
            # read) over-counts. Exit legs matter when the position never
            # returns to flat afterwards, so the flat sweep cannot retire
            # the rows: inverse contract quantization strands a sub-entry
            # residue (measured on the inverse lane, cycle 47: book 465
            # contracts vs venue 2). Spot stays out: its rows belong to the
            # inventory-ledger machinery.
            self._ledger_credit_taken += credit
            self._reduce_entry_ownership(side, exec_qty - credit)
            self._forget_trading_stop_if_flat(side)
        elif entry_credit_due:
            # A late one-way entry against the run's position (a folded
            # reversal) reduced it first; a give-up may have netted that
            # reduce already.
            self._ledger_credit_taken += self._ledger_entry_credit(
                entry, side, exec_qty, journal_before, market)
        fill_id = str(entry.get('execId') or '') or None
        if coid and fill_id is not None and leg_type is LegType.ENTRY:
            self._undelivered_fill_ids.setdefault(coid, set()).add(fill_id)
        order = ExchangeOrder(
            id=order_id,
            symbol=self.symbol or market.symbol,
            side=side,
            order_type=(OrderType.LIMIT if leg_type is LegType.TAKE_PROFIT
                        else OrderType.STOP if leg_type is LegType.STOP_LOSS
                        else OrderType.MARKET),
            # The order's own cumulative executed quantity, never the row's
            # netted cursor: the core keys a fill without a ``fill_id`` by it,
            # so it must grow with every slice of the order.
            qty=total_qty + netted,
            filled_qty=min(total_qty, cumulative) + netted,
            remaining_qty=max(0.0, total_qty - cumulative),
            price=None,
            stop_price=None,
            average_fill_price=exec_price,
            status=OrderStatus.FILLED if is_full else OrderStatus.PARTIALLY_FILLED,
            timestamp=ts_ms / 1000.0 if ts_ms else epoch_time(),
            fee=fee,
            fee_currency=fee_currency,
            reduce_only=leg_type is not LegType.ENTRY,
            client_order_id=self._core_client_order_id(coid or None),
        )
        return OrderEvent(
            order=order,
            event_type='filled' if is_full else 'partial',
            fill_price=exec_price,
            fill_qty=fill_qty,
            timestamp=order.timestamp,
            pine_id=pine_id,
            from_entry=from_entry,
            leg_type=leg_type,
            fee=fee,
            fee_currency=order.fee_currency,
            fill_id=fill_id,
            # The row's ``filled_qty`` is the wire-domain cumulative: gross of
            # a spot base-coin fee, in contracts on inverse. ``fill_qty`` is
            # neither, so the core's restart check needs this figure.
            journal_fill_qty=exec_qty,
        )

    def _translate_order_rows(
            self, frame: dict, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Translate the non-fill lifecycle rows of one ``order`` push.

        A row's journal writes (the terminal settlement above all) commit as
        it is translated: when a later row raises, the events of the rows
        before it go to :attr:`~_BybitBase._event_outbox`.
        """
        events: list[OrderEvent] = []
        start = len(self._event_outbox)
        try:
            self._translate_order_rows_into(frame, market, events)
        except BaseException:
            self._hand_over_failed_pass(start, events)
            raise
        return events

    def _translate_order_rows_into(
            self, frame: dict, market: 'InstrumentInfo', events: list[OrderEvent],
    ) -> None:
        """The per-row steps of :meth:`_translate_order_rows`, appending to ``events``."""
        for entry in frame.get('data') or ():
            if str(entry.get('symbol') or '') != market.symbol:
                continue
            coid = str(entry.get('orderLinkId') or '')
            if not coid:
                # A position's partial TP/SL order: every status counts,
                # the ones that end its resting too.
                self._observe_foreign_tpsl_order(entry, market)
            event_type = _ORDER_STATUS_EVENTS.get(
                str(entry.get('orderStatus') or ''),
            )
            if event_type is None:
                continue
            order_id = str(entry.get('orderId') or '')
            coid = self._own_order_link_id(coid, order_id)
            pine_id, from_entry, leg_type = self._resolve_identity(
                coid or None, order_id or None,
            )
            if leg_type is None:
                continue
            if event_type == 'created':
                # Every resting-order push is judged against the levels and
                # quantities the bot set — never the ``amended`` relabel
                # below: that memory is in-process, so the first push after
                # a restart reads as ``created`` even when it carries an edit.
                if leg_type is LegType.ENTRY:
                    self._observe_entry_push(entry, coid, market)
                else:
                    self._observe_exit_leg_push(entry, coid, leg_type, market)
            if event_type == 'created' and order_id:
                # Bybit re-pushes ``New`` / ``Untriggered`` on the SAME order id
                # after an in-place amend (``POST /v5/order/amend``). The first
                # push is the genuine creation; every later one confirms an
                # amend — relabel it so the lifecycle log reads ``amended``
                # rather than a spurious second ``created``.
                if order_id in self._created_order_ids:
                    event_type = 'amended'
                else:
                    self._created_order_ids.add(order_id)
            seen: float | None = None
            if event_type in ('cancelled', 'rejected') \
                    and self.store_ctx is not None and coid:
                # A parked (unknown-disposition) dispatch that resolved to a
                # terminal cancel / reject is done — drop its engine park
                # alongside the store row (``record_unpark`` is idempotent).
                self.store_ctx.record_unpark(coid)
                seen, entry = self._settle_terminal_push(coid, entry, event_type)
            events.append(self._order_lifecycle_event(
                entry, event_type, coid, (pine_id, from_entry, leg_type), market, seen=seen,
            ))

    def _settle_terminal_push(
            self, coid: str, entry: dict, event_type: str,
    ) -> tuple[float | None, dict]:
        """Retire the row of a terminal ``order`` push; what the event may report.

        The REST cancel ACK retires the row synchronously; the venue then
        echoes the same terminal transition on this push. The retire is a
        no-op on an already closed row, and the push's ``cumExecQty`` refines
        the executed quantity a kept entry row owns.

        A push whose ``cumExecQty`` proves nothing
        (:func:`~pynecore_bybit.state._ended_cum_exec_qty` ``None``: missing,
        unparsable or contradicting the status) leaves its event with
        ``filled_qty_known=False``. Its ``filled_qty`` is then the execution
        the row already booked (venue domain, :func:`venue_filled_qty`), and
        an entry row that booked none is marked
        :data:`ENTRY_TERMINAL_EVENT_OWED_EXTRA`: the core keeps the entry's
        legs and tentative state for that event, and the cancel settlement
        (:meth:`~_ReconcileMixin._settle_cancelled_entries`) delivers the same
        terminal event again once the order history carries the figure. A
        push with the figure clears the mark in the transaction that settles
        the row, so that event is the delivery the core waited for; the same
        write journals it as ready (:meth:`_deliver_owed_terminal_event`), so
        a process that stops before the core stored it delivers it again
        after the restart.

        An entry row whose terminal figure an earlier venue read already
        settled (:data:`ENTRY_CANCEL_CUM_EXEC_EXTRA`: the cancel settlement's
        readback, the cancel probe's, a parked dispatch's) holds the proof
        the push lacks. That figure is the event's, known (and, under a mark,
        journaled as the ready delivery the same way): the core holds an
        entry whose terminal event is unproven until evidence arrives, and
        nothing re-reads a row settled that way, so an unproven event would
        hold it for good.

        The live event is built from the same order object the ready record
        journals (:meth:`_deliver_owed_terminal_event`: the push, its
        ``cumExecQty`` the proving figure, its missing ``cancelType`` taken
        from the mark), so the live delivery and a restart's re-delivery
        report the same event.

        :param coid: The order's ``orderLinkId``.
        :param entry: The push's order object.
        :param event_type: ``cancelled`` or ``rejected``.
        :return: ``(seen, event_entry)``: the executed quantity already
            booked when nothing proves the figure (else ``None``; wire
            domain), and the order object the event is built from.
        """
        assert self.store_ctx is not None
        cum_exec = _ended_cum_exec_qty(entry)
        with self._journal_transaction():
            delivered: dict | None = None
            if cum_exec is not None:
                delivered = self._deliver_owed_terminal_event(coid, entry, event_type)
            self._retire_cancelled_row(
                coid, cum_exec, str(entry.get('orderId') or '') or None,
                venue_status=str(entry.get('orderStatus') or ''),
            )
            if cum_exec is not None:
                return None, delivered['readback'] if delivered is not None else entry
            row = self.store_ctx.get_order(coid)
            if row is None:
                return 0.0, entry
            extras = dict(row.extras or {})
            journaled = _cum_exec_qty(
                {'cumExecQty': extras.get(ENTRY_CANCEL_CUM_EXEC_EXTRA)},
            ) if extras.get('kind') in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING) else None
            if journaled is not None and _ended_cum_exec_qty(
                    {**entry, 'cumExecQty': repr(journaled)}) is not None:
                # This event is the delivery a mark written before the
                # settlement still owes.
                proven = {**entry, 'cumExecQty': repr(journaled)}
                delivered = self._deliver_owed_terminal_event(coid, proven, event_type)
                return None, delivered['readback'] if delivered is not None else proven
            seen = venue_filled_qty(row)
            if (row.closed_ts_ms is None and seen <= _FILL_EPS
                    and extras.get('kind') in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING)
                    and ENTRY_TERMINAL_EVENT_OWED_EXTRA not in extras):
                extras[ENTRY_TERMINAL_EVENT_OWED_EXTRA] = {
                    'event_type': event_type,
                    'cancel_type': str(entry.get('cancelType') or '') or None,
                }
                self.store_ctx.upsert_order(coid, extras=extras)
            return seen, entry

    def _deliver_owed_terminal_event(
            self, coid: str, readback: dict, event_type: str | None,
    ) -> dict | None:
        """Clear an entry row's owed terminal event mark and journal its delivery as ready.

        The one place the mark :data:`ENTRY_TERMINAL_EVENT_OWED_EXTRA` is
        cleared: the delivery that clears it is the event the core waits for,
        and the mark is what told the plugin it owes one. So the same write
        journals the event as :data:`OWED_TERMINAL_EVENT_READY_EVENT`; a
        process that stops before the core stored the event finds the ready
        record at its restart and delivers it again while the core still
        holds the entry (:meth:`~_ReconcileMixin._owed_terminal_events_still_held`).
        Call it inside the transaction that settles the row.

        :param coid: The entry row's client order id.
        :param readback: The venue order object the delivered event is built
            from, with the venue's executed quantity.
        :param event_type: The delivered event's type; ``None`` takes the
            mark's (``cancelled`` / ``rejected``), else the one the object's
            status names.
        :return: The ready record's payload, ``None`` when the row holds no mark.
        """
        if self.store_ctx is None:
            return None
        row = self.store_ctx.get_order(coid)
        if row is None or ENTRY_TERMINAL_EVENT_OWED_EXTRA not in (row.extras or {}):
            return None
        extras = dict(row.extras or {})
        mark = extras.pop(ENTRY_TERMINAL_EVENT_OWED_EXTRA)
        owed = mark if isinstance(mark, dict) else {}
        self.store_ctx.upsert_order(coid, extras=extras)
        if event_type is None:
            event_type = owed.get('event_type')
            if event_type not in ('cancelled', 'rejected'):
                event_type = ('rejected' if readback.get('orderStatus') == 'Rejected'
                              else 'cancelled')
        readback = dict(readback)
        if not readback.get('cancelType') and owed.get('cancel_type'):
            readback['cancelType'] = owed['cancel_type']
        order_id = str(readback.get('orderId') or '') or None
        pine_id, from_entry, leg_type = self._resolve_identity(
            coid, order_id or row.exchange_order_id)
        payload = {'coid': coid, 'event_type': event_type, 'readback': readback,
                   'identity': [pine_id, from_entry,
                                leg_type.value if leg_type is not None else None]}
        self.store_ctx.log_event(
            OWED_TERMINAL_EVENT_READY_EVENT,
            client_order_id=coid, exchange_order_id=order_id, payload=payload,
        )
        return payload

    def _order_lifecycle_event(
            self, entry: dict, event_type: str, coid: str,
            identity: tuple[str | None, str | None, LegType | None],
            market: 'InstrumentInfo', *, seen: float | None = None,
    ) -> OrderEvent:
        """The non-fill lifecycle event of one venue order object.

        Shared by the ``order`` push and the cancel settlement's re-delivery
        of an owed terminal event. The order's executed quantity is the
        venue's when the object proves it (:func:`parse_exchange_order`);
        otherwise ``filled_qty_known`` is ``False`` and ``filled_qty`` the
        execution already booked (``seen``, wire domain), never a zero the
        venue did not send.

        :param entry: The venue order object.
        :param event_type: The event type (``created`` / ``amended`` /
            ``cancelled`` / ``rejected``).
        :param coid: The order's journal row id
            (:meth:`~_ExecutionMixin._own_order_link_id`), ``''`` for none.
        :param identity: ``(pine_id, from_entry, leg_type)`` of the order.
        :param market: The chart instrument.
        :param seen: The executed quantity already booked (wire domain), for
            an object without a usable ``cumExecQty``.
        :return: The event, quantities in the core's base view.
        """
        pine_id, from_entry, leg_type = identity
        order = parse_exchange_order(entry)
        if not order.filled_qty_known and seen is not None and seen > order.filled_qty:
            order = replace(order, filled_qty=seen,
                            remaining_qty=max(0.0, order.qty - seen))
        if market.is_inverse:
            order = self._inverse_order_to_base(order)
        # The inverse anchor is keyed by the wire id; the core reads its own.
        order = replace(order, client_order_id=self._core_client_order_id(coid or None))
        cancel_reason = (
            _CANCEL_TYPE_REASONS.get(str(entry.get('cancelType') or ''))
            if event_type == 'cancelled' else None
        )
        return OrderEvent(
            order=order,
            event_type=event_type,
            fill_price=None,
            fill_qty=None,
            timestamp=order.timestamp or epoch_time(),
            pine_id=pine_id,
            from_entry=from_entry,
            leg_type=leg_type,
            cancel_reason=cancel_reason,
        )

    # --- reconcile passes ------------------------------------------------------

    async def _run_deriv_reconcile(
            self, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Refresh the venue position snapshot + run disappearance detection.

        The position REST read is the gap-fill backstop of the ``position``
        push (a reconnect can drop pushes); transient failures are logged
        and swallowed — the stream must survive them, the next pass
        retries. The same snapshot feeds the native fail-safe observations
        (:meth:`~_FailsafeMixin._feed_native_failsafe_observations`), and a
        fail-safe component whose parent has no live stop leg left is removed
        (:meth:`~_FailsafeMixin._retire_orphan_failsafe_components`), and one a
        position holding foreign exposure kept off is written again once the
        position is the run's alone
        (:meth:`~_FailsafeMixin._rearm_suspended_failsafe_components`). The
        disappearance pass then stamps / retires the resting
        orders + settled positions that vanished behind the engine's back
        (see :meth:`_reconcile_disappearance`), emitting the synthetic
        cancelled events and re-raising the tracker's intervention signal
        (a ``stop`` policy whose quarantine hook was missing or failed). The
        execution backfill is the cadence safety net for the reconnect
        catch-up: a disappearance FILLED verdict deliberately books no fill
        slice (:meth:`_confirm_vanished_order`) and relies on this pass to
        deliver the missed fill event — through the time-windowed backfill,
        or the per-order recovery once the venue's ``cumExecQty`` proves an
        execution the window did not return.
        """
        events: list[OrderEvent] = []
        start = len(self._event_outbox)
        try:
            await self._deriv_reconcile_into(market, events)
        except BaseException:
            self._hand_over_failed_pass(start, events)
            raise
        return events

    async def _deriv_reconcile_into(
            self, market: 'InstrumentInfo', events: list[OrderEvent],
    ) -> None:
        """The steps of :meth:`_run_deriv_reconcile`, appending to ``events``.

        Each step's events are appended as soon as its state is committed,
        so a later step that raises leaves them with the caller, which
        moves them to :attr:`~_BybitBase._event_outbox`.
        """
        await self._resolve_parked_dispatches(market)
        await self._settle_cancelled_entries(market, events)
        rows: list[dict] | None
        read_started_at = epoch_time()
        read_started_mono = monotonic()
        try:
            rows = await self._fetch_position_rows(market)
        except Exception as exc:  # noqa: BLE001 - the reconcile pass must not kill the stream
            logger.warning(
                "Bybit derivative position reconcile pass failed (transient): %s",
                exc, exc_info=traceback_wanted(exc),
            )
            rows = None
        if rows is not None:
            self._ingest_position_sizes(rows)
            self._close_entry_rows_when_flat(market)
            self._observe_position_rows(rows, market,
                                        read_started_at=read_started_at,
                                        read_started_mono=read_started_mono)
            self._feed_native_failsafe_observations(rows, market,
                                                    read_started_at=read_started_at)
            await self._retire_orphan_failsafe_components(market, rows)
            await self._rearm_suspended_failsafe_components(market, rows)
        events.extend(await self._reconcile_disappearance(market, rows))
        await self._note_unbooked_market_entries(market)
        events.extend(await self._run_deriv_fill_backfill(market))
        events.extend(await self._recover_unbooked_order_fills(market))
        # Judge what the fresh views and recovered executions now prove, and
        # give up the position intervals that stayed open past the grace; a
        # flat sweep that waited for them runs now.
        self._ledger_advance(market)
        self._close_entry_rows_when_flat(market)

    async def _run_spot_reconcile(
            self, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Run one inventory reconcile pass, emitting recovered fills.

        Transient failures are logged and swallowed (the manager already
        skips its cycle on a failed balance read); the manager's conflict
        signal propagates, and the engine latches the quarantine it carries
        while the process keeps running.
        """
        events: list[OrderEvent] = []
        start = len(self._event_outbox)
        try:
            await self._spot_reconcile_into(market, events)
        except BaseException:
            self._hand_over_failed_pass(start, events)
            raise
        return events

    async def _spot_reconcile_into(
            self, market: 'InstrumentInfo', events: list[OrderEvent],
    ) -> None:
        """The steps of :meth:`_run_spot_reconcile`, appending to ``events``.

        Same hand-over as :meth:`_deriv_reconcile_into`.
        """
        await self._resolve_parked_dispatches(market)
        await self._settle_cancelled_entries(market, events)
        manager = self._spot_manager
        if manager is None:
            return
        try:
            recovered = await manager.reconcile(int(epoch_time() * 1000))
        except BrokerManualInterventionError:
            raise
        except Exception as exc:  # noqa: BLE001 - the reconcile pass must not kill the stream
            logger.warning(
                "Bybit spot inventory reconcile pass failed (transient): %s",
                exc, exc_info=traceback_wanted(exc),
            )
            return
        self._raise_inventory_conflict()
        for row in recovered:
            event = self._recovered_row_event(row, market)
            if event is not None:
                events.append(event)
        # Sweep on every pass (not only on recovered fills): it also
        # closes the parent rows deferred while the engine's
        # ``defensive_close_pending`` marker was still set.
        self._close_entry_rows_when_flat(market)
        # Spot resting exit legs are disappearance-tracked the same way as
        # the derivatives (open-orders diff on the spot category); spot has
        # no position object, so the settled-exposure side stays owned by
        # the inventory balance invariant.
        events.extend(await self._reconcile_disappearance(market, None))

    def _recovered_row_event(
            self, row: 'SpotExecutionRow', market: 'InstrumentInfo',
    ) -> OrderEvent | None:
        """Build the OrderEvent of one catch-up-recovered ledger row.

        The ledger stores fee-adjusted deltas; the executed quantity is
        reconstructed by undoing the base-fee adjustment so the engine's
        position math sees the same qty a live push would have carried.
        """
        if row.fill_id in self._seen_exec_ids:
            return None
        self._seen_exec_ids.add(row.fill_id)
        coid = row.client_order_id or ''
        pine_id, from_entry, leg_type = self._resolve_identity(
            coid or None, row.exchange_order_id,
        )
        if leg_type is None:
            # The ledger only books attributable fills, so an unresolved
            # identity can only mean a restart lost the in-memory map AND
            # the store row — emit as an entry-less fill would corrupt
            # the position, so log and drop (startup adoption will fold it).
            logger.warning(
                "Bybit recovered fill %s has no resolvable identity; "
                "left to startup adoption", row.fill_id,
            )
            return None
        base_delta = abs(Decimal(row.base_delta))
        fee = Decimal(row.fee_amount)
        if row.fee_currency == market.base_coin:
            qty = base_delta + fee if row.side == 'buy' else base_delta - fee
        else:
            qty = base_delta
        entry = {
            'execId': row.fill_id,
            'orderId': row.exchange_order_id or '',
            'execQty': str(qty),
            'execPrice': row.price,
            'execFee': row.fee_amount,
            'feeCurrency': row.fee_currency,
            'execTime': str(row.ts_ms),
            'side': row.side.capitalize(),
        }
        # ``_seen_exec_ids`` already holds the id, so re-processing is
        # impossible; the shared builder keeps the event shape identical
        # to the live path.
        return self._fill_event(
            entry, market, coid=coid, pine_id=pine_id,
            from_entry=from_entry, leg_type=leg_type,
        )

    # --- derivative stream-gap fill recovery (F4) ------------------------------

    async def _run_deriv_fill_backfill(
            self, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Recover missed derivative fills from the durable execution cursor.

        Reads ``/v5/execution/list`` from the time watermark forward (per
        deriv category, every ``execType``), walking gaps longer than the
        endpoint's 7-day span cap window by window, each window drained
        NEWEST-FIRST to completion before the watermark advances — exactly
        the spot inventory port's discipline. Each ``Trade`` row is a fill
        the private PUSH stream may have dropped across a reconnect; it is
        translated by the SAME builder the live ``execution`` path uses
        (:meth:`_fill_event`), so the emitted event shape is identical. The
        other rows reach the position ledger only.

        Double-apply barriers, in order: the shared ``execId`` frontier
        (:attr:`_seen_exec_ids`) skips a fill the PUSH stream already
        delivered; a live row already fully covered by its ``filled_qty``
        cursor (the F2 adoption baseline, or a completed order) is a no-op;
        an unattributable execution is foreign activity, logged and skipped.

        Gated on :attr:`_adoption_baselined` so the F2 baseline (which
        seeds live rows' cursors + ``execId`` de-dup from per-order venue
        truth) always precedes the first backfill — a backfill before
        adoption could re-apply an already-adopted slice. The first pass
        after the baseline also delivers the entry fills it queued
        (:attr:`~_BybitBase._inherited_fill_events`). Transient read failure leaves the watermark
        unadvanced and returns the events booked from the windows that DID
        drain; the next cadence pass re-reads. A
        :class:`BrokerManualInterventionError` propagates, and the events
        booked before it (the inherited fills included) wait in
        :attr:`~_BybitBase._event_outbox` for the stream's next turn.

        A pass that drained every window, at least the read overlap after the
        private stream's latest open, lifts the position ledgers' outage
        hold (:attr:`_ledger_stream_opened_ms`).
        """
        events: list[OrderEvent] = []
        start = len(self._event_outbox)
        try:
            await self._deriv_fill_backfill_into(market, events)
        except BaseException:
            self._hand_over_failed_pass(start, events)
            raise
        return events

    async def _deriv_fill_backfill_into(
            self, market: 'InstrumentInfo', events: list[OrderEvent],
    ) -> None:
        """The body of :meth:`_run_deriv_fill_backfill`, appending to ``events``.

        Every event is appended once its state is committed, so a step that
        raises leaves them with the caller, which moves them to
        :attr:`~_BybitBase._event_outbox`.
        """
        if self.store_ctx is None or market.category == CATEGORY_SPOT:
            return
        if not self._adoption_baselined:
            # The adoption baseline has not run yet (the engine's startup
            # ``get_position`` seeds it); defer so F2 precedes F4.
            return
        now_ms = int(epoch_time() * 1000)
        # The baseline's inherited entry fills go out first, once.
        events.extend(self._inherited_fill_events)
        self._inherited_fill_events = []
        drained = False
        try:
            watermark = self._deriv_exec_watermark
            if watermark is None:
                loaded = self._load_deriv_exec_watermark(market)
                if loaded is None:
                    # Fresh run: anchor at the ADOPTION FLOOR (the venue
                    # clock stamped before the F2 adoption snapshot — the
                    # guard above proves the baseline committed, so the
                    # floor is set) and fall through to drain up to now.
                    # Anchoring at ``now`` instead would permanently skip a
                    # WS-missed fill that landed between the adoption
                    # commit and this first pass. The floor-to-now re-read
                    # is double-apply-safe: every pre-adoption execution of
                    # a live row is execId-seeded by the baseline, and the
                    # rest is skipped as foreign / cursor-covered. The
                    # drain loop persists the watermark as windows advance.
                    watermark = self._deriv_exec_floor_ms
                    self._deriv_exec_watermark = watermark
                else:
                    watermark = loaded
                    self._deriv_exec_watermark = loaded
                    self._deriv_exec_persisted_ms = loaded
            # The adoption floor (venue-clocked, stamped BEFORE the adoption
            # snapshot) caps how far back a resumed watermark may reach: the
            # F2 baseline owns everything below it — live rows' pre-adoption
            # fills are execId-seeded, the rest is folded into the adopted
            # size — so re-reading (and re-emitting) a pre-adoption slice
            # would double-count on top of the adopted size. A post-adoption
            # fill's ``execTime`` is at or above the floor, so nothing
            # genuinely new is ever clamped away.
            if watermark < self._deriv_exec_floor_ms:
                watermark = self._deriv_exec_floor_ms
                self._deriv_exec_watermark = watermark
            while watermark < now_ms:
                # The window is anchored at the OVERLAPPED start — anchoring
                # at the raw watermark would request WINDOW + OVERLAP ms and
                # blow the endpoint's 7-day span cap on a long catch-up gap.
                # The overlap must not dip below the adoption floor either.
                start = max(0, watermark - EXECUTION_CURSOR_OVERLAP_MS,
                            self._deriv_exec_floor_ms)
                window_end = min(start + EXECUTION_WINDOW_MS, now_ms)
                entries, conclusive = await self._drain_deriv_exec_window(
                    market, start, window_end,
                )
                entries.sort(key=execution_sort_key)
                with self._ledger_batch(market):
                    for entry in entries:
                        events.extend(self._backfill_one_execution(entry, market))
                if not conclusive:
                    # The window did not drain — leave the watermark where it
                    # is (the execIds seen so far are in the dedup frontier, a
                    # re-read is free) and retry on the next cadence pass.
                    break
                watermark = window_end
                self._deriv_exec_watermark = window_end
                self._persist_deriv_exec_watermark(market, window_end)
            else:
                drained = True
        except BrokerManualInterventionError:
            raise
        except Exception as exc:  # noqa: BLE001 - the backfill must not kill the stream
            logger.warning(
                "Bybit derivative fill backfill failed (transient): %s",
                exc, exc_info=traceback_wanted(exc),
            )
        opened_ms = self._ledger_stream_opened_ms
        if drained and opened_ms is not None \
                and now_ms >= opened_ms + EXECUTION_CURSOR_OVERLAP_MS:
            # Every window up to now drained, the stream's outage included,
            # and late enough that an execution the venue indexed late is in
            # it too (the overlap re-read covers that much indexing lag): the
            # position ledgers may prove intervals again. The caller's
            # reconcile pass judges once the per-order fill recovery ran too.
            self._ledger_stream_opened_ms = None
        if events:
            self._close_entry_rows_when_flat(market)

    async def _recover_unbooked_order_fills(
            self, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Book the executions the venue reports for an order but the row lacks.

        The time-windowed backfill re-reads only a fixed overlap behind its
        watermark, so an execution the venue indexes later than that is never
        returned by it. The rows queued in :attr:`_unbooked_fill_orders` carry
        venue proof that such executions exist (``cumExecQty`` above the
        venue-domain cursor, :func:`venue_filled_qty`); each one's executions
        are read by ``orderId`` from its dispatch on, which no watermark can
        outrun, and the unseen ones go through
        :meth:`_backfill_one_execution` — the same gates and event builder as
        the windowed backfill. A row stays queued until its cursor covers the
        venue figure, so an execution not yet indexed is retried every
        reconcile pass instead of being lost. A covered target is cleared with
        its done record (:meth:`~_ReconcileMixin._clear_fill_recovery`).
        Deferred, queue kept, until the adoption baseline has latched (the
        windowed backfill's barrier), which also settles the durable targets
        an earlier process left open.
        """
        events: list[OrderEvent] = []
        start = len(self._event_outbox)
        try:
            await self._recover_unbooked_order_fills_into(market, events)
        except BaseException:
            self._hand_over_failed_pass(start, events)
            raise
        return events

    async def _recover_unbooked_order_fills_into(
            self, market: 'InstrumentInfo', events: list[OrderEvent],
    ) -> None:
        """The body of :meth:`_recover_unbooked_order_fills`, appending to ``events``.

        Every event is appended once its state is committed, so a step that
        raises leaves them with the caller, which moves them to
        :attr:`~_BybitBase._event_outbox`.
        """
        pending = self._unbooked_fill_orders
        if not pending or self.store_ctx is None or market.category == CATEGORY_SPOT:
            return
        if not self._adoption_baselined:
            # Same barrier as the windowed backfill: the adoption baseline
            # may be folding these very executions into the adopted
            # position. The queue is kept; the baseline's cursor seed
            # settles what it owns before the first per-order read.
            return
        for coid, (order_id, cum_exec) in list(pending.items()):
            row = self.store_ctx.get_order(coid)
            if row is None or venue_filled_qty(row) >= float(cum_exec) - _FILL_EPS:
                self._clear_fill_recovery(coid)
                continue
            entries, conclusive = await self._order_executions(
                market, order_id, row.created_ts_ms - EXECUTION_SINCE_SKEW_MS,
            )
            if not conclusive:
                continue
            entries.sort(key=execution_sort_key)
            with self._ledger_batch(market):
                for entry in entries:
                    events.extend(self._backfill_one_execution(entry, market))
            row = self.store_ctx.get_order(coid)
            if row is None or venue_filled_qty(row) >= float(cum_exec) - _FILL_EPS:
                self._clear_fill_recovery(coid)
        if events:
            self._close_entry_rows_when_flat(market)

    async def _drain_deriv_exec_window(
            self, market: 'InstrumentInfo', start_ms: int, end_ms: int,
    ) -> tuple[list[dict], bool]:
        """Drain every execution page of one time window (newest-first API).

        Returns the raw execution rows and whether the window drained
        completely. Every ``execType`` is read: the non-trade rows carry no
        order fill of the run, but a size-changing one (ADL, takeover,
        settlement, a moved position) the stream missed must still reach
        the position ledger, which cannot prove the interval around it
        without it. A transport failure mid-pagination returns
        ``conclusive=False`` so the caller never advances the watermark past
        a window it could not fully read.
        """
        entries: list[dict] = []
        cursor: str | None = None
        for _ in range(_MAX_BACKFILL_WINDOW_PAGES):
            try:
                result = await self._call('/v5/execution/list', {
                    'category': market.category,
                    'symbol': market.symbol,
                    'startTime': start_ms,
                    'endTime': end_ms,
                    'limit': EXECUTION_PAGE_LIMIT,
                    'cursor': cursor,
                }, auth=True)
            except BybitError as exc:
                logger.warning(
                    "Bybit derivative fill backfill: execution/list read "
                    "failed for %s: %s", market.symbol, exc,
                    exc_info=traceback_wanted(exc),
                )
                return entries, False
            for entry in result.get('list') or []:
                entries.append(entry)
            cursor = result.get('nextPageCursor') or None
            if not cursor:
                return entries, True
        logger.error(
            "Bybit derivative fill backfill: window exceeded %d pages for %s; "
            "treating as inconclusive", _MAX_BACKFILL_WINDOW_PAGES, market.symbol,
        )
        return entries, False

    def _backfill_one_execution(
            self, entry: dict, market: 'InstrumentInfo',
    ) -> list[OrderEvent]:
        """Translate one backfilled execution row into fill event(s), or skip.

        Mirrors the per-row gate of :meth:`_translate_executions`: wrong
        symbol / category and already-seen ``execId`` are dropped, a
        non-``Trade`` row goes to the position ledger only
        (:meth:`_note_non_trade_execution`), an unattributable row is logged
        as foreign and skipped, and
        the survivor goes through the shared :meth:`_fill_event` builder —
        a venue-bracket row closing a pyramid's shared 'Full' stop splits
        into one event per owning exit, exactly like the live stream. The
        extra deriv barrier is the ``filled_qty`` cursor diff: a row the
        adoption baseline (or a completed order) already covers to its full
        size is a no-op — re-booking would double-count on top of the
        adopted position.
        """
        if str(entry.get('symbol') or '') != market.symbol:
            return []
        if str(entry.get('category') or market.category) != market.category:
            return []
        if str(entry.get('execType') or 'Trade') != 'Trade':
            self._note_non_trade_execution(entry, market)
            return []
        exec_id = str(entry.get('execId') or '')
        if not exec_id or exec_id in self._seen_exec_ids:
            return []
        coid = self._own_order_link_id(
            str(entry.get('orderLinkId') or ''), str(entry.get('orderId') or ''),
        )
        pine_id, from_entry, leg_type = self._resolve_identity(
            coid or None, str(entry.get('orderId') or '') or None,
        )
        claims: list[tuple[str, str | None, LegType, float]] = []
        audit: list[tuple[str, str | None, str | None, dict]] = []
        ambiguous = False
        if leg_type is None:
            # Second chance, mirroring the live-stream gate: a
            # venue-materialised trading-stop close is ours when the durable
            # bracket-ownership row says so — a reconnect backfill delivering
            # it late must attribute it the same way the stream would have.
            claims, ambiguous = self._attribute_venue_bracket_execution(
                entry, market, audit=audit,
            )
        if leg_type is None and not claims:
            # External activity (manual trade, another bot): never book it.
            # Seed the id so the fixed overlap re-read does not re-log it
            # every pass; the position adoption / disappearance pass own any
            # interference with this strategy's exposure, and a manual close
            # of the run's exposure the stream missed is reported here.
            self._seen_exec_ids.add(exec_id)
            if self.store_ctx is not None:
                self.store_ctx.log_event(
                    'external_activity_ignored',
                    exchange_order_id=str(entry.get('orderId') or '') or None,
                    payload={'exec_id': exec_id, 'source': 'deriv_backfill'},
                )
            self._note_external_execution(entry, market, ambiguous=ambiguous)
            return []
        if coid and self.store_ctx is not None:
            row = self.store_ctx.get_order(coid)
            if row is not None and row.filled_qty >= row.qty - _FILL_EPS:
                # The row's wire-domain cursor already covers its full size
                # (the F2 adoption baseline seeded it from per-order venue
                # truth, or a prior fill completed it): the size side is
                # already owned, so dedup and skip instead of re-applying
                # the slice.
                self._seen_exec_ids.add(exec_id)
                return []
        return self._book_execution_once(
            exec_id, entry, market, coid=coid, pine_id=pine_id,
            from_entry=from_entry, leg_type=leg_type, claims=claims, audit=audit,
        )

    def _load_deriv_exec_watermark(self, market: 'InstrumentInfo') -> int | None:
        """Read the persisted derivative execution watermark for this run.

        Scans the ``deriv_exec_cursor`` audit events across every process
        instance of this logical run (the newest wins), returning the
        watermark in epoch-ms or ``None`` when none was ever written. A
        cursor whose scope no longer matches (a plugin upgrade changing the
        cursor meaning) is ignored, so a stale watermark can never be
        resumed against a different read shape.
        """
        if self.store_ctx is None:
            return None
        latest: int | None = None
        for _ik, _coid, _eoid, payload in \
                self.store_ctx.iter_events_by_kind_for_run_id(_DERIV_EXEC_CURSOR_EVENT):
            if payload.get('cursor_scope') != 'time':
                continue
            if payload.get('category') != market.category:
                continue
            watermark = payload.get('watermark_ms')
            if isinstance(watermark, (int, float)):
                latest = int(watermark)
        return latest

    def _persist_deriv_exec_watermark(
            self, market: 'InstrumentInfo', watermark_ms: int,
    ) -> None:
        """Persist the durable execution watermark to the audit log (throttled).

        Re-written only after the watermark advances at least the read
        overlap since the last persisted value, bounding the append-log
        write rate on a quiet stream (the fixed overlap on the next read
        covers the sub-persistence-granularity slice). The dedup frontier is
        the in-memory :attr:`_seen_exec_ids`, seeded from the very reads that
        moved the watermark — so a resumed cursor and its execIds always
        advance together.
        """
        if self.store_ctx is None:
            return
        if watermark_ms - self._deriv_exec_persisted_ms < EXECUTION_CURSOR_OVERLAP_MS:
            return
        self._deriv_exec_persisted_ms = watermark_ms
        self.store_ctx.log_event(
            _DERIV_EXEC_CURSOR_EVENT,
            payload={'category': market.category,
                     'watermark_ms': watermark_ms,
                     'cursor_scope': 'time'},
        )
