"""Native fail-safe stop mix-in for the Bybit plugin (linear and inverse).

A partial-quantity bracket runs in the engine
(``partial_qty_bracket_exit = SOFTWARE``): its legs fire only while the bot
runs. The core
:class:`~pynecore.core.broker.native_failsafe_manager.NativeFailsafeManager`
therefore keeps one worst-case stop for the whole position on the venue, and
this mix-in carries it to Bybit and reports back what the venue holds:

- **The actuator**, :meth:`_FailsafeMixin.publish_native_failsafe_sl`. A
  Bybit position holds one trading stop (``POST /v5/position/trading-stop``,
  ``tpslMode=Full``: one take-profit, one stop-loss, one trailing distance
  for the whole position), addressed by ``positionIdx``: ``0`` on a one-way
  account (linear and inverse), the side's leg (``1`` Buy, ``2`` Sell) on a
  hedge account behind the core one-way emulation. Spot has no position
  object: there the actuator is absent and the fail-safe stays state-only.
  Whether the parent's position is there is decided from the venue position
  and the run's share of it, never from the parent's own entry row: reducing
  fills net the run's entry rows oldest first, whatever entry they close, so
  a parent whose row was netted away may still be the engine's open parent.
  A position that also holds exposure the run does not own gets no
  whole-position stop, the rule the core one-way emulation follows for a
  whole-row exit on such a leg: a write there is refused, and the reconcile
  pass takes the fail-safe stops off a position once it shows such exposure.
  A parent's stop such a position cannot carry is suspended: the feed does
  not report its absence as an edit, and once the position holds only the
  run's exposure, the next fail-safe write of it (the reconcile pass's
  re-arm, or an engine write that comes first) carries all of them in one
  merge; each stays suspended until the venue is known to carry it
  (:attr:`TradingStopLayers.suspended`). The engine is told the suspended
  parents (:meth:`_FailsafeMixin._publish_failsafe_withheld`) and blocks new
  entries on the symbol meanwhile: the venue carries no stop for them.
- **The shared trading stop.** The fail-safe stop is not the only writer of
  that attribute: the one-way trailing attach
  (``_ExecutionMixin._execute_exit_trading_stop``) and the hedge-leg bracket
  replication (:meth:`~_PositionsMixin.amend_bracket`) write it for whole-row
  exits, and another entry of the same position can carry one of those while
  a partial bracket protects this one. Every write therefore sends the merge
  of two layers kept per ``positionIdx`` (:class:`TradingStopLayers`): the
  levels the exits' writers asked for last (the *owner* layer), and the
  fail-safe component of every parent with a fail-safe stop on the position
  (:meth:`_FailsafeMixin._merged_trading_stop`). The venue's one stop is the
  worst case of everything on the position, so no venue stop fires before a
  software leg of any parent while the bot runs; an owner's stop-loss or
  trailing stop keeps the field. A parent may therefore be covered by a
  venue stop that is not its own level (looser, or a whole-row exit's): the
  plugin logs it once per parent and level, and still reports the parent's
  own component as carried. A fail-safe write that leaves the merged levels
  as the venue carries them sends nothing (a re-send would reset a trailing
  stop the venue has moved). The layers persist on the run's journal (keyed
  events), so a restarted process merges the same way.
- **The protection guard.** Every write is announced with ``expect`` before
  it leaves and ``settle`` after the answer, on the trading-stop key of the
  position, exactly like the exits' writers: the bot's own write is never
  judged, and a stop someone else moves or removes is reported by the guard.
- **The observation feed**, :meth:`_FailsafeMixin._feed_native_failsafe_observations`.
  The reconcile pass reports the fail-safe component the venue's trading
  stop carries for every parent that wrote one on a live position, and for
  every live entry row of the run, keyed by the parent ref the actuator
  wrote under. A venue view an own write explains reports that write's
  component of the parent (absent when the write held none); any other view
  is reported as it is, so the manager judges it an external edit. A
  component whose parent has no live stop leg any more (a crash between the
  leg's end and its clear) is removed by the same pass, and so is one a
  write took off the position without the venue being seen carrying the
  removal (an unknown outcome, or a crash before the answer).
- **A fail-safe stop firing.** Bybit materialises the fired stop as a market
  order with an empty ``orderLinkId``. The fail-safe stops each parent
  carried, with the time they stood and the levels standing then (a write
  not yet known to have landed stays pending beside the levels it
  replaces), are journalled
  (:data:`NATIVE_FAILSAFE_STOPS_EVENT`): a fired stop field no live
  bracket-ownership row of the position carries is booked as the parent's
  own stop-loss fill (:meth:`_FailsafeMixin._failsafe_stop_label_at`) when
  it executed while one of them was known to stand whatever the venue clock's
  offset, and is ambiguous when only some offsets within the venue clock bound
  put it there, or only a pending write's levels.
"""
import asyncio
import copy
import logging
from abc import ABC
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from decimal import Decimal
from time import time as epoch_time
from typing import TYPE_CHECKING, Awaitable, Callable, NamedTuple

from pynecore.core.broker.exceptions import (
    OrderDispositionUnknownError,
    VenueWritesQuarantinedError,
)
from pynecore.core.broker.models import LegType
from pynecore.core.broker.native_failsafe_manager import NativeBracketSnapshot
from pynecore.core.broker.protection_guard import ProtectionLevels
from pynecore.core.broker.store_helpers import (
    BRACKET_OWN_STATE_ACTIVE,
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    EXTRAS_KEY_BRACKET_OWN_LEG_ID,
    EXTRAS_KEY_BRACKET_OWN_SL,
    EXTRAS_KEY_BRACKET_OWN_SOFTWARE,
    EXTRAS_KEY_BRACKET_OWN_STATE,
    EXTRAS_KEY_BRACKET_OWN_TP,
    EXTRAS_KEY_BRACKET_OWN_TRAIL_OFFSET,
    EXTRAS_KEY_LEG_KIND,
    EXTRAS_KEY_PARENT_ENTRY_DISPATCH_REF,
    EXTRAS_KEY_TRIGGER_LEVEL,
    LEG_KIND_SL_PARTIAL,
    LEG_KIND_TRAIL_PARTIAL,
    iter_active_bracket_ownerships,
    iter_active_engine_trigger_partial_legs,
)

from .exceptions import (
    AMBIGUOUS_DISPOSITION_CODES,
    BybitAPIError,
    BybitError,
    BybitPositionDataError,
    is_trading_stop_zero_position_reject,
    map_broker_error,
    reject_error,
    traceback_wanted,
)
from .helpers import (
    CATEGORY_SPOT,
    CORE_CLIENT_ORDER_ID_EXTRA,
    REST_TIMEOUT_S,
    TIMESTAMP_RETRY_COUNT,
    TRADING_STOP_KEY_PREFIX,
    VENUE_CLOCK_WIDE_BOUNDS,
    VenueClockBounds,
    format_decimal,
    round_price,
    trading_stop_key,
    trading_stop_levels,
    wire_link_id,
)
from .positions import HEDGE_IDX_BUY, HEDGE_IDX_SELL
from .protection import _ProtectionMixin
from .rest import timestamp_retry_while

if TYPE_CHECKING:
    from pynecore.core.broker.storage import OrderRow

    from .models import InstrumentInfo

logger = logging.getLogger(__name__)

#: ``(take-profit, stop-loss, trailing distance)`` of a trading stop, or
#: ``(stop, profit, trailing)`` of a fail-safe component; ``None``: absent.
Triple = tuple[float | None, float | None, float | None]

_NONE3: Triple = (None, None, None)

#: Keyed store event holding the :class:`TradingStopLayers` of one
#: ``positionIdx`` (the key).
TRADING_STOP_LAYERS_EVENT = 'trading_stop_layers'

#: Key of the :data:`TRADING_STOP_LAYERS_EVENT` marker the run journals with
#: its first layer: without it the run's trading stops predate the layers.
_LAYERS_JOURNALLED_KEY = 'journalled'

#: Keyed store event holding, per ``{positionIdx}:{parent ref}``, when a
#: fail-safe stop of the parent stood on the position: a fired stop no
#: bracket-ownership row explains is attributed from it.
NATIVE_FAILSAFE_STOPS_EVENT = 'native_failsafe_stops'

#: Audit event of every fail-safe write (sent or found already in place).
NATIVE_FAILSAFE_PUT_EVENT = 'native_failsafe_sl_put'

#: Audit event of a fail-safe component the plugin removed because its parent
#: has no live stop leg any more.
NATIVE_FAILSAFE_ORPHAN_EVENT = 'native_failsafe_orphan_cleared'

#: Key of a :data:`NATIVE_FAILSAFE_STOPS_EVENT` record holding the landing,
#: leaving and doubted times of its stand intervals (:func:`_stand_intervals`),
#: beside the six-field intervals themselves, so a reader of the six-field form
#: reads and rewrites them unchanged.
_STAND_TIMES_KEY = 'stand_times'

#: Key of a :data:`NATIVE_FAILSAFE_STOPS_EVENT` record holding ``[until,
#: venue ms]`` of each teardown a view of the flat position caused: the
#: intervals that ended at local ``until`` stood, on the venue clock, until
#: the position went flat at ``venue ms`` (the view's ``updatedTime``).
_FLAT_ENDS_KEY = 'flat_ends'

#: Writes per position whose merged levels the venue may still show.
_MAX_SENT = 16

#: Parents remembered per position for the observation feed.
_MAX_REFS = 64

#: Stand intervals kept per parent and position.
_MAX_INTERVALS = 8

#: How long the stand record of a fail-safe stop outlives its removal: a fired
#: stop's execution can be delivered late (the backfill after an outage).
_STOP_RECORD_RETENTION_MS = 7 * 86_400_000

#: The latest after a fail-safe write left that the venue answers it: the
#: request in up to the timestamp retries' attempts, each bounded by the
#: per-phase timeouts (connect, write, read, pool) of :data:`REST_TIMEOUT_S`.
#: Bounds the sure stand of an interval journalled without its landing and
#: leaving times (:func:`_sure_stand`).
_STAND_WRITE_ANSWER_MAX_MS = (TIMESTAMP_RETRY_COUNT + 1) * 4 * int(REST_TIMEOUT_S * 1000)

#: ``stopOrderType`` of a fired position stop-loss and trailing stop.
_STOP_FIRE_TYPES = frozenset({'StopLoss', 'TrailingStop'})

#: The ownership-row extras key of the trading-stop field a fired leg type
#: comes from: the request sends ``stopLoss`` and ``trailingStop`` apart, and
#: the venue fires each under its own ``stopOrderType``.
_OWNED_FIELDS = {
    LegType.STOP_LOSS: EXTRAS_KEY_BRACKET_OWN_SL,
    LegType.TRAILING_STOP: EXTRAS_KEY_BRACKET_OWN_TRAIL_OFFSET,
    LegType.TAKE_PROFIT: EXTRAS_KEY_BRACKET_OWN_TP,
}


def _row_owns_field(row: 'OrderRow', leg: LegType) -> bool:
    """Whether a bracket-ownership row puts the field of a fired ``leg`` on the venue.

    A fired stop-loss is the ``stopLoss`` field, a fired trailing stop the
    ``trailingStop`` field: a trailing-only row sends no static stop. A row
    the core guards in software carries no venue bracket.
    """
    extras = row.extras or {}
    name = _OWNED_FIELDS.get(leg)
    return (name is not None and extras.get(name) is not None
            and not extras.get(EXTRAS_KEY_BRACKET_OWN_SOFTWARE))


def _float_or_none(raw: object) -> float | None:
    """A journalled level, ``None`` when absent or unreadable."""
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    return float(raw)


def _triple(raw: object) -> Triple:
    """A journalled triple; absent fields (and an unreadable record) read ``None``."""
    if not isinstance(raw, list) or len(raw) != 3:
        return _NONE3
    return _float_or_none(raw[0]), _float_or_none(raw[1]), _float_or_none(raw[2])


def _component_of(snapshot: NativeBracketSnapshot) -> Triple:
    """The fail-safe component a snapshot asks for: ``(stop, profit, trailing)``."""
    return snapshot.stop_level, snapshot.profit_level, snapshot.trailing_stop


def _has_stop(component: Triple) -> bool:
    """Whether a fail-safe component asks for a stop (a stop level or a trailing)."""
    return component[0] is not None or component[2] is not None


def _stand_intervals(record: dict) -> list[list]:
    """The readable stand intervals of a stand record, copied.

    Each is ``[since, until, stop, trailing, exit id, effective, landed,
    leaving, doubted]``: ``since`` is when the write of the levels left,
    ``until`` is ``None`` while the stop may stand, and ``effective`` tells
    whether the venue is known to have carried the levels (a landed write,
    or a view of the merge); a write not yet known to have landed leaves its
    interval pending (``False``). ``landed`` is when the interval became
    effective, and ``leaving`` when the first write that may have taken the
    parent's stop off the position left (a clear, the orphan rule, a shared
    position), unless its outcome turned out unknown: the venue may take a
    write at any moment between its send and its answer, so the stop surely
    stood only between the two (:func:`_sure_stand`). ``doubted`` is when
    the first such write whose outcome turned out unknown left: the venue
    may have taken the stop off then, which the end of the interval settles.

    The record journals the first six fields as its ``intervals`` and the
    three times apart (:data:`_STAND_TIMES_KEY`, by the interval's ``since``
    and levels; :func:`_stand_record`). Times not journalled (a record
    written before they were, an interval two of which share that key) read
    ``None``.
    """
    items = [item for item in record.get('intervals') or ()
             if isinstance(item, list) and len(item) == 6 and isinstance(item[0], int)
             and (item[1] is None or isinstance(item[1], int))]
    keys = [(item[0], _float_or_none(item[2]), _float_or_none(item[3])) for item in items]
    times: dict[tuple, tuple[int | None, int | None, int | None]] = {}
    for entry in record.get(_STAND_TIMES_KEY) or ():
        if isinstance(entry, list) and len(entry) == 6 and isinstance(entry[0], int):
            times[(entry[0], _float_or_none(entry[1]), _float_or_none(entry[2]))] = (
                entry[3] if isinstance(entry[3], int) else None,
                entry[4] if isinstance(entry[4], int) else None,
                entry[5] if isinstance(entry[5], int) else None)
    intervals: list[list] = []
    for item, key in zip(items, keys):
        landed, leaving, doubted = (times.get(key, (None, None, None)) if keys.count(key) == 1
                                    else (None, None, None))
        intervals.append([item[0], item[1], _float_or_none(item[2]),
                          _float_or_none(item[3]),
                          item[4] if isinstance(item[4], str) and item[4] else None,
                          item[5] is True, landed, leaving, doubted])
    return intervals


def _flat_ended(record: dict, intervals: list[list], exec_ms: int) -> list[list]:
    """``intervals`` with the end a flat view set taken off for a fire that executed before it.

    A teardown caused by a view of the flat position ends the open intervals
    at the local moment the view arrived, after the fill that took the
    position flat: its execution may arrive later still, and its local clock
    range reaches past that end. On the venue clock the stop stood until the
    position went flat, at the view's ``updatedTime`` (a fill stamps it with
    its ``execTime``), so a fire stamped no later than that executed while
    the interval stood: its end is no boundary for it (``until`` ``None``).
    A fire stamped later executed on a flat position, and the end stays.

    :param exec_ms: The fire's venue-clocked ``execTime``; ``0`` when unknown.
    """
    if exec_ms <= 0:
        return intervals
    ends = {item[0]: item[1] for item in record.get(_FLAT_ENDS_KEY) or ()
            if isinstance(item, list) and len(item) == 2
            and isinstance(item[0], int) and isinstance(item[1], int)}
    return [[item[0], None, *item[2:]]
            if item[1] is not None and exec_ms <= ends.get(item[1], 0) else item
            for item in intervals]


def _stand_record(record: dict, intervals: list[list]) -> dict:
    """``record`` holding ``intervals`` (:func:`_stand_intervals`): the six-field lists and their times apart."""
    keys = [(item[0], item[2], item[3]) for item in intervals]
    return {
        **{name: value for name, value in record.items()
           if name not in ('intervals', _STAND_TIMES_KEY)},
        'intervals': [item[:6] for item in intervals],
        _STAND_TIMES_KEY: [[*key, *item[6:9]] for item, key in zip(intervals, keys)
                           if keys.count(key) == 1
                           and any(moment is not None for moment in item[6:9])],
    }


def _stand_key(interval: list) -> tuple[int, float | None, float | None]:
    """The identity of a stand interval in its record: when its write left, and its levels.

    Unique within a record this version writes: an interval appended in the
    millisecond of another of the same levels is dated earlier
    (:meth:`~_FailsafeMixin._open_failsafe_stop_record`).
    """
    return interval[0], _float_or_none(interval[2]), _float_or_none(interval[3])


class _StandOpen(NamedTuple):
    """What one :meth:`~_FailsafeMixin._open_failsafe_stop_record` changed in a stand record, for its undo.

    :ivar created: Whether the record did not exist before.
    :ivar appended: The key (:func:`_stand_key`) of the pending interval it
        appended, ``None`` when it appended none.
    :ivar relabelled: The key of the open interval whose exit id it set,
        with the exit id before and the one it set; ``None`` when it set none.
    :ivar trimmed: The oldest intervals it dropped to keep
        :data:`_MAX_INTERVALS`.
    :ivar fields: Record field -> ``(value before, value it set)``, for the
        fields it changed.
    """
    created: bool
    appended: tuple[int, float | None, float | None] | None
    relabelled: tuple[tuple[int, float | None, float | None], str | None, str] | None
    trimmed: tuple[list, ...]
    fields: dict[str, tuple[object, object]]


def _sure_stand(interval: list) -> tuple[int, int | None] | None:
    """The local times an effective stand interval surely held its stop (:func:`_stand_intervals`).

    From when it landed (the venue took the write by its answer) to right
    before the first write that may have taken the stop off left (the venue
    may take that write at once), or to its end when no such write left:
    a replacement of the parent's levels ends it when the new levels landed,
    which surely stand from then on. A clear of unknown outcome (no answer,
    or a server-side failure) is judged as not taken until a later write or
    view settles it (:meth:`~_FailsafeMixin._unleave_failsafe_stop_records`),
    so the sure stand of an open interval runs past its send then; once the
    interval ended, the venue took the stop off by then, maybe already at
    that send, and the sure stand ends right before the first such send
    (``doubted``). A process that ended with the clear out keeps its leaving
    time, and the sure stand ends at its send.
    An interval journalled without these
    times is bounded by its write's latest answer
    (:data:`_STAND_WRITE_ANSWER_MAX_MS`) on both edges: the write that put it
    on was answered no later than that after it left, and the one that ended
    it left no earlier than that before its end.

    :return: ``(start, end)``, ``end`` ``None`` while open; ``None`` when it
        surely held at no time.
    """
    since, until, landed, leaving, doubted = (interval[0], interval[1], *interval[6:9])
    if landed is None:
        start = since + _STAND_WRITE_ANSWER_MAX_MS
        end = None if until is None else until - _STAND_WRITE_ANSWER_MAX_MS
    else:
        start = landed
        end = until
    if leaving is not None:
        end = leaving - 1 if end is None else min(end, leaving - 1)
    if end is not None and until is not None and doubted is not None:
        end = min(end, doubted - 1)
    if end is not None and end < start:
        return None
    return start, end


def _fire_reach(exec_ms: int, bounds: VenueClockBounds) -> tuple[int, int]:
    """The local times a fire at the venue-clocked ``exec_ms`` can have happened at.

    The venue clock leads the local one by up to the lead bound of
    ``bounds`` and trails it by up to its trail bound
    (:class:`~pynecore_bybit.helpers.VenueClockBounds`): from ``exec_ms``
    minus the lead bound to ``exec_ms`` plus the trail bound.
    """
    return exec_ms - bounds.lead_ms, exec_ms + bounds.trail_ms


def _stand_reach(spans: list[tuple[int, int | None]], low: int, high: int) -> str:
    """How the stand spans meet the local time range ``[low, high]``.

    Each span is ``(since, until)``, ``until`` ``None`` while open; spans
    that overlap or touch join into one stand.

    :return: ``'covered'`` when the joined stand holds the whole range,
        ``'touched'`` when it holds part of it, ``'apart'`` when none.
    """
    if not any(since <= high and (until is None or until >= low) for since, until in spans):
        return 'apart'
    cursor = low
    for since, until in sorted(spans, key=lambda span: span[0]):
        if until is not None and until < cursor:
            continue
        if since > cursor:
            break
        if until is None or until >= high:
            return 'covered'
        cursor = until
    return 'touched'


class _StandOption(NamedTuple):
    """A stand interval that may have carried a fired stop, as fire attribution ranks it.

    :ivar looseness: The fired field's level, larger when less protective.
    :ivar level: The fired field's level as journalled.
    :ivar effective: Whether the venue is known to have carried it.
    :ivar since: When its write left.
    :ivar labels: ``(exit id, parent Pine entry id)`` a fire is booked under.
    """
    looseness: float
    level: float
    effective: bool
    since: int
    labels: tuple[str, str | None]


@dataclass
class TradingStopLayers:
    """What the trading stop of one ``positionIdx`` is made of.

    :ivar owner: ``(take-profit, stop-loss, trailing distance)`` the exits'
        writers asked for last, as sent.
    :ivar side: The position side the stop protects (``'buy'`` / ``'sell'``),
        when known.
    :ivar failsafes: Parent ref -> the fail-safe component its snapshot asks
        for: ``(stop, profit, trailing)`` as the snapshot carries them.
    :ivar clearing: Parent ref -> a component taken out of the merge (by a
        write, or by the orphan rule,
        :meth:`_FailsafeMixin._apply_orphan_rule`) that the venue may still
        carry, until the venue is known to carry a merge without it (a
        landed write, or a view of the merge): a write of unknown outcome, or
        one a crash cut short, may have left it on the venue, and the
        reconcile pass sends the removal again
        (:meth:`_FailsafeMixin._retire_orphan_failsafe_components`).
    :ivar suspended: Parent ref -> the component the parent asked for last
        that the position cannot carry while it also holds exposure the run
        does not own: a write of it refused there, a clear of another parent
        that took it off with the rest, or the reconcile pass taking every
        fail-safe stop off once the position shows such exposure
        (:meth:`_FailsafeMixin._retire_orphan_failsafe_components`). The
        observation feed reports nothing for such a parent, since the venue
        lacks its stop by the plugin's own rule, not by an edit; the engine
        is told every suspended parent once the journal holds it
        (:meth:`_FailsafeMixin._publish_failsafe_withheld`) and blocks new
        entries meanwhile. Once the
        position holds only the run's exposure, the next fail-safe write of
        it carries every suspended component (the reconcile pass's re-arm,
        :meth:`_FailsafeMixin._rearm_suspended_failsafe_components`, or an
        engine write that comes first), and a component stays here until
        the venue is known to carry that merge
        (:meth:`_FailsafeMixin._failsafe_stops_landed`).
    :ivar refs: Every parent that wrote a component on the position, oldest
        first, a cleared one included: the observation feed reports them all
        (a suspended one excepted).
    :ivar sent: The writes whose merged levels the venue may still show,
        oldest first: ``(merged triple, fail-safe components at the write)``.
    :ivar landed: The merged triple the venue is known to carry in this
        process (a confirmed write, or a view of the merge), ``None`` when
        unknown.
    :ivar owner_write: The id of the exit write whose levels :attr:`owner`
        holds (:attr:`~_BybitBase._owner_writes_seq`),
        ``0`` for levels this process did not write (none, or restored from
        the journal).
    :ivar owner_refused: Exit writes the venue refused after a later one
        took the owner layer over, by id. A refusal of that later write puts
        back what stood before them all
        (:meth:`_FailsafeMixin._owner_trading_stop_refused`). Kept only while
        a write of the position is in flight
        (:meth:`_FailsafeMixin._forget_unreachable_owner_refusals`), and none
        older than :attr:`owner_ended`.
    :ivar owner_ended: The id of the newest exit write that ended without a
        refusal (landed, or of unknown outcome; ``0`` for none in this
        process): a refusal is put back only along writes refused in turn,
        so none older than it is ever put back
        (:meth:`_FailsafeMixin._owner_write_ended`).
    """
    owner: Triple = _NONE3
    side: str | None = None
    failsafes: dict[str, Triple] = field(default_factory=dict)
    clearing: dict[str, Triple] = field(default_factory=dict)
    suspended: dict[str, Triple] = field(default_factory=dict)
    refs: list[str] = field(default_factory=list)
    sent: list[tuple[Triple, dict[str, Triple]]] = field(default_factory=list)
    landed: Triple | None = None
    owner_write: int = 0
    owner_refused: dict[int, 'OwnerWrite'] = field(default_factory=dict)
    owner_ended: int = 0

    def to_payload(self) -> dict:
        """Serialize for the journal (everything except :attr:`landed` and the owner writes' ids)."""
        return {
            'owner': list(self.owner),
            'side': self.side,
            'failsafes': {ref: list(levels) for ref, levels in self.failsafes.items()},
            'clearing': {ref: list(levels) for ref, levels in self.clearing.items()},
            'suspended': {ref: list(levels) for ref, levels in self.suspended.items()},
            'refs': list(self.refs),
            'sent': [[list(merged), {ref: list(levels) for ref, levels in components.items()}]
                     for merged, components in self.sent],
        }

    @classmethod
    def from_payload(cls, payload: dict) -> 'TradingStopLayers':
        """Rebuild from :meth:`to_payload` output; unreadable parts read empty."""
        side = payload.get('side')
        failsafes = payload.get('failsafes')
        clearing = payload.get('clearing')
        suspended = payload.get('suspended')
        sent: list[tuple[Triple, dict[str, Triple]]] = []
        for record in payload.get('sent') or ():
            if isinstance(record, list) and len(record) == 2 and isinstance(record[1], dict):
                sent.append((_triple(record[0]),
                             {str(ref): _triple(levels) for ref, levels in record[1].items()}))
        return cls(
            owner=_triple(payload.get('owner')),
            side=side if side in ('buy', 'sell') else None,
            failsafes=({str(ref): _triple(levels) for ref, levels in failsafes.items()}
                       if isinstance(failsafes, dict) else {}),
            clearing=({str(ref): _triple(levels) for ref, levels in clearing.items()}
                      if isinstance(clearing, dict) else {}),
            suspended=({str(ref): _triple(levels) for ref, levels in suspended.items()}
                       if isinstance(suspended, dict) else {}),
            refs=[str(ref) for ref in payload.get('refs') or ()],
            sent=sent,
        )

    def note_ref(self, ref: str) -> None:
        """Remember that ``ref`` wrote a component on the position."""
        if ref in self.refs:
            return
        self.refs.append(ref)
        del self.refs[:-_MAX_REFS]

    def reset(self) -> None:
        """Forget everything but the side: the position flipped."""
        self.owner = _NONE3
        self.owner_write = 0
        self.owner_refused.clear()
        self.owner_ended = 0
        self.failsafes.clear()
        self.clearing.clear()
        self.suspended.clear()
        self.refs.clear()
        self.sent.clear()
        self.landed = None

    def restore(self, saved: 'TradingStopLayers') -> None:
        """Take every field over from ``saved``, a copy nothing else uses, in place."""
        self.owner = saved.owner
        self.side = saved.side
        self.failsafes = saved.failsafes
        self.clearing = saved.clearing
        self.suspended = saved.suspended
        self.refs = saved.refs
        self.sent = saved.sent
        self.landed = saved.landed
        self.owner_write = saved.owner_write
        self.owner_refused = saved.owner_refused
        self.owner_ended = saved.owner_ended

    def take_off(self, removed: dict[str, Triple]) -> None:
        """Move ``removed`` from :attr:`failsafes` to :attr:`clearing`."""
        for ref in removed:
            self.failsafes.pop(ref, None)
        self.clearing.update(removed)

    def suspend(self, removed: dict[str, Triple]) -> None:
        """Keep ``removed``, taken off a shared position, for the re-arm.

        A parent already suspended keeps the newer component it asked for.
        """
        for ref, levels in removed.items():
            self.suspended.setdefault(ref, levels)

    def put_back(self, restore: dict[str, Triple | None],
                 clearing: dict[str, Triple], suspended: dict[str, Triple]) -> None:
        """Undo the component changes of a write the venue refused.

        :param restore: Parent ref -> the component it held before the
            write, ``None`` when it held none.
        :param clearing: :attr:`clearing` before the write.
        :param suspended: :attr:`suspended` before the write.
        """
        for ref, levels in restore.items():
            if levels is None:
                self.failsafes.pop(ref, None)
            else:
                self.failsafes[ref] = levels
        self.clearing = dict(clearing)
        self.suspended = dict(suspended)

    def note_sent(self, merged: Triple) -> dict[str, Triple]:
        """Record a write of ``merged`` carrying the current fail-safe components.

        :return: The components recorded, for :meth:`drop_sent`.
        """
        components = dict(self.failsafes)
        record = (merged, components)
        if not (self.sent and self.sent[-1] == record):
            self.sent.append(record)
            del self.sent[:-_MAX_SENT]
        return components

    def drop_sent(self, merged: Triple, components: dict[str, Triple]) -> None:
        """Withdraw the newest record of a write the venue definitively refused."""
        record = (merged, components)
        for index in range(len(self.sent) - 1, -1, -1):
            if self.sent[index] == record:
                del self.sent[index]
                return


@dataclass(frozen=True)
class OwnerWrite:
    """One trading-stop write of an exit's writer, as :meth:`_FailsafeMixin._owner_trading_stop` recorded it.

    :ivar merged: The triple the write sends.
    :ivar previous: The owner levels before the write.
    :ivar components: The fail-safe components the write carries.
    :ivar row_coid: The journal row the written levels persist on.
    :ivar write: The write's id
        (:attr:`~_BybitBase._owner_writes_seq`).
    :ivar previous_write: The id of the write whose levels ``previous``
        are (:attr:`TradingStopLayers.owner_write`).
    """
    merged: Triple
    previous: Triple
    components: dict[str, Triple]
    row_coid: str | None
    write: int
    previous_write: int


class _FailsafeMixin(_ProtectionMixin, ABC):
    """The native fail-safe stop: actuator, shared trading-stop layers, observation feed."""

    # --- the actuator -----------------------------------------------------------

    @property
    def publish_native_failsafe_sl(
            self,
    ) -> 'Callable[[NativeBracketSnapshot], Awaitable[None]] | None':
        """The native fail-safe actuator, absent on spot.

        The runner wires the actuator into the engine when the attribute is
        not ``None``, after the engine read the capabilities (the chart
        instrument is resolved by then). A spot instrument has no position
        object to carry one stop for the whole holding, so it reads ``None``
        and the fail-safe stays state-only there. An instrument that cannot be
        resolved reads ``None`` too: no write could land anyway.
        """
        try:
            market = self._broker_market()
        except BybitError:
            return None
        if market.category == CATEGORY_SPOT:
            return None
        return self._publish_native_failsafe_sl

    async def _publish_native_failsafe_sl(self, snapshot: 'NativeBracketSnapshot') -> None:
        """Set the parent's fail-safe component of the position's trading stop.

        Full replacement of the parent's component: the snapshot's stop,
        take-profit and trailing distance replace what the parent asked for
        before, an absent level removes it, and an all-``None`` snapshot
        removes the parent's component (the clear when its last stop leg
        retired); a removed component stays journalled as clearing until
        the venue carries the removal (:attr:`TradingStopLayers.clearing`).
        The write sends the merge of the position's layers
        (:meth:`_merged_trading_stop`) with ``tpslMode=Full`` to the parent's
        ``positionIdx``. The merge keeps the worst case of everything on the
        position, so the venue stop covering the parent may not be the
        parent's own level: looser, when another parent's fail-safe stop is
        looser, or a whole-row exit's stop-loss or trailing stop, which keeps
        the field; that is logged once per parent and level
        (:meth:`_note_failsafe_cover`). A merge the venue already carries (the
        last confirmed write, or the position read before the write) sends
        nothing. It returns when the venue carries the merge, or already did
        (``34040`` "not modified"); it never reports the outcome any other
        way.

        The position is read first. Raises, so the engine records a failed
        write and degrades the fail-safe instead of believing the stop stands:

        - no journal, a symbol of another chart, or a spot instrument;
        - the parent's position is gone: the venue position of the parent's
          side is flat or holds no share of the run, or the venue answers that
          the position is flat (the zero-position reject); the engine retires
          the parent with the position;
        - the position also holds exposure the run does not own: a
          whole-position stop would close it too. The component is suspended
          (:attr:`TradingStopLayers.suspended`) for the re-arm once the
          position is the run's alone. A clear of the parent's component
          still goes out, and takes the fail-safe stops of the other parents
          off the position with it, suspended the same way: the merge
          without the parent's component would be no looser, and could be
          tighter, than the stop the venue carries, a new stop over the
          foreign exposure;
        - :class:`~pynecore.core.broker.exceptions.OrderDispositionUnknownError`
          on a transport or server-side failure of the write, the convention
          of every trading-stop write of the plugin: the write may still take
          effect, so the guard keeps its levels acceptable, and the engine's
          retry sends the same full replacement again;
        - the mapped broker error of any other answered reject, which left
          the venue as it was.

        The whole write, from the position read to the settlement, holds the
        position's trading-stop lock (:meth:`_trading_stop_lock`), and it
        starts once no exit's write of the position is in flight.

        :param snapshot: The desired component, the parent ref and its side.
        """
        await self._ensure_broker_started()
        market = await asyncio.to_thread(self._broker_market)
        ref = snapshot.parent_entry_dispatch_ref
        if market.category == CATEGORY_SPOT:
            raise BybitError(
                f"native fail-safe stop refused for parent {ref!r}: spot has no "
                f"position to carry it")
        if snapshot.symbol not in (self.symbol, market.symbol):
            raise BybitError(
                f"native fail-safe stop refused for parent {ref!r}: symbol "
                f"{snapshot.symbol!r} is not this chart's {market.symbol!r}")
        if self.store_ctx is None:
            raise BybitError(
                f"native fail-safe stop refused for parent {ref!r}: no journal to "
                f"resolve its position")
        protects = 'buy' if snapshot.parent_side == 'long' else 'sell'
        idx = (HEDGE_IDX_BUY if protects == 'buy' else HEDGE_IDX_SELL) if self._hedge() else 0
        async with self._trading_stop_lock(idx):
            await self._write_native_failsafe(snapshot, market, idx, protects)

    async def _write_native_failsafe(
            self, snapshot: 'NativeBracketSnapshot', market: 'InstrumentInfo', idx: int,
            protects: str,
    ) -> None:
        """The write of :meth:`_publish_native_failsafe_sl`, under the position's lock.

        Every fail-safe write of a position the run holds alone, the engine's
        and the reconcile pass's re-arm alike, carries every suspended
        component of a parent with a live stop leg
        (:meth:`_fold_suspended_components`): the venue goes straight to the
        merge of every parent, never through a tighter merge of only some of
        them. A component stays suspended until the venue is known to carry
        a merge with it (:meth:`_failsafe_stops_landed`), so a write refused,
        of unknown outcome, or cut short by a crash leaves it to the next
        reconcile pass.
        """
        assert self.store_ctx is not None
        ref = snapshot.parent_entry_dispatch_ref
        component = _component_of(snapshot)
        key = trading_stop_key(idx)
        # An exit's write already in flight was merged from the layers before
        # this one: answered after this write lands, it would put the older
        # components back.
        await self._await_protection_idle(key)
        read_started_at = epoch_time()
        venue, shared = await self._failsafe_position_view(market, idx, protects, snapshot,
                                                           component)
        layers_map = self._trading_stop_layers_map()
        layers = self._trading_stop_layers(idx, market)
        before = copy.deepcopy(layers)
        if layers.side not in (None, protects):
            # The position flipped since the layers were written: nothing of
            # them protects the position the parent holds.
            layers.reset()
        layers.side = protects
        if (layers.landed is None and venue is not None
                and self._view_postdates_own_writes(key, read_started_at)
                and trading_stop_levels(*self._merged_trading_stop(layers, market)).matches(
                    venue, 0.5 * float(market.tick_size_str))):
            layers.landed = self._merged_trading_stop(layers, market)
        orphaned = self._apply_orphan_rule(layers, keep=ref)
        previous = layers.failsafes.get(ref)
        # A clear on a position that holds foreign exposure takes every
        # fail-safe stop off it: the rest of them merged would be a new stop
        # over that exposure. Their parents still want them: suspended, they
        # are written again once the position is the run's alone.
        removed = ({other: levels for other, levels in layers.failsafes.items()
                    if other != ref} if shared else {})
        if removed:
            logger.warning(
                "Bybit position %s holds exposure the run does not own: the clear of "
                "parent %r takes the native fail-safe stops of %s off it too, until the "
                "position holds only the run's exposure again",
                idx, ref, sorted(removed),
            )
        restore: dict[str, Triple | None] = dict(removed)
        clearing = dict(layers.clearing)
        suspended = dict(layers.suspended)
        layers.suspend(removed)
        if component == _NONE3:
            layers.suspended.pop(ref, None)
            if previous is not None:
                removed[ref] = previous
        else:
            layers.failsafes[ref] = component
            layers.clearing.pop(ref, None)
            if ref in layers.suspended:
                layers.suspended[ref] = component
        restore[ref] = previous
        folded = () if shared else self._fold_suspended_components(
            layers, market, idx, protects, ref, restore)
        # A removed component stays journalled as clearing until the venue
        # carries the merge without it: a crash before the answer leaves the
        # removal to the reconcile pass.
        layers.take_off(removed)
        layers.note_ref(ref)
        merged = self._merged_trading_stop(layers, market)
        owner = layers.owner
        unchanged = merged == layers.landed
        written = (snapshot, *folded)
        stands: dict[str, _StandOpen | None] = {}

        def log_puts(*, sent: bool) -> None:
            for put in written:
                self._log_failsafe_put(put, idx, merged, sent=sent)

        try:
            with self._journal_transaction():
                self._audit_orphans(idx, orphaned)
                # The write leaves every clearing component out of the merge.
                left = list(layers.clearing)
                left_ms = self._leave_failsafe_stop_records(idx, left)
                for each in written:
                    each_ref = each.parent_entry_dispatch_ref
                    if _has_stop(_component_of(each)):
                        stands[each_ref] = self._open_failsafe_stop_record(
                            idx, each_ref, protects, self._failsafe_parent_entry(each_ref),
                            _component_of(each))
                components = layers.note_sent(merged)
                self._persist_trading_stop_layers(idx)
                if unchanged:
                    self._failsafe_stops_landed(idx)
                    log_puts(sent=False)
        except BaseException:
            layers_map[idx] = before
            raise
        if unchanged:
            self._note_failsafe_cover(idx, market)
            return

        def refused(held: bool = True) -> None:
            # The layers of a position gone since are gone with it: the next
            # position's never held this write's components.
            if held:
                self._failsafe_write_refused(idx, merged, components, restore, clearing,
                                             suspended)
            for stand_ref, opened in stands.items():
                # The stop standing is still the one before the write.
                self._undo_failsafe_stop_open(idx, stand_ref, opened)
            self._unleave_failsafe_stop_records(idx, left, left_ms, unknown=False)

        levels = trading_stop_levels(*merged)
        row_coid, _retiring = self._trading_stop_write_owner(str(idx), ref)
        write = self._expect_protection(
            key, levels, row_coid=self._trading_stop_record_row(idx, protects, row_coid),
            protects=protects)
        try:
            # The run may see the position go while the write is out (a
            # reducing fill retires it without the trading-stop lock) and the
            # next position open on the same index: a ``10002`` answer is
            # signed anew only while the guard still holds the write, which
            # it forgets with the position. Otherwise the refusal is the answer.
            with timestamp_retry_while(lambda: write in self._protection_write_ids):
                await self._call('/v5/position/trading-stop', method='post',
                                 body=self._trading_stop_body(market, idx, merged),
                                 auth=True)
        except VenueWritesQuarantinedError:
            # Refused before it left the client: the venue is as it was.
            self._settle_protection(key, None, rejected=levels, write=write)
            refused()
            raise
        except BybitAPIError as e:
            if e.ret_code == 34040:
                # "Not modified": the venue already carries the merge.
                self._trading_stop_taken(
                    idx, merged, key, owner, self._settle_protection(key, levels, write=write))
                log_puts(sent=True)
                return
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                self._settle_protection(key, None, write=write)
                self._trading_stop_outcome_unknown(idx)
                self._unleave_failsafe_stop_records(idx, left, left_ms, unknown=True)
                raise OrderDispositionUnknownError(
                    f"Bybit native fail-safe stop write on position {idx}: server-side "
                    f"failure (retCode={e.ret_code}); disposition unknown",
                    client_order_id=ref, cause=e,
                ) from e
            current = self._settle_protection(key, None, rejected=levels, write=write)
            refused(current)
            if is_trading_stop_zero_position_reject(e):
                if current:
                    # A write of a position gone since says nothing of the next one's,
                    # nor its refusal of the trading stop the venue holds now.
                    self._forget_protection(key)
                    # A flat position carries no trading stop, a handed-over one neither.
                    self._venue_proved_bare(idx)
                raise BybitError(
                    f"native fail-safe stop refused for parent {ref!r}: position {idx} "
                    f"is flat on the venue ({e})") from e
            mapped = map_broker_error(e)
            if mapped is not None:
                raise mapped from e
            raise reject_error(e) from e
        except BaseException as e:
            self._settle_protection(key, None, write=write)
            self._trading_stop_outcome_unknown(idx)
            self._unleave_failsafe_stop_records(idx, left, left_ms, unknown=True)
            if isinstance(e, BybitError):
                raise OrderDispositionUnknownError(
                    f"Bybit native fail-safe stop write on position {idx}: transport "
                    f"failure; disposition unknown",
                    client_order_id=ref, cause=e,
                ) from e
            raise
        self._trading_stop_taken(
            idx, merged, key, owner, self._settle_protection(key, levels, write=write))
        log_puts(sent=True)

    @staticmethod
    def _fold_suspended_components(
            layers: TradingStopLayers, market: 'InstrumentInfo', idx: int,
            protects: str, ref: str, restore: dict[str, Triple | None],
    ) -> tuple['NativeBracketSnapshot', ...]:
        """Put every suspended component of the other parents into the write being built.

        Called by :meth:`_write_native_failsafe` for a position the run holds
        alone, after the orphan rule (:meth:`_apply_orphan_rule`) dropped the
        suspended stops of parents without a live stop leg. Each component
        joins :attr:`TradingStopLayers.failsafes` and stays suspended:
        :meth:`_failsafe_stops_landed` ends the suspension once the venue is
        known to carry the merge.

        :param ref: The parent the write is for (its own component is set by
            the caller).
        :param restore: Updated with the component each folded parent held
            before, for a refusal (:meth:`_failsafe_write_refused`).
        :return: One snapshot per folded component (generation ``0``), for
            the stand records and the audit of the write.
        """
        folded: list[NativeBracketSnapshot] = []
        for other, levels in list(layers.suspended.items()):
            if other == ref:
                continue
            restore.setdefault(other, layers.failsafes.get(other))
            layers.failsafes[other] = levels
            layers.clearing.pop(other, None)
            layers.note_ref(other)
            folded.append(NativeBracketSnapshot(
                parent_entry_dispatch_ref=other, symbol=market.symbol,
                parent_side='long' if protects == 'buy' else 'short',
                stop_level=levels[0], profit_level=levels[1], trailing_stop=levels[2],
                generation=0,
            ))
        if folded:
            logger.info(
                "Bybit position %s holds only the run's exposure: the native fail-safe "
                "of %s comes back with the write of parent %r",
                idx, sorted(snap.parent_entry_dispatch_ref for snap in folded), ref,
            )
        return tuple(folded)

    def _apply_orphan_rule(
            self, layers: TradingStopLayers, *, keep: str | None = None, active: bool = False,
    ) -> dict[str, Triple]:
        """Take the components of parents without a live stop leg out of every merge.

        A parent whose component asks for a stop but whose journal holds no
        live stop-loss or trailing leg row has nothing for the stop to
        protect (a crash between the leg's end and its clear, or a leg that
        ended while its stop was suspended). A parent's suspended component
        and the copy a fold put back among the active ones
        (:meth:`_fold_suspended_components`, kept there by a write of
        unknown outcome) are one component, and the rule takes both out
        together: the suspended one is forgotten, the active one moves to
        :attr:`TradingStopLayers.clearing` (the venue may carry it, until it
        is known to carry a merge without it). Every fail-safe write applies
        the rule to the suspended parents before it merges
        (:meth:`_write_native_failsafe`, the reconcile pass's re-arm
        included), so the plugin never puts back on its own a stop that
        protects nothing; the reconcile pass's removal
        (:meth:`_clear_orphan_failsafe_components`) applies it to every
        parent (``active``), the one way an orphan the engine itself wrote
        leaves the position. The caller persists the layers and audits the
        active components it returns (:meth:`_audit_orphans`).

        :param keep: The parent the write is for: its own write decides its
            component.
        :param active: Apply the rule to the parents that are not suspended
            too.
        :return: The active components the rule took off.
        """
        orphan = self._orphan_refs(layers, keep=keep, active=active)
        for ref in orphan:
            layers.suspended.pop(ref, None)
        retired = {ref: layers.failsafes[ref] for ref in orphan if ref in layers.failsafes}
        layers.take_off(retired)
        return retired

    def _orphan_refs(
            self, layers: TradingStopLayers, *, keep: str | None = None, active: bool = False,
    ) -> set[str]:
        """The parents :meth:`_apply_orphan_rule` takes out: a stop and no live stop leg."""
        if self.store_ctx is None:
            return set()
        candidates = [*layers.suspended.items(), *(layers.failsafes.items() if active else ())]
        return {ref for ref, levels in candidates
                if ref != keep and _has_stop(levels) and not self._parent_stop_legs(ref)}

    def _audit_orphans(self, idx: int, retired: dict[str, Triple]) -> None:
        """Log and audit the active components :meth:`_apply_orphan_rule` took off."""
        if self.store_ctx is None:
            return
        for ref, component in retired.items():
            logger.warning(
                "Bybit native fail-safe of parent %r on position %s outlived its last stop "
                "leg (stop %s); removing it", ref, idx, component[0],
            )
            self.store_ctx.log_event(NATIVE_FAILSAFE_ORPHAN_EVENT, client_order_id=ref,
                                     payload={'position_idx': idx,
                                              'component': list(component)})

    def _failsafe_parent_entry(self, ref: str) -> str | None:
        """The Pine entry id of parent ``ref``, by its journal row."""
        assert self.store_ctx is not None
        parent = self.store_ctx.get_order(ref) or self.store_ctx.get_order(wire_link_id(ref))
        return parent.pine_entry_id if parent is not None else None

    async def _failsafe_position_view(
            self, market: 'InstrumentInfo', idx: int, protects: str,
            snapshot: 'NativeBracketSnapshot', component: Triple,
    ) -> tuple[ProtectionLevels | None, bool]:
        """Read the parent's position; refuse a gone or a shared one.

        The run's share of the position is :meth:`_failsafe_exposure`.

        :return: The trading stop the position shows (``None`` without a
            row), and whether the position also holds exposure the run does
            not own (only ever set for a clear of the parent's component).
        :raises BybitError: When the position is gone, holds exposure the run
            does not own (unless the snapshot clears the parent's component;
            the refused component is suspended,
            :meth:`_suspend_failsafe_component`), cannot be read, or the read
            is older than a view of the position already seen or than the
            run's share (:meth:`_failsafe_row_current`).
        """
        ref = snapshot.parent_entry_dispatch_ref
        tolerance = market.qty_step / 2 if market.qty_step > 0 else 1e-9
        try:
            rows = await self._fetch_position_rows(market)
            row, share, venue_size = self._failsafe_exposure(rows, idx, protects)
        except Exception as e:
            raise BybitError(
                f"native fail-safe stop refused for parent {ref!r}: the position "
                f"could not be read ({e})") from e
        if row is not None and not self._failsafe_row_current(idx, row):
            raise BybitError(
                f"native fail-safe stop refused for parent {ref!r}: the position read "
                f"of {idx} is older than a view of it already seen")
        if share <= tolerance:
            raise BybitError(
                f"native fail-safe stop refused for parent {ref!r}: its "
                f"{snapshot.parent_side} position {idx} is gone (the venue holds no "
                f"share of this run there)")
        shared = venue_size > share + tolerance
        if component != _NONE3 and shared:
            self._suspend_failsafe_component(idx, market, protects, ref, component)
            raise BybitError(
                f"native fail-safe stop refused for parent {ref!r}: position {idx} also "
                f"holds {venue_size - share:g} the run does not own (venue {venue_size:g}, "
                f"run {share:g}); a whole-position stop would close that foreign "
                f"exposure too")
        return (self._trading_stop_view(idx, row) if row is not None else None), shared

    def _failsafe_exposure(
            self, rows: list[dict], idx: int, protects: str,
    ) -> tuple[dict | None, float, float]:
        """The run's share of position ``idx`` on side ``protects``, and the venue's.

        The run's share is the one the core one-way emulation sees on a hedge
        leg: the run's live entry rows, held entries' unbooked execution
        included, bounded by the venue position
        (:meth:`~_PositionsMixin._scope_hedge_rows_to_run`, the projection
        behind :meth:`~_PositionsMixin.fetch_raw_positions`, whose
        ``venue_qty`` makes the emulation keep a whole-row bracket off a
        shared leg). A one-way position takes the same projection of the
        run's signed share on the side it holds.

        :return: ``(position row, run share, venue size)``; no row and zero
            sizes when the venue shows no open position there.
        :raises BybitPositionDataError: On an unreadable position row.
        """
        row = next((row for row in rows
                    if self._position_row_index(row) == idx
                    and str(row.get('side') or '').lower() == protects
                    and self._position_row_size(row) > 0.0), None)
        if row is None:
            return None, 0.0, 0.0
        venue_size = self._position_row_size(row)
        if self._hedge():
            scoped = self._scope_hedge_rows_to_run([row])
            share = self._position_row_size(scoped[0]) if scoped else 0.0
        else:
            owned = self._run_owned_signed_size()
            held = self._held_entry_exposure().get(protects, 0.0)
            share = min(max(owned if protects == 'buy' else -owned, 0.0) + held, venue_size)
        return row, share, venue_size

    def _suspend_failsafe_component(
            self, idx: int, market: 'InstrumentInfo', protects: str, ref: str,
            component: Triple,
    ) -> None:
        """Keep a component that a position holding foreign exposure refused, for the re-arm.

        The newest request of the parent replaces an older suspended one
        (:attr:`TradingStopLayers.suspended`); what the venue carries is not
        touched. Layers of the other side are dropped first, as a write
        drops them.
        """
        layers_map = self._trading_stop_layers_map()
        layers = self._trading_stop_layers(idx, market)
        before = copy.deepcopy(layers)
        if layers.side not in (None, protects):
            layers.reset()
        layers.side = protects
        layers.suspended[ref] = component
        try:
            self._persist_trading_stop_layers(idx)
        except BaseException:
            layers_map[idx] = before
            raise

    def _failsafe_write_refused(
            self, idx: int, merged: Triple, components: dict[str, Triple],
            restore: dict[str, Triple | None], clearing: dict[str, Triple],
            suspended: dict[str, Triple],
    ) -> None:
        """Put the components back after a write the venue never took.

        :param restore: Parent ref -> the component it held before the write
            (``None``: none), for every component the write changed.
        :param clearing: The components clearing before the write.
        :param suspended: The components suspended before the write.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None:
            return
        layers.put_back(restore, clearing, suspended)
        layers.drop_sent(merged, components)
        self._persist_trading_stop_layers(idx)

    def _failsafe_stops_landed(self, idx: int) -> None:
        """The venue carries the merge of position ``idx``'s layers as they stand.

        The stops of the clearing components stopped standing: their stand
        records close, and the components are forgotten. Every fail-safe
        component's stop stands: its stand interval becomes effective
        (:meth:`_failsafe_stop_record_effective`). A suspended component the
        merge carries (:meth:`_fold_suspended_components`) is no longer
        suspended: the observation feed reports its parent again.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None or self.store_ctx is None:
            return
        carried = [ref for ref, levels in layers.suspended.items()
                   if layers.failsafes.get(ref) == levels]
        with self._journal_transaction():
            for ref, component in layers.failsafes.items():
                if _has_stop(component):
                    self._failsafe_stop_record_effective(idx, ref, component)
            if layers.clearing or carried:
                for ref in layers.clearing:
                    self._close_failsafe_stop_record(idx, ref)
                layers.clearing.clear()
                for ref in carried:
                    del layers.suspended[ref]
                self._persist_trading_stop_layers(idx)

    def _log_failsafe_put(
            self, snapshot: 'NativeBracketSnapshot', idx: int, merged: Triple, *, sent: bool,
    ) -> None:
        """Audit one fail-safe write (``sent=False``: the venue already carried it)."""
        if self.store_ctx is None:
            return
        self.store_ctx.log_event(
            NATIVE_FAILSAFE_PUT_EVENT,
            client_order_id=snapshot.parent_entry_dispatch_ref,
            payload={'stop_level': snapshot.stop_level,
                     'profit_level': snapshot.profit_level,
                     'trailing_stop': snapshot.trailing_stop,
                     'generation': snapshot.generation,
                     'position_idx': idx,
                     'merged': list(merged),
                     'sent': sent},
        )

    def _failsafe_cover_memo(self) -> dict[str, tuple]:
        """The covers :meth:`_note_failsafe_cover` logged, per parent ref."""
        memo = self._failsafe_cover_noted_instance
        if memo is None:
            memo = {}
            self._failsafe_cover_noted_instance = memo
        return memo

    def _note_failsafe_cover(self, idx: int, market: 'InstrumentInfo') -> None:
        """Log once per parent and level when the venue stop covering it is not its own.

        The merge keeps the worst case of everything on the position
        (:meth:`_merged_trading_stop`): another parent's looser stop, or a
        whole-row exit's stop-loss or trailing stop, takes the field. The
        parent stays covered by a stop for the whole position, at a level
        that is not the one it asked for; the observation feed still reports
        its own component as carried, since the venue holds what the bot
        wrote.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None:
            return
        merged = self._merged_trading_stop(layers, market)
        _tp, sl, trail = merged
        tick = float(market.tick_size_str)
        for ref, component in layers.failsafes.items():
            if not _has_stop(component):
                self._failsafe_cover_memo().pop(ref, None)
                continue
            own = (self._wire_level(component[0], market),
                   self._wire_level(max(component[2], tick), market)
                   if component[2] is not None else None)
            carried = (sl, trail)
            if carried == own:
                self._failsafe_cover_memo().pop(ref, None)
                continue
            if self._failsafe_cover_memo().get(ref) == (own, carried):
                continue
            self._failsafe_cover_memo()[ref] = (own, carried)
            logger.info(
                "Bybit native fail-safe of parent %r on position %s asks for stop %s "
                "(trailing %s); the position's one trading stop carries stop %s "
                "(trailing %s), the worst case of everything on the position",
                ref, idx, own[0], own[1], sl, trail,
            )

    @staticmethod
    def _trading_stop_body(
            market: 'InstrumentInfo', idx: int, merged: Triple, *,
            owner: Triple = _NONE3,
            owner_wire: tuple[str | None, str | None, str | None] = (None, None, None),
    ) -> dict:
        """The ``trading-stop`` request of a merged triple: every field, ``"0"`` clears.

        The levels go out exactly as merged, unrounded (a fail-safe level is
        on the tick grid already). A field the merge takes from the writing
        exit (``owner``) goes out as that writer formatted it
        (``owner_wire``), so an exit's request carries the same strings with
        and without a fail-safe stop on the position.
        """
        fields: list[str] = []
        for level, own, text in zip(merged, owner, owner_wire):
            if level is None:
                fields.append('0')
            elif text is not None and own == level:
                fields.append(text)
            else:
                fields.append(format_decimal(Decimal(str(level))))
        return {
            'category': market.category,
            'symbol': market.symbol,
            'positionIdx': idx,
            'tpslMode': 'Full',
            'takeProfit': fields[0],
            'stopLoss': fields[1],
            'trailingStop': fields[2],
        }

    # --- the shared trading-stop layers -----------------------------------------

    def _trading_stop_lock(self, idx: int) -> asyncio.Lock:
        """The lock a fail-safe write of position ``idx`` holds from its merge to its settlement.

        Every write sends a full replacement merged from the layers as they
        stand when it is built, and the requests of concurrent writers may
        reach the venue in any order. The reconcile pass (the orphan
        removal, :meth:`_retire_orphan_failsafe_components`) writes beside
        the engine's dispatch on the broker loop: the fail-safe writers hold
        this lock, an exit's writer waits for it before it merges
        (:meth:`_await_failsafe_writes`), a fail-safe write waits out the
        exits' writes in flight before it merges
        (:meth:`~_ProtectionMixin._await_protection_idle`), and the orphan
        removal sends nothing while one is in flight, so no merge reaches the
        venue after one built later from layers it did not see. The exits' writers do
        not serialise among themselves: overlapping writes of the same stop
        (a re-drive after the dispatch bridge timed out) settle by write id
        in the protection guard, as before the layers.
        """
        locks = self._trading_stop_locks_instance
        if locks is None:
            locks = {}
            self._trading_stop_locks_instance = locks
        lock = locks.get(idx)
        if lock is None:
            lock = asyncio.Lock()
            locks[idx] = lock
        return lock

    async def _await_failsafe_writes(self, idx: int) -> None:
        """Wait until no fail-safe write of position ``idx`` is in progress.

        Called by an exit's trading-stop writer right before it merges; it
        does not hold the lock (:meth:`_trading_stop_lock`).
        """
        lock = self._trading_stop_lock(idx)
        if lock.locked():
            async with lock:
                pass

    def _trading_stop_layers_map(self) -> dict[int, TradingStopLayers]:
        """The layers of every position, restored from the journal on first use.

        A run that never journalled layers (the marker
        :data:`_LAYERS_JOURNALLED_KEY` is absent) wrote its trading stops on a
        plugin version without them: :attr:`~_BybitBase._trading_stop_layers_legacy`
        is set until its first layer is journalled.
        """
        layers = self._trading_stop_layers_instance
        if layers is None or self._trading_stop_layers_store is not self.store_ctx:
            layers = {}
            saved = (self.store_ctx.keyed_events_for_run_id(TRADING_STOP_LAYERS_EVENT)
                     if self.store_ctx is not None else {})
            for key, payload in saved.items():
                try:
                    layers[int(key)] = TradingStopLayers.from_payload(payload)
                except (TypeError, ValueError):
                    continue
            self._trading_stop_layers_legacy = (self.store_ctx is not None
                                                and _LAYERS_JOURNALLED_KEY not in saved)
            self._failsafe_withheld_journalled = {
                idx: frozenset(each.suspended) for idx, each in layers.items() if each.suspended}
            self._trading_stop_teardowns_instance = {}
            self._trading_stop_layers_instance = layers
            self._trading_stop_layers_store = self.store_ctx
        return layers

    def _trading_stop_layers(self, idx: int, market: 'InstrumentInfo') -> TradingStopLayers:
        """The layers of position ``idx``, created on first use.

        On a run whose trading stops an earlier plugin version wrote, a
        position without layers takes its owner levels from the live
        bracket-ownership rows of the leg (:meth:`_owner_levels_from_rows`):
        a first fail-safe write keeps a whole-row exit's levels the venue
        already carries. Otherwise every owner write journals its levels, and
        a position without layers has none.
        """
        layers_map = self._trading_stop_layers_map()
        layers = layers_map.get(idx)
        if layers is None:
            owner = (self._owner_levels_from_rows(idx, market)
                     if self._trading_stop_layers_legacy else _NONE3)
            layers = TradingStopLayers(owner=owner)
            layers_map[idx] = layers
        return layers

    def _owner_levels_from_rows(self, idx: int, market: 'InstrumentInfo') -> Triple:
        """The trading stop the live bracket-ownership rows of leg ``idx`` ask for.

        Converted the way their writers send them. The netting attach owns
        the one-way position with one row (the newest active one): the
        take-profit and stop-loss on the tick grid, the trailing distance as
        the offset in ticks times the tick, at least one tick, unrounded
        (``_ExecutionMixin._trail_distance``). The hedge-leg rows merge the
        way the core emulator merges them (the level the price reaches first,
        the tightest offset), the offset times the tick, and every level on
        the tick grid (:meth:`~_PositionsMixin.amend_bracket`). Rows the core
        guards in software carry no venue bracket.
        """
        if self.store_ctx is None:
            return _NONE3
        rows = [
            row for row in iter_active_bracket_ownerships(self.store_ctx)
            if str((row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_LEG_ID)) == str(idx)
            and (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_STATE) == BRACKET_OWN_STATE_ACTIVE
            and not (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_SOFTWARE)
        ]
        if not rows:
            return _NONE3
        if idx == 0:
            rows = rows[-1:]

        def levels(name: str) -> list[float]:
            return [value for value in (_float_or_none((row.extras or {}).get(name))
                                        for row in rows) if value is not None]

        long_side = rows[0].side == 'sell'
        tps = levels(EXTRAS_KEY_BRACKET_OWN_TP)
        sls = levels(EXTRAS_KEY_BRACKET_OWN_SL)
        offsets = levels(EXTRAS_KEY_BRACKET_OWN_TRAIL_OFFSET)
        tp = (min(tps) if long_side else max(tps)) if tps else None
        sl = (max(sls) if long_side else min(sls)) if sls else None
        trail: float | None = None
        if offsets:
            tick = Decimal(market.tick_size_str)
            if idx == 0:
                distance = Decimal(str(min(offsets))) * tick
                trail = float(distance if distance >= tick else tick)
            else:
                trail = self._wire_level(min(offsets) * float(market.tick_size_str), market)
        return self._wire_level(tp, market), self._wire_level(sl, market), trail

    @staticmethod
    def _wire_level(level: float | None, market: 'InstrumentInfo') -> float | None:
        """``level`` on the tick grid, as a float."""
        return float(round_price(level, market.tick_size_str)) if level is not None else None

    def _merged_trading_stop(
            self, layers: TradingStopLayers, market: 'InstrumentInfo', *,
            failsafes: dict[str, Triple] | None = None,
            owner: Triple | None = None,
    ) -> Triple:
        """The one trading stop the position carries for its layers.

        The venue's one stop is the worst case of everything on the position,
        so no venue stop fires before a software leg of any parent while the
        bot runs. The owner's levels win their fields: a whole-row exit's
        stop-loss or trailing stop keeps the stop field. Where the owner
        carries no stop (neither a stop-loss nor a trailing distance) the
        fail-safe stops fill it: the least protective stop-loss of the
        parents (the lowest under a long, the highest under a short) and the
        widest trailing distance; where it carries no take-profit, the
        farthest fail-safe take-profit. A parent may so be covered by a stop
        that is not its own level (:meth:`_note_failsafe_cover`).

        :param failsafes: The fail-safe components to merge; the layers' own
            by default.
        :param owner: The owner levels to merge; the layers' own by default.
        :return: ``(take-profit, stop-loss, trailing distance)``.
        """
        components = layers.failsafes if failsafes is None else failsafes
        tp, sl, trail = layers.owner if owner is None else owner
        long_side = layers.side != 'sell'
        tick = float(market.tick_size_str)
        if sl is None and trail is None:
            stops = [stop for stop in (self._wire_level(levels[0], market)
                                       for levels in components.values())
                     if stop is not None]
            trails = [max(levels[2], tick) for levels in components.values()
                      if levels[2] is not None]
            if stops:
                sl = min(stops) if long_side else max(stops)
            if trails:
                trail = self._wire_level(max(trails), market)
        if tp is None:
            tps = [profit for profit in (self._wire_level(levels[1], market)
                                         for levels in components.values())
                   if profit is not None]
            if tps:
                tp = max(tps) if long_side else min(tps)
        return tp, sl, trail

    def _owner_trading_stop(
            self, idx: int, market: 'InstrumentInfo', owner: Triple, *,
            protects: str | None, row_coid: str | None,
    ) -> OwnerWrite:
        """Record the levels an exit's writer asks for; return what to send.

        Called by the exits' trading-stop writers before the request leaves:
        the owner layer takes ``owner`` (persisted with the write record), and
        the write sends the merge with the fail-safe components of the
        position. A write that leaves only fail-safe levels on the position
        persists them on the run's entry row
        (:meth:`_trading_stop_record_row`), not on the exit's ownership row
        that the clear releases. When the journal write fails, the layers stay
        as they were (:meth:`_layers_kept_on_failure`) and the exit's request
        never leaves.

        :param owner: ``(take-profit, stop-loss, trailing distance)`` as the
            writer would send them alone.
        :param protects: The position side the stop protects, when known.
        :param row_coid: The journal row the writer would persist the levels on.
        """
        with self._layers_kept_on_failure(idx):
            layers = self._trading_stop_layers(idx, market)
            if protects is not None and layers.side not in (None, protects):
                layers.failsafes.clear()
                layers.clearing.clear()
                layers.suspended.clear()
                layers.refs.clear()
                layers.sent.clear()
                layers.landed = None
            if protects is not None:
                layers.side = protects
            previous, previous_write = layers.owner, layers.owner_write
            layers.owner = owner
            self._owner_writes_seq += 1
            layers.owner_write = self._owner_writes_seq
            merged = self._merged_trading_stop(layers, market)
            components = layers.note_sent(merged)
            self._persist_trading_stop_layers(idx)
        return OwnerWrite(
            merged=merged, previous=previous, components=components,
            row_coid=self._trading_stop_record_row(idx, layers.side, row_coid),
            write=layers.owner_write, previous_write=previous_write,
        )

    def _trading_stop_record_row(
            self, idx: int, side: str | None, row_coid: str | None,
    ) -> str | None:
        """The journal row a write of position ``idx`` persists its guarded levels on.

        While the owner layer is empty, the position carries fail-safe levels
        only (or nothing): they persist on one of the run's entry rows of the
        side (:meth:`~_ProtectionMixin._bare_baseline_row_coid`), which lives
        as long as the run's position, so a restart restores them.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None or layers.owner != _NONE3:
            return row_coid
        side = side or self._run_side_on_leg(idx)
        if side is None:
            return row_coid
        return self._bare_baseline_row_coid(side, trading_stop_key(idx)) or row_coid

    def _owner_trading_stop_refused(self, idx: int, write: OwnerWrite) -> None:
        """Put the owner layer back after a write the venue never took.

        Only while the owner layer still holds this write's levels: once a
        later exit write took it over, that write decides what stands (it
        landed, or its outcome is unknown, or its own refusal puts back what
        stood before both), so this refusal is only noted for it. A refusal
        that puts the layer back passes over the noted refusals before it,
        their merges withdrawn with its own.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None:
            return
        if layers.owner_write != write.write:
            if self._trading_stop_writes_out(idx) and write.write > layers.owner_ended:
                layers.owner_refused[write.write] = write
            else:
                self._forget_unreachable_owner_refusals(idx)
            return
        layers.drop_sent(write.merged, write.components)
        previous, previous_write = write.previous, write.previous_write
        while previous_write in layers.owner_refused:
            refused = layers.owner_refused.pop(previous_write)
            layers.drop_sent(refused.merged, refused.components)
            previous, previous_write = refused.previous, refused.previous_write
        layers.owner = previous
        layers.owner_write = previous_write
        self._forget_unreachable_owner_refusals(idx)
        self._persist_trading_stop_layers(idx)

    def _trading_stop_writes_out(self, idx: int) -> bool:
        """Whether a write of position ``idx``'s trading stop is in flight."""
        return self._protection_writes.get(trading_stop_key(idx), (0, 0.0))[0] > 0

    def _forget_unreachable_owner_refusals(self, idx: int) -> None:
        """Drop the noted refusals of position ``idx`` once no write of it is in flight.

        A noted refusal (:attr:`TradingStopLayers.owner_refused`) is put back
        only by the refusal of a write that took the owner layer over after
        it, which is in flight until answered; with none in flight, none is
        ever read again. A position the run holds for long would otherwise
        keep every refusal answered after a later write landed.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is not None and layers.owner_refused and not self._trading_stop_writes_out(idx):
            layers.owner_refused.clear()

    def _owner_write_ended(self, idx: int, write: int) -> None:
        """Exit write ``write`` of position ``idx`` ended without a refusal (landed, or of unknown outcome).

        A noted refusal (:attr:`TradingStopLayers.owner_refused`) is put back
        by the refusal of a write that took the owner layer over after it,
        along writes refused in turn, and the ids grow in the order the writes
        take the layer: no refusal older than a write that was not refused is
        ever put back, whatever is still in flight, and those go.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None or write <= layers.owner_ended:
            return
        layers.owner_ended = write
        for refused in [noted for noted in layers.owner_refused if noted < write]:
            del layers.owner_refused[refused]

    def _owner_layer_write(self, idx: int) -> int:
        """The id of the exit write holding position ``idx``'s owner layer (:attr:`TradingStopLayers.owner_write`).

        ``0`` when the position has no layers, or its owner levels were not
        written in this process.
        """
        layers = self._trading_stop_layers_map().get(idx)
        return 0 if layers is None else layers.owner_write

    def _owner_write_holds(self, idx: int, write: int) -> bool:
        """Whether exit write ``write`` still holds the owner layer of position ``idx``.

        ``False`` once a later exit write took the layer over (until that
        write's refusal puts it back, :meth:`_owner_trading_stop_refused`), or
        once the position went: its layers went with it, and the next
        position's never hold an earlier write (the ids are unique in the
        process, :attr:`~_BybitBase._owner_writes_seq`).

        :param write: :attr:`OwnerWrite.write` of the exit write.
        """
        layers = self._trading_stop_layers_map().get(idx)
        return layers is not None and layers.owner_write == write

    def _owner_layer_levels(self, idx: int) -> Triple | None:
        """The owner levels the exits' writers asked position ``idx`` for last, as sent.

        ``(None, None, None)`` when no exit wrote the position; ``None`` when
        the run's trading stops predate the layers, which then hold no record
        of them (:meth:`_trading_stop_layers_map`).
        """
        layers = self._trading_stop_layers_map().get(idx)
        if self._trading_stop_layers_legacy:
            return None
        return _NONE3 if layers is None else layers.owner

    def _put_back_owner_layer(
            self, idx: int, rows: Callable[[], Triple | None],
    ) -> Triple | None:
        """Give position ``idx`` back to an exit in the ownership rows (``rows``) and the owner layer.

        One journal span: ``rows`` returns the owner levels the venue shows it
        carries, or ``None`` having changed nothing. The owner layer then
        asks for those levels, written by no exit write of this process
        (:attr:`TradingStopLayers.owner_write` ``0``). A position without
        layers, or whose trading stops predate them, keeps none. A span that
        rolls back leaves the layers as they were in memory too
        (:meth:`_layers_kept_on_failure`).

        :return: What ``rows`` returned.
        """
        with self._layers_kept_on_failure(idx), self._journal_transaction():
            owner = rows()
            layers = self._trading_stop_layers_map().get(idx)
            if owner is not None and layers is not None and not self._trading_stop_layers_legacy:
                layers.owner = owner
                layers.owner_write = 0
                layers.owner_refused.clear()
                self._persist_trading_stop_layers(idx)
        return owner

    def _trading_stop_merged_with(
            self, idx: int, market: 'InstrumentInfo', owner: Triple,
    ) -> Triple:
        """What position ``idx`` carries when its owner asks for ``owner``."""
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None:
            return owner
        return self._merged_trading_stop(layers, market, owner=owner)

    def _trading_stop_landed(self, idx: int, merged: Triple, key: str, owner: Triple) -> None:
        """The venue confirmed a write of ``merged`` on position ``idx``.

        A position left without any trading stop stays guarded bare while the
        run holds it (:meth:`~_ProtectionMixin._guard_cleared_trading_stop`).
        The write replaced the position's whole trading stop, its owner levels
        winning their fields: a stop a modify handed over no longer stands
        unless these are its own levels
        (:meth:`~_ExecutionMixin._settle_bracket_handovers_logged`).

        :param owner: The owner levels ``merged`` was merged with.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is not None:
            layers.landed = merged
            with self._layers_kept_on_failure(idx):
                self._failsafe_stops_landed(idx)
            if self._market is not None:
                self._note_failsafe_cover(idx, self._market)
        if merged == _NONE3:
            self._guard_cleared_trading_stop(key, idx)
        self._settle_bracket_handovers_logged(idx, owner)

    def _trading_stop_taken(
            self, idx: int, merged: Triple, key: str, owner: Triple, current: bool,
    ) -> None:
        """The venue took a write of ``merged`` on position ``idx`` (a success or "not modified").

        :meth:`_trading_stop_landed` while the write belongs to the position
        the run holds and still decides what it carries. A write of a
        position the run saw go while it was out (``current`` ``False``,
        :meth:`~_ProtectionMixin._settle_protection`) landed on that position
        or on the one the venue holds now, and an exit write a later one took
        the owner layer over from (:meth:`_owner_write_holds`) landed before
        or after that one: what the position carries is not known
        (:meth:`_trading_stop_outcome_unknown`), and its layers, guard and
        handovers are not the write's to change.
        """
        if current:
            self._trading_stop_landed(idx, merged, key, owner)
            self._forget_unreachable_owner_refusals(idx)
        else:
            self._trading_stop_outcome_unknown(idx)

    def _trading_stop_outcome_unknown(self, idx: int) -> None:
        """A write of position ``idx`` may or may not have landed."""
        layers = self._trading_stop_layers_map().get(idx)
        if layers is not None:
            layers.landed = None
        self._forget_unreachable_owner_refusals(idx)

    def _persist_trading_stop_layers(self, idx: int) -> None:
        """Journal the layers of position ``idx`` (a no-op without a journal).

        The engine learns the suspensions journalled with them once the write
        commits (:meth:`_note_failsafe_withheld`).
        """
        layers = self._trading_stop_layers_map().get(idx)
        if self.store_ctx is None or layers is None:
            return
        self.store_ctx.replace_keyed_events(
            TRADING_STOP_LAYERS_EVENT,
            {str(idx): layers.to_payload(), _LAYERS_JOURNALLED_KEY: {}})
        self._trading_stop_layers_legacy = False
        self._note_failsafe_withheld(idx, frozenset(layers.suspended))

    @contextmanager
    def _layers_kept_on_failure(self, idx: int) -> Iterator[None]:
        """Put position ``idx``'s layers back in memory when the step inside raises.

        Wraps a step that changes the layers in memory and journals them in
        one span (a landed merge, :meth:`_failsafe_stops_landed`; the orphan
        rule, :meth:`_apply_orphan_rule`; an exit's owner levels,
        :meth:`_owner_trading_stop`). A span that rolls back leaves the
        journal as it was, and so must the memory, layers the step created
        included: otherwise the next writer of the position (an exit's
        trading stop, or the teardown retry,
        :meth:`_tear_down_trading_stop_layers`) journals the discarded
        change, which leaves the stand records the span closed open for good,
        lifts a suspension from the engine's withheld set, or makes the levels
        of an exit that never reached the venue durable. Used outside any
        open span, so a failure inside is the rollback of the whole step.
        """
        layers_map = self._trading_stop_layers_map()
        layers = layers_map.get(idx)
        saved = copy.deepcopy(layers)
        try:
            yield
        except BaseException:
            if layers is None:
                layers_map.pop(idx, None)
            elif saved is not None:
                layers.restore(saved)
            raise

    def _drop_trading_stop_layers(self, idx: int, *, flat_venue_ms: int | None = None) -> None:
        """Position ``idx`` is gone: its layers go, its fail-safe stops stop standing.

        The layers leave memory at once; the journal follows in one write
        (:meth:`_tear_down_trading_stop_layers`), which the reconcile pass
        retries (:meth:`_settle_failsafe_withheld`) until it commits: a stand
        record left open would still attribute a later stop fire to a parent
        whose stop no longer stands. The records close at the time of the
        drop, however late the write commits.

        :param flat_venue_ms: The ``updatedTime`` of the view that showed the
            position flat, when one caused the drop: the venue-clock moment
            the stops stood until (:func:`_flat_ended`).
        """
        layers = self._trading_stop_layers_map().pop(idx, None)
        if layers is None or self.store_ctx is None:
            return
        refs = [*layers.failsafes, *layers.clearing]
        for ref in refs:
            self._failsafe_cover_memo().pop(ref, None)
        now_ms = int(epoch_time() * 1000)
        self._trading_stop_teardowns().setdefault(idx, {}).update(
            dict.fromkeys(refs, (now_ms, flat_venue_ms)))
        self._tear_down_trading_stop_layers(idx)

    def _trading_stop_teardowns(self) -> dict[int, dict[str, tuple[int, int | None]]]:
        """positionIdx -> parent ref -> when its dropped stop stopped standing.

        The local time (ms) of the drop, and the venue-clock moment a view of
        the flat position proved (:meth:`_drop_trading_stop_layers`), or ``None``.

        The parents whose stand records a teardown has yet to close; reset
        with the layers (:meth:`_trading_stop_layers_map`).
        """
        self._trading_stop_layers_map()
        pending = self._trading_stop_teardowns_instance
        if pending is None:
            pending = self._trading_stop_teardowns_instance = {}
        return pending

    def _tear_down_trading_stop_layers(self, idx: int) -> None:
        """Journal the teardown of position ``idx``'s dropped layers (:meth:`_drop_trading_stop_layers`).

        One write closes the stand records of the dropped parents at the time
        of their drop and retires the journalled layers. Layers a later write
        of the position created meanwhile replace them in the journal, as that
        write's own journalling may have failed and left the retired entry
        there; their parents' records stay open. The teardown is done once
        the write commits outside any plugin write span; inside one it stays
        pending, as the span may still roll back, and the next retry finds
        nothing left to change.
        """
        assert self.store_ctx is not None
        pending = self._trading_stop_teardowns()
        layers = self._trading_stop_layers_map().get(idx)
        standing = set() if layers is None else {*layers.failsafes, *layers.clearing}
        with self._journal_transaction():
            for ref, (until_ms, flat_venue_ms) in sorted(pending.get(idx, {}).items()):
                if ref not in standing:
                    self._close_failsafe_stop_record(idx, ref, until_ms=until_ms,
                                                     flat_venue_ms=flat_venue_ms)
            if layers is None:
                self.store_ctx.replace_keyed_events(TRADING_STOP_LAYERS_EVENT, {},
                                                    removed=[str(idx)])
                self._note_failsafe_withheld(idx, frozenset())
            else:
                self._persist_trading_stop_layers(idx)
        if self._failsafe_withheld_staged is None:
            pending.pop(idx, None)

    def _drop_trading_stop_layers_of_key(self, key: str, *, flat_venue_ms: int | None = None,
                                         ) -> None:
        """The guard stopped guarding ``key``: a trading-stop key's position is gone.

        :param flat_venue_ms: See :meth:`_drop_trading_stop_layers`.
        """
        if not key.startswith(TRADING_STOP_KEY_PREFIX):
            return
        try:
            idx = int(key[len(TRADING_STOP_KEY_PREFIX):])
        except ValueError:
            return
        self._drop_trading_stop_layers(idx, flat_venue_ms=flat_venue_ms)

    # --- the stand records of fail-safe stops (fire attribution) ----------------

    def _failsafe_stop_records(self) -> dict[str, dict]:
        """Every journalled stand record, by ``{positionIdx}:{parent ref}``."""
        if self.store_ctx is None:
            return {}
        return self.store_ctx.keyed_events_for_run_id(NATIVE_FAILSAFE_STOPS_EVENT)

    def _open_failsafe_stop_record(
            self, idx: int, ref: str, protects: str, from_entry: str | None,
            component: Triple,
    ) -> _StandOpen | None:
        """Record, before the write leaves, that the parent's fail-safe stop may stand.

        A stand interval is ``[since, until, stop, trailing, exit id,
        effective]`` (:func:`_stand_intervals`): the component's stop level
        and trailing distance, and the exit of the parent's stop leg the level
        comes from (the worst one), the label a fired stop is booked under;
        the record names the parent's Pine entry. Levels that differ from
        every interval still open start a pending interval beside them (an
        open interval a write that may have taken the stop off ended counts
        as differing: its sure stand ended, or ends with the interval at that
        write's send, :func:`_sure_stand`): the
        write may not land, and until the venue is known to carry it
        (:meth:`_failsafe_stops_landed`) the levels standing before stay open
        and effective, so a fired stop delivered late is ranked by the levels
        the venue carried when it executed. Records removed longer ago than
        :data:`_STOP_RECORD_RETENTION_MS` are purged.

        :return: What it changed, for :meth:`_undo_failsafe_stop_open`;
            ``None`` without a journal.
        """
        if self.store_ctx is None:
            return None
        now_ms = int(epoch_time() * 1000)
        records = self._failsafe_stop_records()
        key = f"{idx}:{ref}"
        saved = dict(records.get(key) or {})
        intervals = _stand_intervals(saved)
        stop, trailing = component[0], component[2]
        exit_id = self._failsafe_exit_id(ref, stop)
        current = next((item for item in reversed(intervals)
                        if item[1] is None and item[7] is None and item[8] is None
                        and (item[2], item[3]) == (stop, trailing)), None)
        appended = relabelled = None
        if current is None:
            # A key of its own (:func:`_stand_key`): an interval of the same
            # levels whose write left in the same millisecond moves this one's
            # ``since`` earlier, which only widens the stand it may have held.
            since = now_ms
            keys = {_stand_key(item) for item in intervals}
            while (since, _float_or_none(stop), _float_or_none(trailing)) in keys:
                since -= 1
            intervals.append([since, None, stop, trailing, exit_id, False, None, None, None])
            appended = _stand_key(intervals[-1])
        elif exit_id is not None and current[4] != exit_id:
            relabelled = (_stand_key(current), current[4], exit_id)
            current[4] = exit_id
        fields = {'side': protects, 'from_entry': from_entry or saved.get('from_entry')}
        record = _stand_record({'idx': idx, 'ref': ref, **fields}, intervals[-_MAX_INTERVALS:])
        stale = [
            name for name, other in records.items()
            if name != key and all(
                isinstance(item[1], int) and item[1] < now_ms - _STOP_RECORD_RETENTION_MS
                for item in _stand_intervals(other))
        ]
        self.store_ctx.replace_keyed_events(NATIVE_FAILSAFE_STOPS_EVENT, {key: record},
                                            removed=stale)
        return _StandOpen(
            not saved, appended, relabelled, tuple(intervals[:-_MAX_INTERVALS]),
            {name: (saved.get(name), value) for name, value in fields.items()
             if saved.get(name) != value})

    def _leave_failsafe_stop_records(self, idx: int, refs: Iterable[str]) -> int:
        """Record, before the write leaves, that it may take these parents' fail-safe stops off.

        Each open stand interval of the parents without one gets the write's
        send as its ``leaving`` time (:func:`_stand_intervals`): from then on
        the stop may be gone, and only stands until the venue is known to
        carry the merge without it (:meth:`_failsafe_stops_landed` closes the
        interval).

        :return: The send time stamped, for :meth:`_unleave_failsafe_stop_records`.
        """
        now_ms = int(epoch_time() * 1000)
        if self.store_ctx is None:
            return now_ms
        records = self._failsafe_stop_records()
        for ref in refs:
            key = f"{idx}:{ref}"
            record = records.get(key)
            if not record:
                continue
            intervals = _stand_intervals(record)
            changed = False
            for item in intervals:
                if item[1] is None and item[7] is None:
                    item[7] = now_ms
                    changed = True
            if changed:
                self.store_ctx.replace_keyed_events(
                    NATIVE_FAILSAFE_STOPS_EVENT, {key: _stand_record(record, intervals)})
        return now_ms

    def _unleave_failsafe_stop_records(self, idx: int, refs: Iterable[str],
                                       left_ms: int, *, unknown: bool) -> None:
        """Take back the ``leaving`` mark of a write that is not known to have left.

        A refused write took nothing off. One of unknown outcome
        (``unknown``) is judged as not taken until a later write or view
        settles it, as the layers keep its components clearing (a later
        write that leaves them out marks them again); its send stays as the
        interval's ``doubted`` time, the earliest one kept
        (:func:`_stand_intervals`): once the interval ends, the venue may
        have taken the stop off from then on (:func:`_sure_stand`). Only the
        mark this write set (``left_ms``,
        :meth:`_leave_failsafe_stop_records`) goes, and only on an interval
        still open: the records are read again, so whatever was journalled
        while the request was out (a teardown closing them) stays.
        """
        if self.store_ctx is None:
            return
        with self._journal_transaction():
            records = self._failsafe_stop_records()
            for ref in refs:
                key = f"{idx}:{ref}"
                record = records.get(key)
                if not record:
                    continue
                intervals = _stand_intervals(record)
                changed = False
                for item in intervals:
                    if item[1] is None and item[7] == left_ms:
                        item[7] = None
                        if unknown and (item[8] is None or left_ms < item[8]):
                            item[8] = left_ms
                        changed = True
                if changed:
                    self.store_ctx.replace_keyed_events(
                        NATIVE_FAILSAFE_STOPS_EVENT, {key: _stand_record(record, intervals)})

    def _undo_failsafe_stop_open(self, idx: int, ref: str, opened: _StandOpen | None) -> None:
        """Take back what :meth:`_open_failsafe_stop_record` changed: the write never took effect.

        The record is read again in one journal transaction and only the
        changes of that call go: the pending interval it appended (unless the
        venue is known to carry its levels by now), the exit id it set (while
        it is still the one it set), the intervals it trimmed, the record
        fields it changed (while they still hold its values), and the record
        it created, once nothing else is in it. Whatever was journalled while
        the request was out (a teardown closing the intervals) stays.
        """
        if self.store_ctx is None or opened is None:
            return
        key = f"{idx}:{ref}"
        with self._journal_transaction():
            record = self._failsafe_stop_records().get(key)
            if not record:
                return
            intervals = _stand_intervals(record)
            appended = next((item for item in reversed(intervals)
                             if not item[5] and _stand_key(item) == opened.appended), None)
            intervals = [item for item in intervals if item is not appended]
            if opened.relabelled is not None:
                relabelled, before, after = opened.relabelled
                for item in intervals:
                    if _stand_key(item) == relabelled and item[4] == after:
                        item[4] = before
            present = {_stand_key(item) for item in intervals}
            intervals = [*(item for item in opened.trimmed if _stand_key(item) not in present),
                         *intervals][-_MAX_INTERVALS:]
            if opened.created and not intervals:
                self.store_ctx.replace_keyed_events(NATIVE_FAILSAFE_STOPS_EVENT, {},
                                                    removed=[key])
                return
            fields = {name: before for name, (before, after) in opened.fields.items()
                      if record.get(name) == after}
            self.store_ctx.replace_keyed_events(
                NATIVE_FAILSAFE_STOPS_EVENT,
                {key: _stand_record({**record, **fields}, intervals)})

    def _close_failsafe_stop_record(
            self, idx: int, ref: str, *, until_ms: int | None = None,
            flat_venue_ms: int | None = None,
    ) -> None:
        """The parent's fail-safe stop no longer stands on position ``idx``: its open intervals end.

        :param until_ms: When the stop stopped standing; now by default. An
            interval opened later ends where it starts.
        :param flat_venue_ms: The ``updatedTime`` of the view of the flat
            position that ended them, journalled with their end
            (:func:`_flat_ended`); ``None`` when no such view did.
        """
        if self.store_ctx is None:
            return
        key = f"{idx}:{ref}"
        record = self._failsafe_stop_records().get(key)
        if not record:
            return
        intervals = _stand_intervals(record)
        until = int(epoch_time() * 1000) if until_ms is None else until_ms
        changed = False
        for item in intervals:
            if item[1] is None:
                item[1] = max(until, item[0])
                changed = True
        if changed:
            updated = _stand_record(record, intervals)
            if flat_venue_ms is not None:
                ends = [item for item in record.get(_FLAT_ENDS_KEY) or ()
                        if isinstance(item, list) and item and item[0] != until]
                updated[_FLAT_ENDS_KEY] = [*ends, [until, flat_venue_ms]][-_MAX_INTERVALS:]
            self.store_ctx.replace_keyed_events(NATIVE_FAILSAFE_STOPS_EVENT, {key: updated})

    def _failsafe_stop_record_effective(self, idx: int, ref: str, component: Triple) -> None:
        """The venue carries ``component`` of the parent on position ``idx``.

        The open interval of its levels becomes effective, landed now, and
        every other open interval of the parent ends now: the levels they
        recorded no longer stand. The effective interval keeps its ``since``,
        the time its write left: the venue may have carried the levels from
        any time between the request and its answer, so a stop firing then
        may be either (:meth:`_failsafe_stop_label_at` ranks such a fire by
        its price); they surely stand only from now on (:func:`_sure_stand`).
        """
        if self.store_ctx is None:
            return
        key = f"{idx}:{ref}"
        record = self._failsafe_stop_records().get(key)
        if not record:
            return
        intervals = _stand_intervals(record)
        levels = (component[0], component[2])
        current = next((item for item in reversed(intervals)
                        if item[1] is None and (item[2], item[3]) == levels), None)
        if current is None or (current[5] and all(
                item is current or item[1] is not None for item in intervals)):
            return
        now_ms = int(epoch_time() * 1000)
        for item in intervals:
            if item is current:
                if not item[5]:
                    item[5] = True
                    item[6] = now_ms
            elif item[1] is None:
                item[1] = now_ms
        self.store_ctx.replace_keyed_events(
            NATIVE_FAILSAFE_STOPS_EVENT, {key: _stand_record(record, intervals)})

    def _parent_stop_legs(self, ref: str) -> list['OrderRow']:
        """The parent's live stop-loss and trailing leg rows, oldest first."""
        if self.store_ctx is None:
            return []
        legs = [
            row for row in iter_active_engine_trigger_partial_legs(self.store_ctx)
            if (row.extras or {}).get(EXTRAS_KEY_PARENT_ENTRY_DISPATCH_REF) == ref
            and (row.extras or {}).get(EXTRAS_KEY_LEG_KIND) in (LEG_KIND_SL_PARTIAL,
                                                                LEG_KIND_TRAIL_PARTIAL)
        ]
        legs.sort(key=lambda row: row.created_ts_ms)
        return legs

    def _failsafe_exit_id(self, ref: str, stop: float | None) -> str | None:
        """The exit of the parent's live stop leg the fail-safe level comes from.

        The stop-loss or trailing leg whose trigger level is the fail-safe
        stop, else the parent's oldest such leg; ``None`` without one.
        """
        legs = [row for row in self._parent_stop_legs(ref) if row.pine_entry_id]
        if not legs:
            return None
        if stop is not None:
            for row in legs:
                level = _float_or_none((row.extras or {}).get(EXTRAS_KEY_TRIGGER_LEVEL))
                if level is not None and abs(level - stop) <= 1e-9 * max(1.0, abs(stop)):
                    return row.pine_entry_id
        return legs[0].pine_entry_id

    def _failsafe_stop_label_at(
            self, entry: dict, exec_side: str,
    ) -> tuple[tuple[str, str | None] | None, bool]:
        """The labels of the parent whose fail-safe stop a fired execution is.

        A fired position stop-loss or trailing stop closing the side a
        journalled fail-safe stop protected is the fail-safe's only when
        every local time its venue-clocked ``execTime`` can stand for lies
        inside the run's fail-safe stand on the position: the stand intervals
        (local clock) of all its parents, joined (:func:`_stand_reach`). The
        venue clock trails the local one by no more than
        :data:`~pynecore_bybit.helpers.VENUE_CLOCK_TRAIL_MAX_MS` and leads
        it by no more than :data:`~pynecore_bybit.helpers.VENUE_CLOCK_LEAD_MAX_MS`,
        or both by the bound the core proved for every local moment between
        (:meth:`~_EventStreamMixin._venue_clock_bounds`),
        so the fire happened at a local time between ``execTime`` minus the
        lead bound and ``execTime`` plus the trail bound (:func:`_fire_reach`).
        A fire whose range
        misses the stand is not the fail-safe's, and stays external. A fire
        whose range only partly lies in it proves nothing, on either side of
        a boundary: a stop someone else set just after the fail-safe left
        (or just before it arrived) fires there as well, so it is ambiguous,
        judged by the disappearance reconcile without a claim. A boundary
        between two intervals of the run's own is none: both are the
        fail-safe's. The stand an interval may have held reaches from its
        write's send to its end; the one it surely held, from its landing to
        right before a write that may have taken the stop off left
        (:func:`_sure_stand`): the venue may take a write at any moment up to
        its answer. A clear of unknown outcome is judged as not taken until a
        later write or view settles it; once the interval ended, the stop
        surely stood only until that clear's send. Each interval carries the levels that
        stood in it
        (:meth:`_open_failsafe_stop_record`); only an interval with a level
        for the fired field (a stop level for a fired stop-loss, a trailing
        distance for a fired trailing stop) is part of the stand, so a fire
        no fail-safe level explains stays external. The stand proves the fire
        the fail-safe's only where the venue is known to have carried it: a
        range the effective intervals (:meth:`_failsafe_stop_record_effective`)
        do not cover whole, held only by a pending interval of a write that may
        never have landed, is ambiguous as well. Without an ``execTime`` only
        an interval still open holds the fire, and an effective one must be
        among them.

        The venue's one stop is the least protective stop standing, by the
        merge rule (:meth:`_merged_trading_stop`): the lowest stop under a
        long, the highest under a short, the widest trailing distance. Each
        parent may have stood at any of its intervals holding the
        ``execTime``: a write between its request and its answer, or one of
        unknown outcome, leaves both the levels before and the new ones
        possible. The stop the venue is known to carry is the merge of each
        parent's newest effective interval
        (:meth:`_failsafe_stop_record_effective`), a parent without one
        left out; it owns the fire unless the execution price tells
        otherwise: of the stops the venue may have carried (an interval is
        possible when every parent known to stand has an interval at least
        as tight), a fired stop-loss is the one nearest its price. The known
        stop breaks a tie, then the looser, then the newer one.

        Read with the wide bounds; a judgement the wide bounds leave
        ambiguous reads it again with the bounds the core proved
        (:meth:`_failsafe_stop_label_within`).

        :return: ``((exit id, parent Pine entry id), False)`` for a fire of
            a fail-safe stop, ``(None, True)`` for an ambiguous one, and
            ``(None, False)`` for an external one.
        """
        return self._failsafe_stop_label_within(entry, exec_side, VENUE_CLOCK_WIDE_BOUNDS)

    def _failsafe_stop_label_within(
            self, entry: dict, exec_side: str, bounds: VenueClockBounds,
    ) -> tuple[tuple[str, str | None] | None, bool]:
        """The labels of :meth:`_failsafe_stop_label_at` for the venue clock ``bounds``.

        The fire's range for narrower bounds lies inside the one for wider
        bounds, so a label the wide bounds decide (the range apart from the
        stand, or inside its sure part whole) narrower ones decide the same.
        """
        stop_type = str(entry.get('stopOrderType') or '')
        if stop_type not in _STOP_FIRE_TYPES:
            return None, False
        try:
            exec_ms = int(entry.get('execTime') or 0)
        except (TypeError, ValueError):
            exec_ms = 0
        try:
            exec_price = float(entry.get('execPrice') or 0.0)
        except (TypeError, ValueError):
            exec_price = 0.0
        trailing_fire = stop_type == 'TrailingStop'
        idx = self._closed_leg(exec_side)
        protected = 'buy' if exec_side == 'sell' else 'sell'
        parents: list[list[_StandOption]] = []
        spans: list[tuple[int, int | None]] = []
        known: list[tuple[int, int | None]] = []
        for record in self._failsafe_stop_records().values():
            if record.get('idx') != idx or record.get('side') != protected:
                continue
            from_entry = record.get('from_entry')
            parent_entry = from_entry if isinstance(from_entry, str) and from_entry else None
            held: list[_StandOption] = []
            for interval in _flat_ended(record, _stand_intervals(record), exec_ms):
                since, until, stop, trailing, exit_id, effective = interval[:6]
                label = exit_id or parent_entry
                level = trailing if trailing_fire else stop
                if label is None or level is None:
                    continue
                spans.append((since, until))
                sure = _sure_stand(interval) if effective else None
                if sure is not None:
                    known.append(sure)
                if exec_ms <= 0:
                    holds = until is None
                else:
                    holds = since <= exec_ms and (until is None or exec_ms <= until)
                if holds:
                    looseness = level if trailing_fire or protected == 'sell' else -level
                    held.append(_StandOption(looseness, level, effective, since,
                                             (label, parent_entry)))
            if held:
                parents.append(held)
        if exec_ms > 0:
            low, high = _fire_reach(exec_ms, bounds)
            if _stand_reach(spans, low, high) == 'apart':
                return None, False
            if _stand_reach(known, low, high) != 'covered':
                return None, True
        if not parents:
            return None, False
        fixed = [options for options in parents if any(o.effective for o in options)]
        if not fixed:
            return None, True
        standing = [max((o for o in options if o.effective), key=lambda o: o.since)
                    for options in fixed]
        carried = max(standing, key=lambda o: (o.looseness, o.since))
        if trailing_fire or exec_price <= 0.0:
            return carried.labels, False
        possible = [
            option for options in parents for option in options
            if all(other is options or any(o.looseness <= option.looseness for o in other)
                   for other in fixed)
        ]
        best = min(possible, key=lambda o: (abs(exec_price - o.level), o is not carried,
                                            -o.looseness, -o.since))
        return best.labels, False

    def _failsafe_stop_may_stand(
            self, entry: dict, exec_side: str, leg: LegType, bounds: VenueClockBounds,
    ) -> bool:
        """Whether a native fail-safe stop may have carried the field a fired stop executed on.

        A fired stop-loss or trailing stop is the fail-safe's possibly when a
        journalled stand interval of a parent protecting the closed side, with
        a level for that field, reaches any local time the execution's
        ``execTime`` can stand for (:func:`_fire_reach`, as
        :meth:`_failsafe_stop_label_within` reads it), a pending interval of a
        write that may never have landed included; without an ``execTime``,
        any journalled interval. The stand records hold no take-profit level,
        and the layers only what the position is made of now: a fired
        take-profit is the fail-safe's possibly whenever a parent wrote a
        component on the position for the side it protects since the layers
        last started over (:attr:`TradingStopLayers.refs`, every component
        with a profit level among them, a suspended or cleared one included),
        or a stand record of a parent protecting that side reaches the
        execution's time. ``bounds`` are the venue clock bounds of the
        judgement (:meth:`~_EventStreamMixin._venue_stop_verdict`).
        """
        idx = self._closed_leg(exec_side)
        protected = 'buy' if exec_side == 'sell' else 'sell'
        try:
            exec_ms = int(entry.get('execTime') or 0)
        except (TypeError, ValueError):
            exec_ms = 0
        if leg is LegType.TAKE_PROFIT:
            layers = self._trading_stop_layers_map().get(idx)
            if layers is not None and layers.side in (None, protected) and (
                    layers.refs or any(
                        levels[1] is not None for levels in (
                            *layers.failsafes.values(), *layers.clearing.values(),
                            *layers.suspended.values()))):
                return True
            profit_spans = [
                (interval[0], interval[1])
                for record in self._failsafe_stop_records().values()
                if record.get('idx') == idx and record.get('side') == protected
                for interval in _stand_intervals(record)
            ]
            if not profit_spans:
                return False
            if exec_ms <= 0:
                return True
            return _stand_reach(profit_spans, *_fire_reach(exec_ms, bounds)) != 'apart'
        trailing_fire = leg is LegType.TRAILING_STOP
        spans: list[tuple[int, int | None]] = []
        for record in self._failsafe_stop_records().values():
            if record.get('idx') != idx or record.get('side') != protected:
                continue
            spans.extend((interval[0], interval[1]) for interval in _stand_intervals(record)
                         if interval[3 if trailing_fire else 2] is not None)
        if not spans:
            return False
        if exec_ms <= 0:
            return True
        return _stand_reach(spans, *_fire_reach(exec_ms, bounds)) != 'apart'

    @staticmethod
    def _row_owns_fired_field(row: 'OrderRow', leg: LegType) -> bool:
        """Whether a bracket-ownership row puts the fired field on the venue (:func:`_row_owns_field`)."""
        return _row_owns_field(row, leg)

    def _failsafe_ever_on_leg(self, idx: int) -> bool:
        """Whether the run journalled a fail-safe stop on position ``idx``."""
        return any(record.get('idx') == idx for record in self._failsafe_stop_records().values())

    # --- the observation feed -----------------------------------------------------

    def _feed_native_failsafe_observations(
            self, rows: list[dict], market: 'InstrumentInfo', *,
            read_started_at: float | None,
    ) -> None:
        """Report the fail-safe component the venue carries for every live position.

        One observation per parent that wrote a component on a position the
        venue shows open on its side (a cleared one included, so its clear
        is confirmed), and per live entry row of the run carrying exposure
        (the engine drops refs it does not track). The parent is never judged
        by its own entry row: reducing fills net the run's rows oldest first,
        so the row of a parent the engine still holds may be closed. A flat
        position, one on the other side, and a view that may predate an own
        write of the position's trading stop (in flight, or a snapshot read
        that started before it settled) report nothing: the next pass does.
        Nor does a view the protection guard does not judge either: one older
        (by ``seq``) than a view of the position already seen, or than the own
        execution that started the run's share
        (:meth:`~_ProtectionMixin._observe_position_rows`). Nor is a parent
        whose component is suspended (:attr:`TradingStopLayers.suspended`)
        reported: the venue lacks its stop because the position holds
        exposure the run does not own, by the plugin's own rule, and reporting
        that absence would have the manager judge it an external edit. Its
        manager state stays as it was (a write of it refused there degrades
        it), and the engine blocks new entries while it is suspended (the
        withheld set, :meth:`_publish_failsafe_withheld`); the stop the venue
        carries stays guarded by the protection guard, which still reports
        an edit of it.

        A view that matches the merge of the position's layers, read when no
        own write of it is unresolved, tells that the venue carries it: the
        next fail-safe write of an unchanged merge then sends nothing (after
        a restart, or a write of unknown outcome).

        A no-op without a journal or a wired sink, and on spot.

        :param rows: The position snapshot of the reconcile pass.
        :param read_started_at: Wall-clock start of the snapshot read.
        """
        sink = self.native_failsafe_observed_sink
        if sink is None or self.store_ctx is None or market.category == CATEGORY_SPOT:
            return
        views: dict[int, ProtectionLevels] = {}
        sides: dict[int, str] = {}
        for row in rows:
            if str(row.get('symbol') or '') != market.symbol:
                continue
            try:
                idx = self._position_row_index(row)
                size = self._position_row_size(row)
            except BybitPositionDataError:
                continue
            if size <= 0.0:
                continue
            if (self._position_view_superseded(idx, row) or self._view_predates_share(idx, row)
                    or not self._view_postdates_own_writes(trading_stop_key(idx),
                                                           read_started_at)):
                continue
            venue = self._trading_stop_view(idx, row)
            if venue is None:
                continue
            views[idx] = venue
            sides[idx] = str(row.get('side') or '').lower()
        tolerance = 0.5 * float(market.tick_size_str)
        parents: dict[str, int] = {}
        suspended: set[tuple[str, int]] = set()
        layers_map = self._trading_stop_layers_map()
        for idx, layers in layers_map.items():
            if idx not in views or sides[idx] != layers.side:
                continue
            merged = self._merged_trading_stop(layers, market)
            if trading_stop_levels(*merged).matches(views[idx], tolerance):
                layers.landed = merged
                with self._layers_kept_on_failure(idx):
                    self._failsafe_stops_landed(idx)
            for ref in layers.refs:
                parents.setdefault(ref, idx)
            suspended.update((ref, idx) for ref in layers.suspended)
        for entry_row in list(self.store_ctx.iter_live_orders()):
            extras = entry_row.extras or {}
            if (extras.get('kind') not in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING)
                    or float(entry_row.filled_qty) <= 0.0
                    or entry_row.side not in ('buy', 'sell')):
                continue
            if self._hedge():
                idx = HEDGE_IDX_BUY if entry_row.side == 'buy' else HEDGE_IDX_SELL
            else:
                idx = 0
            if idx not in views or sides[idx] != entry_row.side:
                continue
            core = extras.get(CORE_CLIENT_ORDER_ID_EXTRA)
            parents.setdefault(core if isinstance(core, str) and core
                               else entry_row.client_order_id, idx)
        for ref, idx in parents.items():
            if (ref, idx) in suspended:
                continue
            stop, profit, trailing = self._failsafe_component_carried(
                idx, ref, views[idx], market)
            sink(ref, stop_level=stop, profit_level=profit, trailing_stop=trailing)

    def _failsafe_component_carried(
            self, idx: int, ref: str, venue: ProtectionLevels, market: 'InstrumentInfo',
    ) -> Triple:
        """The parent's fail-safe component a venue view of position ``idx`` shows.

        A view the merge of an own write explains (the newest such write
        first) shows that write's component of the parent, absent when the
        write carried none; so does the merge of the layers as they stand,
        with and without the parent's component. Any other view is not the
        bot's: it is reported as the venue shows it, a static stop as the
        stop level and a trailing stop as its distance.
        """
        tolerance = 0.5 * float(market.tick_size_str)
        layers = self._trading_stop_layers_map().get(idx)
        if layers is not None:
            candidates: list[tuple[Triple, dict[str, Triple]]] = list(reversed(layers.sent))
            candidates.append((self._merged_trading_stop(layers, market),
                               layers.failsafes))
            without = {other: levels for other, levels in layers.failsafes.items()
                       if other != ref}
            candidates.append((self._merged_trading_stop(layers, market, failsafes=without),
                               without))
            for merged, components in candidates:
                if trading_stop_levels(*merged).matches(venue, tolerance):
                    return components.get(ref, _NONE3)
        if venue == ProtectionLevels():
            return _NONE3
        if venue.trailing:
            return None, venue.limit, venue.trail_distance
        return venue.stop, venue.limit, None

    # --- orphaned components ------------------------------------------------------

    async def _retire_orphan_failsafe_components(
            self, market: 'InstrumentInfo', rows: list[dict],
    ) -> None:
        """Remove the fail-safe components whose parent has no live stop leg, or that a shared position cannot carry.

        The engine clears a parent's component when its last stop leg ends;
        a crash between the leg's end and that clear leaves the component on
        the venue, and the restarted engine, which has no stop leg to seed a
        worst-SL from, never writes it again. A parent with no live
        stop-loss or trailing leg row in the journal has nothing for the
        component to protect: it is removed with a write of the merge without
        it, through the guard like every write. A removal whose landing is
        not known (:attr:`TradingStopLayers.clearing`: a write of unknown
        outcome, or one a crash cut short) is sent again the same way, unless
        the venue is seen carrying the merge already.

        The removal goes by the position row of ``rows`` (the snapshot of
        the reconcile pass), and waits for the next pass when that row is
        missing, older than a view of the position already seen, or older
        than the run's share (:meth:`_failsafe_row_current`). A position
        that also holds exposure the run does not own carries no fail-safe
        stop (:meth:`_publish_native_failsafe_sl`): a whole-position stop
        would close that exposure too. Once the snapshot shows such exposure
        on a position carrying fail-safe components, with or without an
        orphan, every component is taken off and those of live parents are
        suspended (:attr:`TradingStopLayers.suspended`) until the position
        is the run's alone again. A failure is logged and left to the next
        pass.

        :param rows: The position snapshot of the reconcile pass.
        """
        if self.store_ctx is None or market.category == CATEGORY_SPOT:
            return
        for idx, layers in list(self._trading_stop_layers_map().items()):
            if not layers.clearing and not layers.failsafes:
                continue
            try:
                async with self._trading_stop_lock(idx):
                    await self._clear_orphan_failsafe_components(market, idx, rows)
            except Exception as exc:  # noqa: BLE001 - the reconcile pass must not die
                logger.warning(
                    "Bybit native fail-safe removal of %s on position %s failed (the next "
                    "pass retries): %s",
                    sorted(layers.clearing), idx, exc, exc_info=traceback_wanted(exc),
                )

    def _failsafe_row_current(self, idx: int, row: dict) -> bool:
        """Whether position ``row`` of leg ``idx`` may judge the run's share.

        Not when a newer view of the leg was already seen
        (:meth:`~_ProtectionMixin._position_view_superseded`) or the row is
        older than the own execution that started the run's share
        (:meth:`~_ProtectionMixin._view_predates_share`): such a row shows
        exposure the position no longer holds.
        """
        return not (self._position_view_superseded(idx, row)
                    or self._view_predates_share(idx, row))

    def _failsafe_position_shared(
            self, rows: list[dict], market: 'InstrumentInfo', idx: int, side: str | None,
    ) -> bool | None:
        """Whether position ``idx`` also holds exposure the run does not own, by ``rows``.

        :return: ``None`` when ``rows`` cannot tell: no side, no open row of
            the side, an unreadable row, or one that is not current
            (:meth:`_failsafe_row_current`).
        """
        if side is None:
            return None
        tolerance = market.qty_step / 2 if market.qty_step > 0 else 1e-9
        try:
            row, share, venue_size = self._failsafe_exposure(
                [row for row in rows if str(row.get('symbol') or '') == market.symbol],
                idx, side)
        except BybitPositionDataError:
            return None
        if row is None or not self._failsafe_row_current(idx, row):
            return None
        return venue_size > share + tolerance

    async def _clear_orphan_failsafe_components(
            self, market: 'InstrumentInfo', idx: int, rows: list[dict],
    ) -> None:
        """Write position ``idx``'s merge without the orphans and the clearing components.

        The orphans are the components the orphan rule takes out
        (:meth:`_apply_orphan_rule`). On a position that also holds exposure
        the run does not own, without any fail-safe component. On a position
        the run holds alone that has suspended components, nothing is sent
        here: the re-arm (:meth:`_rearm_suspended_failsafe_components`)
        sends the one merge of every parent, which leaves the clearing
        components out. Runs under the position's trading-stop lock (the
        caller takes it).
        While an exit's write of the position is in flight, nothing is sent:
        that write's merge may land after this one; the next pass removes
        the components.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None or self.store_ctx is None:
            return
        if not layers.clearing and not layers.failsafes:
            return
        key = trading_stop_key(idx)
        if self._protection_writes.get(key, (0, 0.0))[0] > 0:
            return
        shared = self._failsafe_position_shared(rows, market, idx, layers.side)
        if shared is None or (not shared and not layers.clearing
                              and not self._orphan_refs(layers, active=True)
                              & layers.failsafes.keys()):
            return
        with self._layers_kept_on_failure(idx), self._journal_transaction():
            orphaned = self._apply_orphan_rule(layers, active=True)
            self._audit_orphans(idx, orphaned)
            if not shared and layers.suspended:
                # Every write of a position the run holds alone carries every
                # suspended component (:meth:`_write_native_failsafe`): the
                # re-arm of the same pass sends the merge, without the
                # clearing components.
                self._persist_trading_stop_layers(idx)
                return
            removed = dict(layers.failsafes) if shared else {}
            if removed:
                logger.warning(
                    "Bybit position %s holds exposure the run does not own: taking the "
                    "native fail-safe stops of %s off it until it holds only the run's "
                    "exposure again", idx, sorted(removed),
                )
            clearing = dict(layers.clearing)
            suspended = dict(layers.suspended)
            layers.take_off(removed)
            layers.suspend(removed)
            # The write leaves every clearing component out of the merge.
            left = list(layers.clearing)
            left_ms = self._leave_failsafe_stop_records(idx, left)
            merged = self._merged_trading_stop(layers, market)
            owner = layers.owner
            components = layers.note_sent(merged)
            self._persist_trading_stop_layers(idx)
        if merged == layers.landed:
            with self._layers_kept_on_failure(idx):
                self._failsafe_stops_landed(idx)
            return
        levels = trading_stop_levels(*merged)
        row_coid, _retiring = self._trading_stop_write_owner(
            str(idx), (list(clearing) or list(removed))[0])
        write = self._expect_protection(
            key, levels, row_coid=self._trading_stop_record_row(idx, layers.side, row_coid),
            protects=layers.side)
        try:
            # The run may see the position go while the write is out (a
            # reducing fill retires it without the trading-stop lock) and the
            # next position open on the same index: a ``10002`` answer is
            # signed anew only while the guard still holds the write, which
            # it forgets with the position. Otherwise the refusal is the answer.
            with timestamp_retry_while(lambda: write in self._protection_write_ids):
                await self._call('/v5/position/trading-stop', method='post',
                                 body=self._trading_stop_body(market, idx, merged),
                                 auth=True)
        except BybitAPIError as e:
            if e.ret_code == 34040:
                self._trading_stop_taken(
                    idx, merged, key, owner, self._settle_protection(key, levels, write=write))
                return
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                # The components stay clearing: the next pass sends again.
                self._settle_protection(key, None, write=write)
                self._trading_stop_outcome_unknown(idx)
                self._unleave_failsafe_stop_records(idx, left, left_ms, unknown=True)
                raise
            current = self._settle_protection(key, None, rejected=levels, write=write)
            if current:
                self._failsafe_write_refused(idx, merged, components, dict(removed), clearing,
                                             suspended)
            self._unleave_failsafe_stop_records(idx, left, left_ms, unknown=False)
            if is_trading_stop_zero_position_reject(e):
                if current:
                    # A write of a position gone since says nothing of the next one's,
                    # nor its refusal of the trading stop the venue holds now.
                    self._forget_protection(key)
                    self._venue_proved_bare(idx)
            raise
        except VenueWritesQuarantinedError:
            self._settle_protection(key, None, rejected=levels, write=write)
            self._failsafe_write_refused(idx, merged, components, dict(removed), clearing,
                                         suspended)
            self._unleave_failsafe_stop_records(idx, left, left_ms, unknown=False)
            raise
        except BaseException:
            self._settle_protection(key, None, write=write)
            self._trading_stop_outcome_unknown(idx)
            self._unleave_failsafe_stop_records(idx, left, left_ms, unknown=True)
            raise
        self._trading_stop_taken(
            idx, merged, key, owner, self._settle_protection(key, levels, write=write))

    # --- suspended components -----------------------------------------------------

    async def _rearm_suspended_failsafe_components(
            self, market: 'InstrumentInfo', rows: list[dict],
    ) -> None:
        """Write the suspended fail-safe components again once their position is the run's alone.

        A suspended component (:attr:`TradingStopLayers.suspended`) is what
        its parent asked for last, kept off the position while it also held
        exposure the run does not own. Once ``rows`` (the snapshot of the
        reconcile pass) show the position current and holding only the run's
        exposure (:meth:`_failsafe_position_shared`), all of them come back
        with one write (:meth:`_write_native_failsafe`: a fresh position read,
        the merge, the guard, under the position's lock), audited with
        generation ``0``: the venue goes straight to the merge of every
        parent, never through a tighter merge of only some of them. An
        engine write that reaches the position first carries them the same
        way. Each stays suspended until the venue is known to carry the
        merge (:meth:`_failsafe_stops_landed`), and only then does the
        observation feed report its parent again: a write refused, of
        unknown outcome, or cut short by a crash leaves the suspension in
        the journal, and the next pass (of a restarted process too) sends
        it again. A suspended stop whose parent has no live stop leg any
        more is dropped instead (:meth:`_apply_orphan_rule`), once the
        position is the run's alone. A failure is logged and left to the next pass; a
        write of a parent the engine sends meanwhile (a clear, or its own
        re-arm of a degraded parent) takes that parent's suspension over.
        The pass ends by publishing the parents still suspended to the
        engine (:meth:`_settle_failsafe_withheld`), which blocks new entries
        while any is.

        :param rows: The position snapshot of the reconcile pass.
        """
        if self.store_ctx is None or market.category == CATEGORY_SPOT:
            return
        for idx, layers in list(self._trading_stop_layers_map().items()):
            protects = layers.side
            if (protects is None or not layers.suspended
                    or self._failsafe_position_shared(rows, market, idx, protects) is not False):
                continue
            try:
                async with self._trading_stop_lock(idx):
                    await self._rearm_position(market, idx, protects)
            except Exception as exc:  # noqa: BLE001 - the reconcile pass must not die
                logger.warning(
                    "Bybit native fail-safe re-arm on position %s failed (the next pass "
                    "retries): %s", idx, exc, exc_info=traceback_wanted(exc),
                )
        self._settle_failsafe_withheld()

    async def _rearm_position(self, market: 'InstrumentInfo', idx: int, protects: str) -> None:
        """The write of :meth:`_rearm_suspended_failsafe_components` for position ``idx``, under its lock.

        The components are read under the lock, so a write of the engine that
        took a suspension over is never undone, and the orphan rule
        (:meth:`_apply_orphan_rule`) applies first. The write is the one of
        the first suspended parent left, which carries the others
        (:meth:`_fold_suspended_components`); every one of them stays
        suspended until the venue is known to carry the merge.
        """
        layers = self._trading_stop_layers_map().get(idx)
        if layers is None or layers.side != protects or not layers.suspended:
            return
        if self._orphan_refs(layers):
            with self._layers_kept_on_failure(idx), self._journal_transaction():
                self._audit_orphans(idx, self._apply_orphan_rule(layers))
                self._persist_trading_stop_layers(idx)
            if not layers.suspended:
                return
        ref, component = next(iter(layers.suspended.items()))
        logger.info(
            "Bybit position %s holds only the run's exposure again: re-arming the native "
            "fail-safe of %s", idx, sorted(layers.suspended),
        )
        await self._write_native_failsafe(NativeBracketSnapshot(
            parent_entry_dispatch_ref=ref, symbol=market.symbol,
            parent_side='long' if protects == 'buy' else 'short',
            stop_level=component[0], profit_level=component[1], trailing_stop=component[2],
            generation=0,
        ), market, idx, protects)

    # --- the withheld signal ------------------------------------------------------

    def _failsafe_withheld_journal(self) -> dict[int, frozenset[str]]:
        """positionIdx -> the suspended parents its journalled layers hold.

        The committed state of :attr:`TradingStopLayers.suspended`: restored
        with the layers (:meth:`_trading_stop_layers_map`) and changed only
        once a journal write of them committed (:meth:`_note_failsafe_withheld`).
        """
        self._trading_stop_layers_map()
        journal = self._failsafe_withheld_journalled
        if journal is None:
            journal = self._failsafe_withheld_journalled = {}
        return journal

    def _note_failsafe_withheld(self, idx: int, refs: frozenset[str]) -> None:
        """Position ``idx``'s layers were journalled withholding the stops of ``refs``.

        Inside a plugin write span the change is staged and applied when the
        outermost span commits (:meth:`~_ReconcileMixin._journal_transaction`,
        which calls :meth:`_commit_failsafe_withheld`), and dropped when it
        rolls back: the engine never learns a set the journal does not hold.
        Outside a span the journal write already committed.
        """
        staged = self._failsafe_withheld_staged
        if staged is not None:
            staged[idx] = refs
            return
        self._commit_failsafe_withheld({idx: refs})

    def _commit_failsafe_withheld(self, changes: dict[int, frozenset[str]]) -> None:
        """Apply committed changes of the journalled suspensions, then publish the set."""
        journal = self._failsafe_withheld_journal()
        for idx, refs in changes.items():
            if refs:
                journal[idx] = refs
            else:
                journal.pop(idx, None)
        self._publish_failsafe_withheld()

    def _publish_failsafe_withheld(self) -> None:
        """Tell the engine every parent whose stop the plugin withholds, by the journal.

        The complete set over every position
        (:attr:`~BrokerPlugin.native_failsafe_withheld_sink`):
        the engine blocks new entries on the symbol while a parent is in it,
        and opens the gate once the venue is known to carry the parent's stop
        again (:meth:`_failsafe_stops_landed`), the parent no longer needs
        one (:meth:`_apply_orphan_rule`), or its position is gone.
        """
        sink = self.native_failsafe_withheld_sink
        if sink is None:
            return
        refs: set[str] = set()
        for held in self._failsafe_withheld_journal().values():
            refs.update(held)
        sink(frozenset(refs))

    def _settle_failsafe_withheld(self) -> None:
        """Bring the journal and the layers' suspensions together, then publish the set.

        Called once per reconcile pass. The teardowns of dropped layers not
        yet committed are retried first (:meth:`_tear_down_trading_stop_layers`);
        a position still pending one is not settled, as the layers its journal
        holds are the retired ones. A layers change whose journal write failed
        is not always put back in memory, and the published set is the
        journalled one; each position
        whose suspensions differ from the journal is settled
        (:meth:`_settle_position_withheld`). A position with a fail-safe
        write in flight is left to that write, which journals the layers
        itself. A failure is logged and left to the next pass. The first
        pass of a process publishes the set restored from the journal.
        """
        if self.store_ctx is None:
            return
        teardowns = self._trading_stop_teardowns()
        for idx in sorted(teardowns):
            if self._trading_stop_lock(idx).locked():
                continue
            try:
                self._tear_down_trading_stop_layers(idx)
            except Exception as exc:  # noqa: BLE001 - the reconcile pass must not die
                logger.warning(
                    "Bybit native fail-safe layers of position %s could not be torn down "
                    "(the next pass retries): %s",
                    idx, exc, exc_info=traceback_wanted(exc),
                )
        journal = self._failsafe_withheld_journal()
        for idx, layers in sorted(self._trading_stop_layers_map().items()):
            if (frozenset(layers.suspended) == journal.get(idx, frozenset())
                    or idx in teardowns or self._trading_stop_lock(idx).locked()):
                continue
            try:
                self._settle_position_withheld(idx)
            except Exception as exc:  # noqa: BLE001 - the reconcile pass must not die
                logger.warning(
                    "Bybit native fail-safe suspensions of position %s could not be "
                    "journalled (the next pass retries): %s",
                    idx, exc, exc_info=traceback_wanted(exc),
                )
        self._publish_failsafe_withheld()

    def _settle_position_withheld(self, idx: int) -> None:
        """Settle position ``idx``, whose suspensions in memory differ from the journal.

        A component a rolled-back span took out of :attr:`TradingStopLayers.clearing`
        or :attr:`TradingStopLayers.suspended` (a landed merge,
        :meth:`_failsafe_stops_landed`, or the orphan rule,
        :meth:`_apply_orphan_rule`) is put back from the journalled layers:
        the stand records that span closed are still open, and journalling
        the layers without it would leave them open for good. The parent
        stays withheld until the step that took it out runs again and
        commits (the next view of the merge, the re-arm, the orphan
        removal). What is left in memory and not in the journal (a take-off
        of the reconcile pass) is journalled.
        """
        assert self.store_ctx is not None
        layers = self._trading_stop_layers_map()[idx]
        journalled = self._journalled_trading_stop_layers(idx)
        with self._journal_transaction():
            if journalled is not None and journalled.side == layers.side:
                for ref, levels in journalled.clearing.items():
                    if ref not in layers.failsafes:
                        layers.clearing.setdefault(ref, levels)
                for ref, levels in journalled.suspended.items():
                    layers.suspended.setdefault(ref, levels)
                if layers.suspended.keys() == journalled.suspended.keys():
                    return
            self._persist_trading_stop_layers(idx)

    def _journalled_trading_stop_layers(self, idx: int) -> TradingStopLayers | None:
        """The layers of position ``idx`` as the journal holds them, ``None`` when it holds none."""
        if self.store_ctx is None:
            return None
        payload = self.store_ctx.keyed_events_for_run_id(TRADING_STOP_LAYERS_EVENT).get(str(idx))
        if not isinstance(payload, dict):
            return None
        try:
            return TradingStopLayers.from_payload(payload)
        except (TypeError, ValueError):
            return None
