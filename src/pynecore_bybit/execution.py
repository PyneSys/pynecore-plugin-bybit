"""Order-execution mix-in for the Bybit plugin (spot M2, linear M3).

Implements the write side of :class:`~pynecore.core.plugin.broker.BrokerPlugin`:
every ``execute_*`` and ``modify_*`` path over ``POST /v5/order/*``, plus
quantity/price quantization onto the instrument grid.

Spot execution model:

- Entries are plain Market / Limit orders, or conditional
  (``orderFilter=StopOrder`` + ``triggerPrice``) market orders for the
  STOP type. Market orders always send ``marketUnit='baseCoin'`` — the
  venue default for a market BUY is quoteCoin, which would misread the
  Pine base-denominated quantity.
- The exit bracket is SOFTWARE: a plain limit TP leg plus a conditional
  stop-market SL leg. The engine owns the OCA cascade between them and
  the partial-fill amends; spot has no reduce-only flag, the semantics
  hold structurally (a sell cannot exceed the held inventory).

Linear execution model (differences):

- No ``isLeverage`` / ``marketUnit`` — linear quantities are
  base-denominated contracts. Conditional orders are plain trigger orders
  (``triggerPrice`` + ``triggerDirection``; ``orderFilter=StopOrder`` is a
  spot-only concept).
- Exit legs and closes carry the native ``reduceOnly`` flag; the bracket
  itself stays the engine-driven SOFTWARE pair until the ``trading-stop``
  position attach is verified live (per the plan's conservative rule).
- On a hedge-mode account entries stamp the intent side's ``positionIdx``
  and the reduce/close/bracket paths run through the core one-way
  emulator's ``PositionPort`` primitives (``positions.py``) instead of
  ``execute_close`` / ``_place_exit_leg``.

Inverse execution model (differences from linear):

- Wire quantities are whole USD contracts while the Pine side stays
  base-denominated (TV semantics, measured). Every dispatch converts at
  an explicit anchor price — entries at the limit / trigger / last trade
  price, reduce paths (exit legs, closes) at the net-position mirror's
  effective anchor so a core full-close lands exactly on the venue's
  contract count even after price drift between entries. The per-coid
  anchor is remembered (map + store-row extras) and the event stream
  converts the fills back at the SAME anchor, so a full fill sums exactly
  to the dispatched base quantity.
- The dispatch bookkeeping (``_dispatch_qty`` / ``_filled_cum`` /
  BrokerStore row qty) runs in the WIRE domain (contracts); only the
  core-facing ``ExchangeOrder`` / ``OrderEvent`` objects carry base.
- ``minNotionalValue`` is the contract count itself (1 contract == 1 USD)
  and the qty ceilings / ``minOrderQty`` are contract-denominated, so the
  preflight checks run in the wire domain.
- Hedge mode is refused at startup on inverse (Bybit supports it on USDT
  perpetuals and inverse futures only, and the ``PositionPort`` volume
  contract cannot carry the price-dependent base->contract conversion).

Shared across categories:

- ``orderLinkId`` carries the deterministic client-order-id (NATIVE
  idempotency): a duplicate submission is rejected (spot 170141, linear
  110072) and resolved by looking the original order up by the same id.
  A live or filled original is adopted; a DEAD original (Bybit never
  allows client-id reuse, even after a confirmed cancel — measured live)
  raises ``ClientOrderIdSpentError`` so the engine re-dispatches under a
  fresh id instead of adopting a cancelled order as live.
- Every dispatch row is persisted BEFORE the wire send (when persistence
  is on): the spot inventory attribution keys on the ``orderLinkId``
  being resolvable, so a crash between send and ack must not orphan a
  fill into "foreign activity" (which would trip the balance invariant).

Scope note: this is the forward dispatch path — persist-first crash
*recovery*, disappearance detection and the cancel-tentative state machine
are the robustness milestone, mirroring the cTrader plugin's phasing.
"""
import asyncio
import logging
import sqlite3
from abc import ABC
from collections.abc import Callable, Sequence
from dataclasses import replace
from decimal import ROUND_UP, Decimal, InvalidOperation
from time import time as epoch_time
from typing import TYPE_CHECKING

from pynecore.core.broker.exceptions import (
    BracketAttachAfterFillRejectedError,
    ClientOrderIdSpentError,
    ExchangeOrderRejectedError,
    OrderDispositionUnknownError,
    OrderSkippedByPlugin,
    VenueWritesQuarantinedError,
)
from pynecore.core.broker.idempotency import (
    KIND_CLOSE,
    KIND_ENTRY,
    KIND_ENTRY_TRIGGERED,
    KIND_EXIT_SL,
    KIND_EXIT_TP,
)
from pynecore.core.broker.models import (
    CancelDispositionOutcome,
    CancelIntent,
    CloseIntent,
    DispatchEnvelope,
    EntryIntent,
    ExchangeOrder,
    ExitIntent,
    LegType,
    OrderStatus,
    OrderType,
)
from pynecore.core.broker.protection_guard import (
    POSITION_PROTECTION_LEVELS_EXTRA,
    ProtectionLevels,
)
from pynecore.core.broker.store_helpers import (
    BRACKET_OWN_STATE_ACTIVE,
    BRACKET_OWN_STATE_RELEASED,
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    EXTRAS_KEY_BRACKET_OWN_LEG_ID,
    EXTRAS_KEY_BRACKET_OWN_SL,
    EXTRAS_KEY_BRACKET_OWN_STATE,
    EXTRAS_KEY_BRACKET_OWN_TP,
    EXTRAS_KEY_BRACKET_OWN_TRAIL_OFFSET,
    EXTRAS_KEY_REJECTED_ON_ABSENCE,
    STATE_BRACKET_OWN,
    STATE_REJECTED,
    create_bracket_ownership_row,
    create_entry_order_row,
    is_proven_refusal,
    iter_active_bracket_ownerships,
    mark_disposition_unknown,
    mark_rejected,
    update_bracket_ownership_state,
)
from pynecore.core.plugin import override

from ._base import _BybitBase, _JsonScalar
from .exceptions import (
    AMBIGUOUS_DISPOSITION_CODES,
    BybitAPIError,
    BybitError,
    BybitGonePositionWriteError,
    BybitOvertakenTradingStopRefusalError,
    BybitTradingStopWriteUnknownError,
    DUPLICATE_COID_CODES,
    ORDER_NOT_FOUND_CODES,
    is_benign_trading_stop_reject,
    is_order_amend_unchanged_reject,
    is_reduce_only_zero_position_reject,
    is_trading_stop_level_crossed_reject,
    is_trigger_crossed_reject,
    is_trading_stop_zero_position_reject,
    map_broker_error,
    reject_error,
)
from .helpers import (
    BRACKET_HANDOVERS_EVENT,
    TRADING_STOP_WRITES_EVENT,
    BRACKET_OWN_STOOD_SINCE_EXTRA,
    BRACKET_OWN_STOOD_UNTIL_EXTRA,
    BRACKET_OWN_WIRE_QTY_EXTRA,
    CATEGORY_SPOT,
    ENTRY_CANCEL_CUM_EXEC_EXTRA,
    ENTRY_CLOSED_FLAT_EXTRA,
    ENTRY_REMAINDER_CANCELLED_EXTRA,
    EXECUTION_SINCE_SKEW_MS,
    TRIGGER_DIRECTION_FALL,
    TRIGGER_DIRECTION_RISE,
    VENUE_CLOCK_LEAD_MAX_MS,
    VENUE_CLOCK_TRAIL_MAX_MS,
    TradingStopPrior,
    TradingStopWrite,
    base_to_contracts,
    base_to_contracts_reduce,
    bracket_lifetime_key,
    bracket_stood_since_ms,
    bracket_stood_until_ms,
    bracket_wire_qty,
    contracts_to_base,
    exit_leg_levels,
    format_decimal,
    quantize_qty,
    round_price,
    trading_stop_key,
    trading_stop_levels,
    trading_stop_writes,
    venue_filled_qty,
    wire_link_id,
)
from .models import InstrumentInfo
from .positions import HEDGE_IDX_BUY, HEDGE_IDX_SELL, POSITION_MODE_HEDGE
from .rest import timestamp_retry_while
from .state import (
    _ENDED_ORDER_STATUSES, _cum_exec_qty, _ended_cum_exec_qty, parse_exchange_order,
)

if TYPE_CHECKING:
    from pynecore.core.broker.storage import OrderRow

    from .failsafe import OwnerWrite, Triple

logger = logging.getLogger(__name__)

_SIDE_WIRE = {'buy': 'Buy', 'sell': 'Sell'}

#: Synthetic broker leg id of the one-way (netting) position in the
#: bracket-ownership rows: ``positionIdx`` 0 on the wire. Hedge rows carry
#: the venue leg indexes '1'/'2', so this doubles as the netting-vs-hedge
#: discriminator on the cancel/modify clear paths.
_NETTING_LEG_ID = '0'

#: How long a settled trading-stop handover
#: (:data:`~pynecore_bybit.helpers.BRACKET_HANDOVERS_EVENT`), and a write of a
#: position its later writes surely replaced
#: (:data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`), is kept: a
#: fired stop's execution can be delivered late (the backfill after an outage).
_HANDOVER_RECORD_RETENTION_MS = 7 * 86_400_000

#: Terminal ``orderStatus`` values with nothing live and no fill behind
#: them: the order died without becoming a position. A duplicate
#: ``orderLinkId`` reject that resolves to one of these means the id is
#: SPENT (Bybit never allows client-id reuse — measured live on the demo:
#: spot 170141, inverse 110072 on a re-create after a confirmed cancel),
#: so adopting the row as a live order would silently leave the intent
#: without a working order. ``PartiallyFilledCanceled`` belongs here: its
#: fills were already reported on the ORIGINAL dispatch, the id itself is
#: dead.
_DEAD_ORDER_STATUSES = frozenset({
    'Cancelled', 'PartiallyFilledCanceled', 'Deactivated', 'Rejected',
})

#: Clock-skew margin (ms) applied to the duplicate-reject spent-original
#: guard. Bybit rejects a signed request whose client timestamp drifts
#: beyond its ``recv_window`` (~1 s), so client and server clocks are held
#: closely aligned; the margin absorbs that residual skew so an in-process
#: retry (whose original was created at ~the same instant as this
#: instance's persist-first dispatch row) can never be misread as spent.
_SPENT_COID_SKEW_MS = 5_000

#: Age (ms since a close send's persist-first row was written) before an
#: empty venue read settles that send as never received. Bybit books an order
#: asynchronously, so a POST that landed moments before a crash can be absent
#: from both order endpoints and the execution list for a while. Same window
#: as the parked-dispatch resolver's grace for that indexing lag
#: (``_PARKED_DISPATCH_GRACE_S`` in :mod:`~pynecore_bybit.reconcile`).
_CLOSE_SEND_VISIBILITY_GRACE_MS = 30_000

#: Row extras flag of a dispatch retired by :meth:`_retire_spent_dispatch`:
#: the venue order under its ``orderLinkId`` is a prior instance's, never
#: this row's.
_PRIOR_INSTANCE_ORDER_EXTRA = 'prior_instance_order'

#: Slack when comparing an executed quantity with zero: the quantities are
#: exact decimal strings, the slack only absorbs the float round-trip.
_FILL_EPS = 1e-9


def _writes_still_needed(
        writes: list[TradingStopWrite], now_ms: int,
) -> list[TradingStopWrite]:
    """The journalled writes of a position a fire the run can still be asked about may have stood on.

    A fired stop's execution can be delivered late, by up to
    :data:`_HANDOVER_RECORD_RETENTION_MS` (the backfill after an outage). The
    venue carried the newest write it surely took (answered no later than
    :data:`~pynecore_bybit.helpers.VENUE_CLOCK_LEAD_MAX_MS` before the
    execution) or one sent after it: the writes before the newest one surely
    taken by the start of that reach stood on no execution inside it. Every
    later write stays, answered or not. The lead bound is the wide one, never
    one the core proved for this process: the journal outlives the process,
    and a later process judges what this one kept with the wide bounds.
    """
    reach = now_ms - _HANDOVER_RECORD_RETENTION_MS
    surely = [position for position, write in enumerate(writes)
              if write.answered_ms is not None
              and write.answered_ms + VENUE_CLOCK_LEAD_MAX_MS <= reach]
    return writes[surely[-1]:] if surely else list(writes)


def _handover_levels(record: dict, name: str) -> 'Triple | None':
    """The owner levels a handover journals under ``name``; ``None`` when unreadable.

    ``'superseded'``: the levels the superseded row's writer sent;
    ``'levels'``: the levels the replacement's write sends.
    """
    levels = record.get(name)
    if not isinstance(levels, list) or len(levels) != 3:
        return None
    parsed: list[float | None] = []
    for level in levels:
        if level is None:
            parsed.append(None)
        elif isinstance(level, (int, float)) and not isinstance(level, bool):
            parsed.append(float(level))
        else:
            return None
    return parsed[0], parsed[1], parsed[2]


class _ExecutionMixin(_BybitBase, ABC):
    """Order execution mix-in: every ``execute_*`` and ``modify_*`` path."""

    # --- identity bookkeeping ----------------------------------------------

    def _record_identity(self, coid: str, *, pine_id: str | None,
                         from_entry: str | None, leg_type: LegType,
                         qty: float) -> None:
        """Remember a dispatch's Pine identity for event reverse-mapping.

        Also seeds the in-memory quantity cursor the event stream's
        partial-vs-filled discriminator reads when persistence is off.
        """
        self._order_identity[coid] = (pine_id, from_entry, leg_type)
        self._dispatch_qty[coid] = qty

    def _resolve_identity(
            self, order_link_id: str | None, order_id: str | None,
    ) -> tuple[str | None, str | None, LegType | None]:
        """Reverse-map an exchange event to its Pine identity.

        In-memory map first (always current within one process), then the
        BrokerStore rows (survive restarts). ``(None, None, None)`` marks
        external activity the event stream must drop.
        """
        if order_link_id:
            identity = self._order_identity.get(order_link_id)
            if identity is not None:
                return identity
        row = None
        if self.store_ctx is not None:
            if order_link_id:
                row = self.store_ctx.get_order(order_link_id)
            if row is None and order_id:
                row = self.store_ctx.find_by_ref('order_id', order_id)
        return (None, None, None) if row is None else self._row_identity(row)

    @staticmethod
    def _row_identity(row: 'OrderRow') -> tuple[str | None, str | None, LegType | None]:
        """The Pine identity a journal row holds, as :meth:`_resolve_identity` returns it."""
        extras = row.extras or {}
        if extras.get(_PRIOR_INSTANCE_ORDER_EXTRA):
            return None, None, None
        kind = extras.get('kind')
        if kind == 'exit_leg':
            leg = (LegType.TAKE_PROFIT if extras.get('leg') == 'tp'
                   else LegType.STOP_LOSS)
            return extras.get('exit_id'), row.from_entry, leg
        if kind == 'close':
            return None, extras.get('close_of_entry'), LegType.CLOSE
        return row.pine_entry_id, None, LegType.ENTRY

    def _own_order_link_id(self, order_link_id: str | None, order_id: str | None) -> str:
        """The journal row id of a venue object, its ``orderLinkId`` or its ``orderId``.

        A venue object normally names the run's row by ``orderLinkId``. One
        that carries only the ``orderId`` (an execution or order object the
        venue sent without the link id) is attributed through the stored
        venue order id by :meth:`_resolve_identity`; the row's id it resolves
        to is what the fill cursor, the inverse anchor and the core's client
        order id (:meth:`~_EventStreamMixin._core_client_order_id`) are keyed
        by, so it must travel with the identity. A prior instance's order is
        not the row's.

        :param order_link_id: The object's ``orderLinkId``, possibly empty.
        :param order_id: The object's ``orderId``, possibly empty.
        :return: The row's client order id, ``''`` when neither id names one.
        """
        if order_link_id:
            return order_link_id
        if not order_id or self.store_ctx is None:
            return ''
        row = self.store_ctx.find_by_ref('order_id', order_id)
        if row is None or (row.extras or {}).get(_PRIOR_INSTANCE_ORDER_EXTRA):
            return ''
        return row.client_order_id

    # --- dispatch core --------------------------------------------------------

    async def _order_post(self, endpoint: str, body: dict[str, _JsonScalar], *,
                          coid: str, context: str) -> dict:
        """POST one signed order request, classifying the failure modes.

        - Transport trouble (timeout, dropped connection) is ambiguous —
          the request may have reached the venue — so it parks as
          :class:`OrderDispositionUnknownError` and the engine verifies
          against ``get_open_orders`` (the deterministic ``orderLinkId``
          makes the match exact).
        - A mapped ``retCode`` (auth / rate limit / insufficient balance)
          raises its taxonomy class; anything else is a definitive
          :class:`ExchangeOrderRejectedError` — Bybit rejected before
          booking, nothing is live.
        - A duplicate ``orderLinkId`` reject means the venue already knows
          the id. A live (or filled) original is adopted as the result,
          keeping retries idempotent end-to-end. A DEAD original
          (cancelled / rejected — nothing live, no fill) means the id is
          spent: Bybit never allows client-id reuse, so the create did NOT
          land and adopting the dead row would silently report a working
          order that does not exist. That case raises
          :class:`ClientOrderIdSpentError` — the sync engine re-anchors
          the envelope and re-dispatches under a fresh id.
        """
        try:
            return await self._call(endpoint, method='post', body=body, auth=True)
        except BybitAPIError as e:
            if e.ret_code in DUPLICATE_COID_CODES:
                existing = await self._lookup_order_by_coid(coid)
                if existing is not None:
                    status = str(existing.get('orderStatus') or '')
                    prior_instance = self._duplicate_original_is_spent(coid, existing)
                    if prior_instance:
                        self._retire_spent_dispatch(coid)
                    if status in _DEAD_ORDER_STATUSES:
                        raise ClientOrderIdSpentError(
                            f"Bybit {context}: orderLinkId {coid} is spent — "
                            f"the venue refused the create as a duplicate and "
                            f"the original order is terminal "
                            f"({status}); nothing is live under this id"
                        ) from e
                    if prior_instance:
                        raise ClientOrderIdSpentError(
                            f"Bybit {context}: orderLinkId {coid} is spent — "
                            f"the duplicate original was created "
                            f"({existing.get('createdTime')!r}) before this "
                            f"instance's dispatch, so it belongs to a prior "
                            f"run; re-dispatching under a fresh id"
                        ) from e
                    logger.info(
                        "Bybit %s: duplicate orderLinkId %s — adopting the "
                        "already-landed order %s (status %s)",
                        context, coid, existing.get('orderId'), status,
                    )
                    return existing
                raise OrderDispositionUnknownError(
                    f"Bybit {context}: duplicate orderLinkId {coid} but the "
                    f"original order is not readable",
                    client_order_id=coid, cause=e,
                ) from e
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                # Server timeout / internal error AFTER the request reached
                # Bybit — the order may have been booked before the error,
                # so a definitive reject here would let the engine retry
                # under a fresh orderLinkId and open duplicate exposure.
                # Park as disposition-unknown; the engine verifies against
                # ``get_open_orders`` by the deterministic orderLinkId.
                raise OrderDispositionUnknownError(
                    f"Bybit {context}: server-side failure "
                    f"(retCode={e.ret_code}); disposition unknown",
                    client_order_id=coid, cause=e,
                ) from e
            mapped = map_broker_error(e)
            if mapped is not None:
                raise mapped from e
            if context == "entry" and is_trigger_crossed_reject(e):
                # A stop or stop-limit entry whose trigger the last trade
                # already passed: in Pine it is triggered at once.
                raise ExchangeOrderRejectedError(str(e), level_crossed=True) from e
            raise reject_error(e) from e
        except BybitError as e:
            raise OrderDispositionUnknownError(
                f"Bybit {context} transport failure; disposition unknown",
                client_order_id=coid, cause=e,
            ) from e

    async def _lookup_order_by_coid(self, coid: str) -> dict | None:
        """Find an order by its ``orderLinkId`` (open set, then history)."""
        market = await asyncio.to_thread(self._broker_market)
        for endpoint in ('/v5/order/realtime', '/v5/order/history'):
            try:
                result = await self._call(endpoint, {
                    'category': market.category,
                    'symbol': market.symbol,
                    'orderLinkId': coid,
                }, auth=True)
            except BybitError:
                continue
            entries = result.get('list') or []
            if entries:
                return entries[0]
        return None

    async def close_leg_executed(
            self, symbol: str, leg_id: str, coids: Sequence[str], since_ms: int,
    ) -> int | None:
        """What the reduce-only orders sent under ``coids`` executed, in grid steps.

        :class:`~pynecore.core.plugin.broker.PositionPort` primitive. Each send
        is settled on its own (:meth:`_close_send_executed`); the answer is the
        sum of the sends' executed wire quantities, or ``None`` as soon as one
        send cannot be settled yet.
        """
        del symbol, leg_id
        market = await asyncio.to_thread(self._broker_market)
        executed = Decimal(0)
        for coid in coids:
            send_executed = await self._close_send_executed(market, coid, since_ms)
            if send_executed is None:
                return None
            executed += send_executed
        step = Decimal(market.qty_step_str)
        return int((executed / step).to_integral_value(ROUND_UP))

    async def _close_send_executed(
            self, market: InstrumentInfo, coid: str, since_ms: int,
    ) -> Decimal | None:
        """What ONE close send under ``coid`` executed (wire quantity), or ``None``.

        A send is one reduce-only order whose ``orderLinkId`` is the coid's
        wire form. Its answer is decided from three readings, in this order:

        1. The persist-first row, looked up across every process instance of
           the run (:meth:`~pynecore.core.broker.storage.RunContext.get_order_for_run_id`),
           present (this or a prior instance) or absent; it only dates the
           send. An absent row is a send the retention purge cleaned up (a
           closed row is purged while the pending close that sent it lives
           on) or one whose crash came before the row write (then no POST
           followed). The row's state is never evidence: ``rejected`` is
           written both for a POST the venue refused and by the parked-
           dispatch resolver after repeated absent order lookups, which does
           not prove that the order never landed.
        2. The order object (:meth:`_confirm_lookup`, open set then history):
           visible and working, visible and terminal (``Filled`` or one of
           :data:`_DEAD_ORDER_STATUSES`), not visible, or the read failed.
           A not-visible order is not working (a live order always appears in
           the open set): it never reached the venue, or aged out of the
           documented 24 h history retention of a Cancelled / Rejected order.
        3. For a not-visible order only, its own executions by ``orderLinkId``
           from ``since_ms`` on (:meth:`_order_executions`): found, none, or
           the read failed; and the send's age against
           :data:`_CLOSE_SEND_VISIBILITY_GRACE_MS`, from the row's write (or
           ``since_ms`` without a row). Bybit books an order asynchronously,
           so inside the grace an order that landed just before a crash may
           be missing from every endpoint.

        Decision table (first matching line wins):

        =================  ============  =======  ===============
        Order              Executions    Age      Answer
        =================  ============  =======  ===============
        read failed        (not read)    any      ``None``
        visible, working   (not read)    any      ``None``
        visible, terminal  (not read)    any      ``cumExecQty``
        not visible        (not read)    inside   ``None``
        not visible        read failed   past     ``None``
        not visible        found         past     sum ``execQty``
        not visible        none          past     ``0``
        =================  ============  =======  ===============

        The table is the same for every row case (present, prior instance,
        purged, ``rejected``, never written); the row only sets the age. A
        POST the venue refused leaves nothing under the id, so it settles as
        ``0`` once the grace has passed. An order :meth:`_confirm_lookup`
        reports as a prior instance's (created before this instance's own row
        of the id) is treated as not visible, and
        its executions after ``since_ms`` count: per the port contract an
        over-count is the safe direction. ``None`` means the core sends
        nothing and asks again on its next sync.
        """
        link_id = wire_link_id(coid)
        row = (self.store_ctx.get_order_for_run_id(link_id)
               if self.store_ctx is not None else None)
        order, conclusive = await self._confirm_lookup(market, link_id)
        if not conclusive:
            return None
        if order is not None:
            status = str(order.get('orderStatus') or '')
            if status != 'Filled' and status not in _DEAD_ORDER_STATUSES:
                return None
            ended = _ended_cum_exec_qty(order)
            if ended is None:
                # The ended order carries no usable executed quantity: a
                # zero would report the close as not executed.
                return None
            return Decimal(str(ended))
        sent_ms = row.created_ts_ms if row is not None else since_ms
        if int(epoch_time() * 1000) - sent_ms < _CLOSE_SEND_VISIBILITY_GRACE_MS:
            return None
        entries, complete = await self._order_executions(
            market, '', since_ms - EXECUTION_SINCE_SKEW_MS, order_link_id=link_id,
        )
        if not complete:
            return None
        executed = Decimal(0)
        for entry in entries:
            executed += Decimal(str(entry.get('execQty') or '0'))
        return executed

    def _duplicate_original_is_spent(self, coid: str, existing: dict) -> bool:
        """Whether a duplicate-reject original is a spent prior-instance order.

        A duplicate ``orderLinkId`` reject normally means an in-process retry
        of the SAME dispatch already landed — adopting the found order keeps
        the retry idempotent. But a crashed prior instance can leave an
        orphaned envelope whose replay rebuilds the SAME (spent) ``coid``; the
        venue then returns the PREVIOUS instance's already-filled order, and
        adopting it would report a phantom live order for a position that is
        gone. This instance wrote its persist-first dispatch row moments
        before the wire send, so the original is spent when its ``createdTime``
        predates that row's creation by more than the client/server
        clock-skew margin. An in-process retry cannot trip this: its original
        was created at ~the same instant as the row.

        Inert without persistence (no dispatch row to anchor on) and when the
        original carries no parseable ``createdTime`` — both fall back to the
        pre-existing adopt-the-original behaviour.
        """
        if self.store_ctx is None:
            return False
        row = self.store_ctx.get_order(coid)
        if row is None:
            return False
        try:
            created = int(existing.get('createdTime') or 0)
        except (TypeError, ValueError):
            return False
        if created <= 0:
            return False
        return created < row.created_ts_ms - _SPENT_COID_SKEW_MS

    def _retire_spent_dispatch(self, coid: str) -> None:
        """Forget this instance's dispatch under an id a prior instance spent.

        Nothing of this instance landed under ``coid``: the venue holds only
        the prior instance's order. Left live, the persist-first row and the
        identity map would claim that order — its executions would book as
        this run's fills (measured live: bybit-inverse cycle 225, a 166-
        contract execution from six hours earlier booked as the new long's
        fill and doubled the book).
        """
        self._order_identity.pop(coid, None)
        self._dispatch_qty.pop(coid, None)
        if self.store_ctx is not None:
            row = self.store_ctx.get_order(coid)
            if row is not None:
                # The closed row stays readable by ``orderLinkId``: the flag
                # keeps :meth:`_resolve_identity` from mapping the prior
                # instance's executions onto it.
                extras = dict(row.extras or {})
                extras[_PRIOR_INSTANCE_ORDER_EXTRA] = True
                self.store_ctx.upsert_order(coid, extras=extras)
            self.store_ctx.close_order(coid)

    # --- sizing / pre-flight ----------------------------------------------------

    def least_tradable_qty(self, price: float) -> float:
        """Smallest base quantity one Bybit order can trade at ``price``.

        Inverse: one step of whole USD contracts converted at ``price`` (the
        book holds base units, the venue whole contracts). Linear: the quantity
        grid step; a reduce-only order is not held to the minimum order
        quantity, so the grid is the bound an exit meets. Spot: the least
        sellable quantity of the inventory port (grid, minimum quantity and
        minimum notional). ``0.0`` before the instrument is resolved.

        :param price: The price the quantity would trade at.
        :return: The least tradable quantity in base units.
        """
        market = self._market
        if market is None:
            return 0.0
        if market.category == CATEGORY_SPOT:
            port = self._spot_port
            return 0.0 if port is None else float(port.position_dust_threshold)
        if market.is_inverse:
            return market.qty_step / price if price > 0.0 else 0.0
        return market.qty_step

    @staticmethod
    def _quantize_or_skip(
            market: InstrumentInfo, qty: float, *,
            intent_key: str, label: str,
    ) -> Decimal:
        """Floor ``qty`` onto the base grid; skip a zero result."""
        quantized = quantize_qty(qty, market.qty_step_str)
        if quantized <= 0:
            raise OrderSkippedByPlugin(
                f"Skipping {label}: size {qty} quantizes to zero on the "
                f"{market.symbol} grid ({market.qty_step_str}). No order sent.",
                intent_key=intent_key, reason="below_min_size",
                context={'symbol': market.symbol, 'qty': qty,
                         'qty_step': market.qty_step_str},
            )
        return quantized

    def _preflight_order(
            self, market: InstrumentInfo, qty: Decimal, *,
            is_market: bool, price: Decimal | None,
            intent_key: str, label: str, reduce_only: bool = False,
    ) -> None:
        """Enforce the venue's per-order bounds without clamping.

        ``reduce_only`` skips the LOWER bounds (``minOrderQty`` / minimum
        notional): a position can legitimately shrink below every venue
        minimum — its close must always be dispatchable, or the residue
        is stranded forever (measured on the inverse lane, 2026-08-21: a
        1-contract remainder sat under the $5 ``minNotionalValue`` and no
        close could ever take it back). The venue-side reject is the
        backstop if it disagrees. The per-order maximums always apply.

        ``qty`` arrives in the WIRE domain (base units on spot/linear,
        whole USD contracts on inverse), which is the domain every venue
        bound is quoted in. Quantity ceilings (``maxMarketOrderQty`` /
        ``maxLimitOrderQty`` on spot, ``maxMktOrderQty`` / ``maxOrderQty``
        on derivatives), the derivative minimum (``minOrderQty``) and the
        QUOTE-denominated minimum notional (spot ``minOrderAmt`` /
        derivative ``minNotionalValue``) all skip loudly — a single
        out-of-range order is declined, never a stop of trading. The linear market-order
        notional check uses the latest observed trade price (with no price
        seen yet the venue-side reject is the backstop); on inverse the
        contract count IS the notional.
        """
        cap = (market.max_market_order_qty if is_market
               else market.max_limit_order_qty)
        if 0 < cap < float(qty):
            raise OrderSkippedByPlugin(
                f"Skipping {label}: size {qty} above the {market.symbol} "
                f"per-order maximum {cap}. No order sent.",
                intent_key=intent_key, reason="above_max_size",
                context={'symbol': market.symbol, 'qty': float(qty),
                         'max_qty': cap},
            )
        if reduce_only:
            return
        if 0 < float(qty) < market.min_order_qty:
            raise OrderSkippedByPlugin(
                f"Skipping {label}: size {qty} below the {market.symbol} "
                f"per-order minimum {market.min_order_qty}. No order sent.",
                intent_key=intent_key, reason="below_min_size",
                context={'symbol': market.symbol, 'qty': float(qty),
                         'min_order_qty': market.min_order_qty},
            )
        min_notional = market.min_order_amt or market.min_notional
        if min_notional > 0:
            if market.is_inverse:
                # 1 contract == 1 USD: the wire quantity IS the quote
                # notional, no price reference needed.
                if float(qty) < min_notional:
                    raise OrderSkippedByPlugin(
                        f"Skipping {label}: notional {float(qty):.8g} "
                        f"{market.quote_coin} below the {market.symbol} "
                        f"minimum {min_notional}. No order sent.",
                        intent_key=intent_key, reason="below_min_notional",
                        context={'symbol': market.symbol, 'qty': float(qty),
                                 'min_notional': min_notional},
                    )
                return
            ref_price = price
            if ref_price is None and self._last_price is not None:
                ref_price = Decimal(str(self._last_price))
            if ref_price is not None \
                    and float(qty * ref_price) < min_notional:
                raise OrderSkippedByPlugin(
                    f"Skipping {label}: notional {float(qty * ref_price):.8g} "
                    f"{market.quote_coin} below the {market.symbol} minimum "
                    f"{min_notional}. No order sent.",
                    intent_key=intent_key, reason="below_min_notional",
                    context={'symbol': market.symbol, 'qty': float(qty),
                             'min_notional': min_notional},
                )

    # --- inverse contract mapping ------------------------------------------------

    def _inverse_anchor_for(self, coid: str, *,
                            fallback: float | None = None) -> Decimal | None:
        """Resolve the base<->contract anchor price of one inverse dispatch.

        In-memory map first (always current in-process), then the
        BrokerStore row's ``anchor`` extra (survives restarts), then the
        caller's fallback (typically the execution price — degrades the
        exact base summation to a per-slice approximation, but never
        drops a fill).
        """
        anchor = self._wire_anchor.get(coid)
        if anchor is not None:
            return anchor
        if self.store_ctx is not None and coid:
            row = self.store_ctx.get_order(coid)
            raw = (row.extras or {}).get('anchor') if row is not None else None
            if raw:
                anchor = Decimal(str(raw))
                self._wire_anchor[coid] = anchor
                return anchor
        if fallback is not None and fallback > 0:
            return Decimal(str(fallback))
        return None

    def _inverse_fill_anchor(
            self, coid: str, *, from_entry: str | None, side: str,
            contracts: float, exec_price: float, reducing: bool,
    ) -> Decimal:
        """Pick the base<->contract factor of one execution slice.

        A reducing slice that covers the whole mirrored position converts
        to exactly the base the core was told it holds, whatever the
        slice's own anchor: the venue closed every contract, so the book
        must land on exactly flat. Otherwise the dispatch's recorded
        anchor applies, then the parent entry's anchor for a coid-less
        venue-materialised leg (a trading-stop close carries no
        ``orderLinkId``, so its slice has no anchor of its own — measured
        live: bybit-inverse cycle 119, a trailing stop on an adopted 155-
        contract position converted at its 78155.6 fill price against a
        77772.98 average, leaving a 9.8e-06 base phantom the reversal
        then tried to close on a flat venue), and last the execution
        price (degrades the exact summation to a per-slice approximation,
        but never drops a fill).
        """
        net_c = self._inverse_net_contracts
        net_b = abs(self._inverse_net_base)
        if (reducing and net_c != 0.0 and net_b > 0.0
                and (side == 'sell') == (net_c > 0.0)
                and abs(net_c) * (1.0 - 1e-9) <= contracts <= abs(net_c) * (1.0 + 1e-9)):
            return Decimal(str(contracts)) / Decimal(str(net_b))
        anchor = self._inverse_anchor_for(coid)
        if anchor is None and from_entry is not None:
            entry_coid = self._entry_coid_for(from_entry)
            if entry_coid is not None:
                anchor = self._inverse_anchor_for(entry_coid)
        return anchor if anchor is not None else Decimal(str(exec_price))

    async def _inverse_ref_price(
            self, market: InstrumentInfo, price: Decimal | None,
    ) -> Decimal:
        """Pick the entry-side conversion anchor.

        The order's own limit / trigger price when it has one (the price
        the fill is expected at), else the last trade seen on the kline
        stream, else one REST ticker read — a market entry must convert
        at SOME live price; with none obtainable the entry is rejected
        (a definitive per-order reject, the engine keeps running).
        """
        if price is not None and price > 0:
            return price
        if self._last_price is not None and self._last_price > 0:
            return Decimal(str(self._last_price))
        try:
            result = await self._call('/v5/market/tickers', {
                'category': market.category,
                'symbol': market.symbol,
            })
        except BybitError as e:
            raise ExchangeOrderRejectedError(
                f"Bybit inverse conversion needs a reference price and the "
                f"ticker read failed for {market.symbol}: {e}"
            ) from e
        rows = result.get('list') or []
        last = float((rows[0] if rows else {}).get('lastPrice') or 0.0)
        if last > 0:
            return Decimal(str(last))
        raise ExchangeOrderRejectedError(
            f"Bybit reports no last price for {market.symbol} — cannot "
            f"convert the base quantity to inverse contracts"
        )

    @staticmethod
    def _inverse_entry_contracts(
            market: InstrumentInfo, qty: float, anchor: Decimal, *,
            intent_key: str, label: str,
    ) -> Decimal:
        """Convert a base-denominated quantity to contracts at a fixed anchor.

        Entries anchor at their own price level; the in-place amend
        paths reuse the dispatch's recorded anchor through this helper.
        """
        contracts = base_to_contracts(qty, anchor, market.qty_step_str)
        if contracts <= 0:
            raise OrderSkippedByPlugin(
                f"Skipping {label}: size {qty} converts to zero contracts "
                f"at {anchor} on the {market.symbol} grid "
                f"({market.qty_step_str}). No order sent.",
                intent_key=intent_key, reason="below_min_size",
                context={'symbol': market.symbol, 'qty': qty,
                         'anchor': float(anchor),
                         'qty_step': market.qty_step_str},
            )
        return contracts

    async def _inverse_reduce_contracts(
            self, market: InstrumentInfo, qty: float, *,
            intent_key: str, label: str, parent_entry: str | None = None,
    ) -> tuple[Decimal, Decimal]:
        """Convert a reduce-side base quantity (exit leg / close) to contracts.

        An exit leg protecting one entry (``parent_entry``) converts at THAT
        entry's own dispatch anchor with the entry's floor: the engine sizes
        the bracket in the base the entry reported (contracts / anchor), so
        the same anchor and rounding land exactly on the entry's contract
        count, and the leg's fills convert back to exactly the entry's base.
        Converting a per-entry leg through the net mirror instead puts it on
        the position's average price — on a pyramid the legs sit at
        different prices, the leg lands a contract short of its entry and the
        residual keeps the intent alive after the leg fills (measured live:
        bybit-inverse cycles 41, 47 and 53).

        Everything else converts through the net-position mirror's effective
        anchor (venue contracts over the base reported to the core), so the
        proportions the engine computes in base land on the same proportions
        in contracts. A request covering the whole mirrored base snaps onto
        the venue's exact contract count — this is what makes a core
        full-close leave zero residue even after the reversal auto-flip
        repriced part of the position. With no known position (defensive
        orders on a flat book) the last-price entry anchor applies and the
        venue's reduce-only handling is the backstop.

        :return: ``(contracts, anchor)`` — the anchor is recorded per coid
            so the fills convert back to exactly the requested base.
        """
        entry_anchor: Decimal | None = None
        if parent_entry is not None:
            entry_coid = self._entry_coid_for(parent_entry)
            if entry_coid is not None:
                entry_anchor = self._inverse_anchor_for(entry_coid)
        net_c = abs(self._inverse_net_contracts)
        net_b = abs(self._inverse_net_base)
        if net_c > 0.0 and net_b > 0.0:
            anchor = Decimal(str(net_c)) / Decimal(str(net_b))
            if qty >= net_b * (1.0 - 1e-9):
                contracts = quantize_qty(net_c, market.qty_step_str)
            elif entry_anchor is not None:
                anchor = entry_anchor
                contracts = min(
                    base_to_contracts(qty, anchor, market.qty_step_str),
                    quantize_qty(net_c, market.qty_step_str),
                )
            else:
                # Reduce side rounds to the NEAREST contract (capped at the
                # mirrored count): a floored entry makes every base slice
                # worth a hair under its contract share, so flooring here
                # loses one contract per slice and the final sub-contract
                # residue converts to zero forever — while the full-cover
                # snap above sits on a knife edge between two independently
                # accumulated float sums and cannot be relied on to catch
                # that residue.
                contracts = min(
                    base_to_contracts_reduce(qty, anchor, market.qty_step_str),
                    quantize_qty(net_c, market.qty_step_str),
                )
        elif entry_anchor is not None:
            anchor = entry_anchor
            contracts = base_to_contracts(qty, anchor, market.qty_step_str)
        else:
            anchor = await self._inverse_ref_price(market, None)
            contracts = base_to_contracts_reduce(qty, anchor, market.qty_step_str)
        if contracts <= 0:
            raise OrderSkippedByPlugin(
                f"Skipping {label}: size {qty} converts to zero contracts "
                f"at {anchor} on the {market.symbol} grid "
                f"({market.qty_step_str}). No order sent.",
                intent_key=intent_key, reason="below_min_size",
                context={'symbol': market.symbol, 'qty': qty,
                         'anchor': float(anchor),
                         'qty_step': market.qty_step_str},
            )
        return contracts, anchor

    def _inverse_amend_contracts(
            self, market: InstrumentInfo, qty: float, anchor: Decimal, *,
            intent_key: str, label: str,
    ) -> Decimal:
        """Convert an amended reduce-side base quantity at its pinned anchor.

        The amend target is the base the parent entry actually filled
        (contracts / entry anchor), so at the leg's own anchor the product
        is a whole contract count up to float noise — nearest wins it back;
        flooring here lost one contract per amend whenever the pinned anchor
        sat below the entry's price (measured live: bybit-inverse cycle 53,
        153 filled, bracket amended to 152, the residual kept the bracket
        alive and the venue's reduce-only cap cancelled its TP). Capped at
        the mirrored net count; the order is reduce-only besides.
        """
        contracts = base_to_contracts_reduce(qty, anchor, market.qty_step_str)
        net_c = abs(self._inverse_net_contracts)
        if net_c > 0.0:
            contracts = min(contracts, quantize_qty(net_c, market.qty_step_str))
        if contracts <= 0:
            raise OrderSkippedByPlugin(
                f"Skipping {label}: size {qty} converts to zero contracts "
                f"at {anchor} on the {market.symbol} grid "
                f"({market.qty_step_str}). No order sent.",
                intent_key=intent_key, reason="below_min_size",
                context={'symbol': market.symbol, 'qty': qty,
                         'anchor': float(anchor),
                         'qty_step': market.qty_step_str},
            )
        return contracts

    async def _held_execution_close_qty(
            self, market: InstrumentInfo, intent: CloseIntent, *, label: str,
    ) -> tuple[Decimal, Decimal | None]:
        """Size a ``held_execution_close`` against the venue position.

        The engine read the venue position (:meth:`get_position`) right
        before and sends it as ``intent.qty``; it includes an execution no
        journal row booked, so neither the journal nor the inverse
        net-position mirror can size it (a full-cover close through
        :meth:`_inverse_reduce_contracts` would snap onto the mirror's
        contract count and leave the unbooked contracts open). The position
        is read again here (:meth:`~_PositionsMixin._venue_exposure_to_close`)
        and the close covers it, by the venue's own wire size when
        ``intent.qty`` covers what the venue reports, else by ``intent.qty``
        (the venue grew meanwhile). The order is ``reduceOnly`` besides, so
        it can never open or grow opposite exposure.

        On inverse the conversion anchor is the venue's contracts over the
        base the core is told they are worth, so the close's fills convert
        back to that base.

        Spot has no reduce-only order and no position object: what the bot
        owns of the wallet is its inventory ledger, which takes in the held
        order's execution once the plugin read it (the engine's recovery,
        :meth:`~_OrderHistoryMixin.fetch_order_execution`, or the inventory
        reconcile). So the spot close sells at most what the ledger holds
        right now (:meth:`get_position`, read fresh; dust below the least
        sellable quantity is flat), never the wallet's other base coins, and
        a sell without borrowing (``isLeverage=0``) cannot open a short. A
        spot account holds no short, so a buy close is declined.

        :return: ``(wire quantity, anchor)``, the anchor ``None`` off inverse.
        :raises OrderSkippedByPlugin: When the venue (on spot: the ledger) is
            flat or holds the other side, on a spot buy close, or when the
            quantity is zero on the grid; nothing was sent.
        :raises ExchangeConnectionError: Or another broker-taxonomy error when
            the venue read fails; nothing was sent.
        """
        if market.category == CATEGORY_SPOT:
            if intent.side != 'sell':
                raise OrderSkippedByPlugin(
                    f"Skipping {label}: a spot account holds no short to "
                    f"close. No order sent.",
                    intent_key=intent.intent_key, reason="unsupported",
                    context={'symbol': market.symbol, 'qty': intent.qty},
                )
            owned = await self.get_position(market.symbol)
            target = (None if owned is None or owned.side != 'long'
                      else (quantize_qty(owned.size, market.qty_step_str), owned.size))
        else:
            target = await self._venue_exposure_to_close(market, intent.side)
        if target is None:
            raise OrderSkippedByPlugin(
                f"Skipping {label}: the venue holds no {market.symbol} "
                f"position this {intent.side} closes. No order sent.",
                intent_key=intent.intent_key, reason="position_flat",
                context={'symbol': market.symbol, 'qty': intent.qty},
            )
        wire, core = target
        covers = intent.qty >= core * (1.0 - 1e-9)
        anchor: Decimal | None = None
        if market.is_inverse:
            anchor = wire / Decimal(str(core))
            qty = wire if covers else min(
                base_to_contracts_reduce(intent.qty, anchor, market.qty_step_str), wire,
            )
        else:
            qty = wire if covers else min(quantize_qty(intent.qty, market.qty_step_str), wire)
        if qty <= 0:
            raise OrderSkippedByPlugin(
                f"Skipping {label}: size {intent.qty} is zero on the "
                f"{market.symbol} grid ({market.qty_step_str}). No order sent.",
                intent_key=intent.intent_key, reason="below_min_size",
                context={'symbol': market.symbol, 'qty': intent.qty,
                         'qty_step': market.qty_step_str},
            )
        return qty, anchor

    def _record_anchor(self, coid: str, anchor: Decimal | None,
                       extras: dict) -> dict:
        """Remember a dispatch's conversion anchor (map + row extras)."""
        if anchor is None:
            return extras
        self._wire_anchor[coid] = anchor
        return {**extras, 'anchor': format_decimal(anchor)}

    @staticmethod
    def _core_qty(qty: Decimal, anchor: Decimal | None) -> float:
        """The core-facing (base) value of a wire quantity."""
        if anchor is None:
            return float(qty)
        return contracts_to_base(qty, anchor)

    # --- persistence helpers -----------------------------------------------------

    def _persist_leg_row(
            self, coid: str, *, market: InstrumentInfo, side: str,
            qty: Decimal, intent_key: str | None, extras: dict,
            from_entry: str | None = None,
            sl_level: float | None = None, tp_level: float | None = None,
    ) -> None:
        """Persist-first row for a non-entry dispatch (exit leg / close).

        Written BEFORE the wire send so the spot inventory attribution can
        resolve the ``orderLinkId`` even when the ack is lost — an
        unattributable own fill would otherwise book as foreign activity
        and trip the balance invariant.
        """
        if self.store_ctx is None:
            return
        self.store_ctx.upsert_order(
            coid,
            symbol=market.symbol,
            side=side,
            qty=float(qty),
            state='submitted',
            intent_key=intent_key,
            from_entry=from_entry,
            sl_level=sl_level,
            tp_level=tp_level,
            extras=extras,
        )

    def _confirm_row(self, coid: str, order_id: str, extras: dict) -> None:
        """Advance a persisted row to ``confirmed`` with its exchange id."""
        if self.store_ctx is None:
            return
        self.store_ctx.upsert_order(
            coid, state='confirmed', exchange_order_id=order_id,
            extras=extras,
        )
        self.store_ctx.add_ref(coid, 'order_id', order_id)

    def _mark_dispatch_failure(self, coid: str, exc: Exception) -> None:
        """Advance a persisted row on a failed POST (journal contract)."""
        if self.store_ctx is None:
            return
        if isinstance(exc, OrderDispositionUnknownError):
            mark_disposition_unknown(self.store_ctx, coid=coid)
        else:
            mark_rejected(self.store_ctx, coid=coid)

    # --- BrokerPlugin: execute path -----------------------------------------------

    @override
    async def execute_entry(self, envelope: DispatchEnvelope) -> list[ExchangeOrder]:
        """Open or add to the position/inventory (MARKET / LIMIT / STOP entry)."""
        await self._ensure_broker_started()
        intent = envelope.intent
        assert isinstance(intent, EntryIntent)
        market = await asyncio.to_thread(self._broker_market)
        label = (f"{market.symbol} {intent.side.upper()} entry "
                 f"id={intent.pine_id!r}")
        if market.is_inverse:
            anchor = await self._inverse_ref_price(
                market, self._entry_anchor_price(intent, market),
            )
            qty = self._inverse_entry_contracts(
                market, intent.qty, anchor,
                intent_key=intent.intent_key, label=label,
            )
            return await self._place_entry_order(
                envelope, intent, market, qty, anchor,
            )
        qty = self._quantize_or_skip(
            market, intent.qty, intent_key=intent.intent_key, label=label,
        )
        return await self._place_entry_order(envelope, intent, market, qty)

    @staticmethod
    def _entry_anchor_price(
            intent: EntryIntent, market: InstrumentInfo,
    ) -> Decimal | None:
        """The entry order's own price level (the expected fill price)."""
        if intent.order_type is OrderType.LIMIT and intent.limit is not None:
            return round_price(intent.limit, market.tick_size_str)
        if intent.order_type is OrderType.STOP and intent.stop is not None:
            return round_price(intent.stop, market.tick_size_str)
        return None

    def _stop_limit_trigger(
            self, intent: EntryIntent, market: InstrumentInfo,
    ) -> Decimal | None:
        """The trigger of a Pine stop-limit order, ``None`` when it has none.

        The engine sends a stop-limit order with both prices here only on
        linear / inverse (``stop_limit_order`` NATIVE). It rests as a
        conditional Limit order that the venue triggers when the last trade
        reaches the stop (``triggerBy=LastPrice``, the chart's price), and
        then works as a plain limit — resting at its limit when it cannot
        fill at once.

        A stop the chart's last price already reached is triggered, so the
        order goes out as its plain limit at once (``None``). A stop crossed
        since that price was seen is refused by the venue (110092 / 110093)
        and the engine sends the plain limit then.

        :raises ExchangeOrderRejectedError: For a stop-limit order on spot,
            where the engine emulates it (a spot conditional order takes its
            trigger direction from the price at placement).
        """
        if intent.stop is None or intent.limit is None:
            return None
        if market.category == CATEGORY_SPOT:
            raise ExchangeOrderRejectedError(
                f"Bybit spot has no stop-limit order; the engine emulates it "
                f"(id={intent.pine_id!r})"
            )
        last = self._last_price
        stop = float(intent.stop)
        if last is not None and last > 0 and (
                last >= stop if intent.side == 'buy' else last <= stop):
            return None
        return round_price(intent.stop, market.tick_size_str)

    @staticmethod
    def _entry_order_levels(
            intent: EntryIntent, market: InstrumentInfo,
    ) -> ProtectionLevels | None:
        """The level a resting entry order carries, for the protection guard.

        A limit entry its limit price, a stop entry its trigger. A market
        entry rests nowhere (``None``). A stop-limit entry — a ``LIMIT``
        intent that still carries its ``stop`` (a conditional Limit order) —
        is not guarded at all (``None``), neither its levels nor its
        quantity: a known blind spot, a foreign edit of it goes unseen. The
        venue's view of a conditional limit order, before and after its
        trigger fired, is unverified: a guess there would judge the bot's own
        order as edited.
        """
        if intent.order_type is OrderType.LIMIT and intent.limit is not None:
            if intent.stop is not None:
                return None
            return ProtectionLevels(limit=float(round_price(intent.limit,
                                                            market.tick_size_str)))
        if intent.order_type is OrderType.STOP and intent.stop is not None:
            return ProtectionLevels(stop=float(round_price(intent.stop,
                                                           market.tick_size_str)))
        return None

    async def _place_entry_order(
            self, envelope: DispatchEnvelope, intent: EntryIntent,
            market: InstrumentInfo, qty: Decimal,
            anchor: Decimal | None = None,
    ) -> list[ExchangeOrder]:
        """Build, persist and POST one entry order of ``qty`` (wire units).

        Shared by :meth:`execute_entry` and the hedge-emulation
        ``place_leg`` primitive (which sizes the residual leg itself).
        Category shape: spot sends ``isLeverage=0`` + base-coin market
        units and uses ``orderFilter=StopOrder`` conditionals; the
        derivatives send plain trigger orders (``triggerPrice`` +
        ``triggerDirection``) and, on a hedge account, stamp the
        ``positionIdx`` of the intent side. On inverse ``qty`` arrives in
        contracts with its conversion ``anchor``; the core-facing return
        value converts back to base at the same anchor.
        """
        coid = envelope.client_order_id(
            KIND_ENTRY_TRIGGERED if intent.triggered_entry else KIND_ENTRY,
        )
        label = (f"{market.symbol} {intent.side.upper()} entry "
                 f"id={intent.pine_id!r}")
        is_spot = market.category == CATEGORY_SPOT

        body: dict = {
            'category': market.category,
            'symbol': market.symbol,
            'side': _SIDE_WIRE[intent.side],
            'qty': format_decimal(qty),
            'orderLinkId': coid,
        }
        if is_spot:
            body['isLeverage'] = 0
        elif self._position_mode == POSITION_MODE_HEDGE:
            body['positionIdx'] = (HEDGE_IDX_BUY if intent.side == 'buy'
                                   else HEDGE_IDX_SELL)
        price: Decimal | None = None
        is_market = intent.order_type is not OrderType.LIMIT
        if intent.order_type is OrderType.MARKET:
            body['orderType'] = 'Market'
            if is_spot:
                body['marketUnit'] = 'baseCoin'
        elif intent.order_type is OrderType.LIMIT:
            if intent.limit is None:
                raise ExchangeOrderRejectedError(
                    f"Bybit LIMIT entry needs a limit price (id={intent.pine_id!r})"
                )
            limit_price = round_price(intent.limit, market.tick_size_str)
            body['orderType'] = 'Limit'
            body['price'] = format_decimal(limit_price)
            body['timeInForce'] = 'GTC'
            price = limit_price
            trigger = self._stop_limit_trigger(intent, market)
            if trigger is not None:
                body['triggerPrice'] = format_decimal(trigger)
                body['triggerBy'] = 'LastPrice'
                body['triggerDirection'] = (TRIGGER_DIRECTION_RISE
                                            if intent.side == 'buy'
                                            else TRIGGER_DIRECTION_FALL)
        else:  # STOP — conditional market entry
            if intent.stop is None:
                raise ExchangeOrderRejectedError(
                    f"Bybit STOP entry needs a stop price (id={intent.pine_id!r})"
                )
            trigger = round_price(intent.stop, market.tick_size_str)
            body['orderType'] = 'Market'
            if is_spot:
                body['marketUnit'] = 'baseCoin'
                body['orderFilter'] = 'StopOrder'
            else:
                # A buy stop sits above the market (triggers on a rise),
                # a sell stop below (triggers on a fall).
                body['triggerDirection'] = (TRIGGER_DIRECTION_RISE
                                            if intent.side == 'buy'
                                            else TRIGGER_DIRECTION_FALL)
            body['triggerPrice'] = format_decimal(trigger)
        self._preflight_order(
            market, qty, is_market=is_market, price=price,
            intent_key=intent.intent_key, label=label,
        )

        entry_kind = (ENTRY_KIND_POSITION
                      if intent.order_type is OrderType.MARKET
                      else ENTRY_KIND_WORKING)
        extras = self._record_anchor(coid, anchor, {
            'kind': entry_kind, 'order_type': intent.order_type.value,
        })
        self._record_identity(coid, pine_id=intent.pine_id,
                              from_entry=None, leg_type=LegType.ENTRY,
                              qty=float(qty))
        if self.store_ctx is not None:
            create_entry_order_row(
                self.store_ctx, coid=coid, symbol=market.symbol,
                side=intent.side, qty=float(qty),
                intent_key=intent.intent_key, pine_entry_id=intent.pine_id,
                kind=entry_kind, order_type=intent.order_type.value,
            )
            if anchor is not None:
                # The conversion anchor must survive a restart; merge it
                # into the row extras right after the insert.
                self.store_ctx.upsert_order(coid, extras=extras)
            self.store_ctx.log_event(
                'dispatch_submitted', client_order_id=coid,
                intent_key=intent.intent_key,
                payload={'kind': entry_kind,
                         'order_type': intent.order_type.value},
            )
        # A resting entry is the bot's own order like an exit leg: its level
        # and quantity are guarded, so an edit someone else makes is seen.
        levels = self._entry_order_levels(intent, market)
        write: int | None = None
        if levels is not None:
            self._note_own_order_qty(coid, float(qty))
            write = self._expect_protection(coid, levels, row_coid=coid)
        try:
            result = await self._order_post('/v5/order/create', body,
                                            coid=coid, context="entry")
        except Exception as exc:
            self._mark_dispatch_failure(coid, exc)
            if levels is not None:
                if isinstance(exc, OrderDispositionUnknownError):
                    self._settle_protection(coid, None, write=write)
                else:
                    self._settle_protection(coid, None, rejected=levels, write=write)
                    self._forget_protection(coid)
            raise
        except BaseException:
            if levels is not None:
                self._settle_protection(coid, None, write=write)
            raise
        order_id = str(result.get('orderId') or '')
        self._confirm_row(coid, order_id, extras)
        if levels is not None:
            # ``_confirm_row`` rewrote the row extras; the settle persists the
            # levels again.
            self._settle_protection(coid, levels, write=write)
        if self.store_ctx is not None:
            self.store_ctx.log_event(
                'entry_dispatched', client_order_id=coid,
                exchange_order_id=order_id, intent_key=intent.intent_key,
            )
        core_qty = self._core_qty(qty, anchor)
        return [ExchangeOrder(
            id=order_id,
            symbol=intent.symbol,
            side=intent.side,
            order_type=intent.order_type,
            qty=core_qty,
            filled_qty=0.0,
            remaining_qty=core_qty,
            price=float(price) if price is not None else None,
            stop_price=(float(round_price(intent.stop, market.tick_size_str))
                        if intent.order_type is OrderType.STOP
                        and intent.stop is not None else None),
            average_fill_price=None,
            status=OrderStatus.OPEN,
            timestamp=epoch_time(),
            fee=0.0,
            fee_currency='',
            reduce_only=False,
            client_order_id=coid,
        )]

    @override
    async def execute_exit(self, envelope: DispatchEnvelope) -> list[ExchangeOrder]:
        """Place the SOFTWARE exit bracket: limit TP leg + stop-market SL leg.

        The engine owns the OCA cascade between the legs (``oca_cancel``
        SOFTWARE) and the partial-fill qty amends (``tp_sl_bracket``
        SOFTWARE), so this path only places the resting orders. A
        trail-carrying exit on the derivatives takes the trading-stop
        position-attribute path instead
        (:meth:`_execute_exit_trading_stop`); spot has no trailing
        primitive and the capability declares UNSUPPORTED, so a spot
        trail intent is refused loudly (the validator already blocks
        such scripts at startup).
        """
        return await self._execute_exit(envelope)

    async def _execute_exit(
            self, envelope: DispatchEnvelope, *,
            supersedes: 'tuple[OrderRow, ...]' = (),
    ) -> list[ExchangeOrder]:
        """:meth:`execute_exit` with the trading-stop modify hand-over.

        :param supersedes: Active netting ownership rows of the trading stop
            this attach replaces (see :meth:`_execute_exit_trading_stop`).
        """
        await self._ensure_broker_started()
        intent = envelope.intent
        assert isinstance(intent, ExitIntent)
        market = await asyncio.to_thread(self._broker_market)
        trail_carrying = (intent.trail_price is not None
                          or intent.trail_offset is not None)
        if trail_carrying and market.category == CATEGORY_SPOT:
            raise ExchangeOrderRejectedError(
                f"Bybit spot has no trailing-stop support "
                f"(exit id={intent.pine_id!r})"
            )
        label = (f"{market.symbol} exit id={intent.pine_id!r} "
                 f"from={intent.from_entry!r}")
        anchor: Decimal | None = None
        if market.is_inverse:
            qty, anchor = await self._inverse_reduce_contracts(
                market, intent.qty, intent_key=intent.intent_key, label=label,
                parent_entry=intent.from_entry,
            )
        else:
            qty = self._quantize_or_skip(
                market, intent.qty, intent_key=intent.intent_key, label=label,
            )
        if trail_carrying:
            return await self._execute_exit_trading_stop(
                envelope, intent, market, qty, anchor=anchor,
                supersedes=supersedes,
            )

        legs: list[ExchangeOrder] = []
        try:
            if intent.tp_price is not None:
                legs.append(await self._place_exit_leg(
                    envelope, intent, market, qty,
                    leg='tp',
                    price=round_price(intent.tp_price, market.tick_size_str),
                    anchor=anchor,
                ))
            if intent.sl_price is not None:
                legs.append(await self._place_exit_leg(
                    envelope, intent, market, qty,
                    leg='sl',
                    price=round_price(intent.sl_price, market.tick_size_str),
                    anchor=anchor,
                ))
        except ClientOrderIdSpentError as spent:
            # A leg id was consumed by a now-dead order (a cancel+recreate
            # bracket modify re-sent the pinned leg id the cancel just
            # spent). This is NOT an unprotected-position emergency — the
            # engine re-anchors and re-dispatches the whole bracket under
            # fresh ids — but the re-dispatch re-places EVERY leg, so a
            # sibling this attempt already placed must be rolled back
            # first or the fresh bracket would double it. The spent error
            # contract requires a VERIFIED cleanup before propagating: if
            # the sibling's disposition cannot be pinned down (an
            # ambiguous rollback cancel that a readback plus one retry
            # could not resolve, or a sibling that already executed),
            # letting any other error replace the spent signal would park
            # the whole dispatch on the sibling's id — pending
            # verification could then adopt that lone leg as the complete
            # bracket, leaving the position without its stop. Escalate to
            # the defensive-flatten path instead: it closes the exposure
            # and its residual enumeration owns the still-live sibling
            # row.
            for placed in legs:
                placed_coid = placed.client_order_id
                if not placed_coid:
                    raise BracketAttachAfterFillRejectedError(
                        f"Bybit bracket rollback cannot identify the already-placed "
                        f"sibling after a spent leg id (exit={intent.pine_id!r}, "
                        f"from_entry={intent.from_entry!r}); the venue order "
                        f"response did not preserve its orderLinkId",
                        position_coid=self._entry_coid_for(intent.from_entry)
                        or f"__pyne_orphan__{intent.symbol}__{intent.from_entry}",
                        symbol=intent.symbol,
                        position_side='buy' if intent.side == 'sell' else 'sell',
                        qty=self._core_qty(qty, anchor),
                        from_entry=intent.from_entry,
                        exit_id=intent.pine_id,
                    ) from spent
                rolled_back, executed = await self._rollback_spent_sibling(
                    market, placed_coid)
                if not rolled_back:
                    # Size the defensive close to the confirmed residual:
                    # a fill that raced the rollback already reduced the
                    # position (booked by the event stream), and the core
                    # forwards this qty verbatim into the synthesized
                    # CloseIntent — on spot that order carries no
                    # reduceOnly cap, so the pre-fill bracket size would
                    # oversell the inventory (or reject the whole close
                    # for insufficient balance). With the executed amount
                    # unmeasurable (unreadable readback / unresolvable
                    # cancel — the venue API is already failing in those
                    # branches, a snapshot read would ride the same
                    # broken transport) the full size stays the
                    # conservative default and the venue-side backstops
                    # bound the damage.
                    residual = (qty if executed is None
                                else max(qty - executed, Decimal(0)))
                    raise BracketAttachAfterFillRejectedError(
                        f"Bybit bracket rollback unresolved after a spent "
                        f"leg id (exit={intent.pine_id!r}, "
                        f"from_entry={intent.from_entry!r}): sibling "
                        f"{placed_coid} "
                        + (f"executed {executed} of {qty}"
                           if executed is not None
                           else "disposition unknown"),
                        position_coid=self._entry_coid_for(intent.from_entry)
                        or f"__pyne_orphan__{intent.symbol}__{intent.from_entry}",
                        symbol=intent.symbol,
                        position_side='buy' if intent.side == 'sell' else 'sell',
                        qty=self._core_qty(residual, anchor),
                        from_entry=intent.from_entry,
                        exit_id=intent.pine_id,
                    ) from spent
                if self.store_ctx is not None:
                    self.store_ctx.close_order(placed_coid)
            raise
        except ExchangeOrderRejectedError as exc:
            # The parent entry has already filled by the time an exit
            # dispatches, so a definitive leg reject leaves the inventory
            # OPEN AND UNPROTECTED (possibly with the sibling leg already
            # resting). Surface it distinctly so the sync engine flattens
            # with a defensive market close; the
            # already-placed sibling is enumerated by
            # :meth:`get_residual_orders_after_bracket_attach_reject`.
            #
            # Exception: the venue rejected the reduce-only leg because the
            # position is ALREADY FLAT (retCode 110017 "current position is
            # zero"). On a netting venue a bracket re-emission can race a
            # close that already flattened the shared position — the exit is
            # moot, not an unprotected-position emergency. Signal proven-flat
            # (``qty=0``): the engine skips the defensive close (which would
            # itself reject reduce-only against the flat position) and runs
            # only the OCA / residual cleanup.
            cause = exc.__cause__
            proven_flat = (
                isinstance(cause, BybitAPIError)
                and is_reduce_only_zero_position_reject(cause)
            )
            raise BracketAttachAfterFillRejectedError(
                f"Bybit exit leg rejected after entry fill "
                f"(exit={intent.pine_id!r}, from_entry={intent.from_entry!r}): "
                f"{exc}",
                position_coid=self._entry_coid_for(intent.from_entry)
                or f"__pyne_orphan__{intent.symbol}__{intent.from_entry}",
                symbol=intent.symbol,
                position_side='buy' if intent.side == 'sell' else 'sell',
                qty=0.0 if proven_flat else self._core_qty(qty, anchor),
                from_entry=intent.from_entry,
                exit_id=intent.pine_id,
                error_code=(str(cause.ret_code)
                            if isinstance(cause, BybitAPIError) else None),
            ) from exc
        return legs

    async def _execute_exit_trading_stop(
            self, envelope: DispatchEnvelope, intent: ExitIntent,
            market: InstrumentInfo, qty: Decimal, *,
            anchor: Decimal | None,
            supersedes: 'tuple[OrderRow, ...]' = (),
    ) -> list[ExchangeOrder]:
        """Attach a trail-carrying exit as the netting position's trading stop.

        ``POST /v5/position/trading-stop`` writes the one-way position's
        TP / SL / trailing attributes (``positionIdx`` 0, ``tpslMode``
        ``'Full'``) — no venue order exists until a level fires, when
        Bybit materialises a market order with an EMPTY ``orderLinkId``
        and a ``stopOrderType``. The event stream attributes that fill
        back to this exit through the PERSIST-FIRST bracket-ownership
        row written below: the same row / matcher contract the one-way
        emulation uses on hedge accounts, keyed on the synthetic netting
        leg id ``'0'``, so the existing venue-fill attribution needs no
        netting special case.

        The activation price (``trail_price``) is dropped — the trailing
        arms immediately, the same compromise the hedge-mode emulation
        makes (``activePrice`` could not be verified on the demo
        readback). A definitive reject releases the ownership row and
        escalates to the engine's defensive flatten; a vanished position
        (zero-position reject) signals proven-flat (``qty=0``) so the
        engine skips the moot close; an ambiguous / transport outcome is
        resolved by a position readback plus one retry, and if still
        undecided the row STAYS ACTIVE (the attach may have landed) and
        the defensive flatten resolves the exposure either way.

        A write that never took effect (refused by the external-intervention
        quarantine before it left the client, or definitively rejected)
        leaves the venue's trading stop exactly as it was, so the ownership
        is put back exactly as it was too: the row this attach persisted
        returns to its pre-attach snapshot, and the ``supersedes`` rows of
        the replaced stop become active again. A zero-position reject never
        took effect either: the ownership is put back the same way, then
        every row of it still live is released, as the position is flat and
        the stop it carried until then is the one a late fire belongs to.

        The rows of the stop a modify replaces are released before the write
        leaves, while the venue carries that stop until it takes the write:
        their handover to the new row is journalled in the same transaction
        (:meth:`_open_bracket_handovers`) and keeps a fire of the old stop
        theirs, or ambiguous where the venue may have taken the write already,
        until the venue is known to no longer carry their levels (a landed
        write of other owner levels or of the replacement itself, a flat
        position, or a venue view, :meth:`_settle_bracket_handovers`). A write
        that never took effect takes the handover back with the rows it
        restores; one whose outcome stays unknown leaves it pending.

        The write is journalled as one of the position's before it leaves,
        and answered once the venue took it (:meth:`_open_trading_stop_write`):
        the position carries the stop that stood before until then. A write
        that never took effect is taken out again.

        An answer can come after the run saw the position go, or after a later
        exit write took the position's trading stop over: the venue may hold
        the next position or the later write's stop by then. A write taken
        then is answered in the history, but settles none of the handovers; a
        write of unknown outcome is neither read back nor sent again, and
        raises no reject: what the later write or the next position carries
        decides, and the attach returns with its outcome unknown. A refusal of
        a write whose row a later attach under another dispatch id took over
        puts nothing back while that attach is out: refused too, it puts its
        own rows back first and then these; landed or of unknown outcome, the
        rows stay as it left them. A gone position's refusal leaves the row
        live when a later attach of the same row is out or landed: that
        attach's row it is now.

        :param supersedes: Active ownership rows of the trading stop this
            attach replaces under another dispatch id than its own (a modify
            re-attaches its own row in place, which is not among them). They
            are released in the same store
            transaction that persists the new row, so neither a protective
            fill nor a persistence failure / crash ever leaves zero or two
            active owners of this exit.
        """
        attach_coid = envelope.client_order_id(KIND_EXIT_SL)
        own_coid = f"{attach_coid}:{_NETTING_LEG_ID}"
        superseded = tuple(row for row in supersedes
                           if row.client_order_id != own_coid)
        tp_price = (round_price(intent.tp_price, market.tick_size_str)
                    if intent.tp_price is not None else None)
        sl_price = (round_price(intent.sl_price, market.tick_size_str)
                    if intent.sl_price is not None else None)
        trail_distance = self._trail_distance(market, intent.trail_offset)
        owner_levels: Triple = (
            float(tp_price) if tp_price is not None else None,
            float(sl_price) if sl_price is not None else None,
            float(trail_distance) if trail_distance is not None else None,
        )
        prior_owner: OrderRow | None = None
        own_row: OrderRow | None = None
        own_extras: dict[str, float | int] = {BRACKET_OWN_WIRE_QTY_EXTRA: float(qty)}
        # Read before the rows below are released or written again: a row
        # written again loses the guard's record persisted on it.
        prior = self._trading_stop_prior_state(int(_NETTING_LEG_ID))
        if self.store_ctx is not None:
            with self._journal_transaction():
                prior_owner = self.store_ctx.get_order(own_coid)
                if prior_owner is not None and prior_owner.closed_ts_ms is None:
                    # A re-attach of a live row keeps its lifetime, the start
                    # a restore gave it included.
                    stood_since = (prior_owner.extras or {}).get(
                        BRACKET_OWN_STOOD_SINCE_EXTRA)
                    if stood_since is not None:
                        own_extras[BRACKET_OWN_STOOD_SINCE_EXTRA] = stood_since
                for row in superseded:
                    self._release_netting_ownership(row.client_order_id)
                create_bracket_ownership_row(
                    self.store_ctx,
                    coid=own_coid,
                    symbol=intent.symbol,
                    side=intent.side,
                    qty=float(self._core_qty(qty, anchor)),
                    intent_key=intent.intent_key,
                    pine_entry_id=intent.pine_id,
                    from_entry=intent.from_entry,
                    leg_id=_NETTING_LEG_ID,
                    attach_coid=attach_coid,
                    tp_price=intent.tp_price,
                    sl_price=intent.sl_price,
                    trail_price=intent.trail_price,
                    trail_offset=intent.trail_offset,
                    oca_name=intent.oca_name,
                    oca_type=intent.oca_type,
                    extra_payload=own_extras,
                )
                own_row = self.store_ctx.get_order(own_coid)
                assert own_row is not None
                self._open_bracket_handovers(superseded, own_row, owner_levels, market)
        attach = self._open_trading_stop_write(
            int(_NETTING_LEG_ID), (tp_price is not None, sl_price is not None,
                                   trail_distance is not None),
            () if own_row is None else (own_row,), prior)
        attempt = self._open_netting_attach(own_coid)

        def attach_reject(
                msg: str, *, moot: bool, level_crossed: bool = False,
        ) -> BracketAttachAfterFillRejectedError:
            return BracketAttachAfterFillRejectedError(
                f"Bybit trading-stop attach {msg} "
                f"(exit={intent.pine_id!r}, from_entry={intent.from_entry!r})",
                position_coid=self._entry_coid_for(intent.from_entry)
                or f"__pyne_orphan__{intent.symbol}__{intent.from_entry}",
                symbol=intent.symbol,
                position_side='buy' if intent.side == 'sell' else 'sell',
                qty=0.0 if moot else self._core_qty(qty, anchor),
                from_entry=intent.from_entry,
                exit_id=intent.pine_id,
                level_crossed=level_crossed,
            )

        def put_back(peer_landed: bool) -> None:
            deferred = self._netting_deferred_put_backs.pop(own_coid, [])
            # A later write of the row the venue answered stands: its rows
            # stay as it left them.
            if self._later_trading_stop_write_landed(attach, own_row):
                return
            handover = (self._bracket_handover_records().get(bracket_lifetime_key(own_row))
                        if own_row is not None else None)
            if handover is not None and handover.get('replacement') != own_coid:
                # A later attach under another dispatch id took the row over:
                # what stands is its write. Refused, it puts its rows back
                # first, then these; landed or of unknown outcome, it leaves
                # them as it left them.
                receiver = (self._netting_put_back_receiver(str(handover.get('replacement')))
                            if handover.get('until_ms') is None else None)
                if receiver is not None:
                    self._netting_deferred_put_backs.setdefault(receiver, []).extend(
                        [lambda: put_back(peer_landed), *deferred])
                return
            self._restore_netting_ownership(own_coid, prior_owner,
                                            keep_guard_record=peer_landed)
            for superseded_row, until_ms in self._restore_bracket_handovers(
                    superseded, own_coid):
                self._restore_netting_ownership(
                    superseded_row.client_order_id, superseded_row)
                if until_ms is not None:
                    self._release_netting_ownership(
                        superseded_row.client_order_id, stood_until_ms=until_ms)
            for earlier in deferred:
                earlier()

        def end_attach(refused: bool) -> None:
            # An identical re-drive of the row still out may land, and one
            # that left later and may have landed stands: the rows are put
            # back once the attaches of the row settle, if at all.
            rollback = self._end_netting_attach(
                own_coid, attempt, put_back if refused else None)
            if rollback is not None and self.store_ctx is not None:
                with self._journal_transaction():
                    rollback()

        refusal_ended = False

        def restore_ownership() -> None:
            nonlocal refusal_ended
            refusal_ended = True
            if self.store_ctx is None:
                return
            end_attach(True)
            self._drop_trading_stop_write(attach)

        def release_ownership_on_flat(proved_bare: bool) -> None:
            if self.store_ctx is None:
                return
            # The attaches whose rows this one took over end with the
            # position: none of their stops stands on it either.
            self._netting_deferred_put_backs.pop(own_coid, None)
            # A position gone while the write was out may be followed by the
            # next one, on which a later attach of the same row may stand.
            reused = not proved_bare and (
                bool(self._netting_attaches_out.get(own_coid, set()) - {attempt})
                or self._netting_attach_landed.get(own_coid, 0) > attempt)
            with self._journal_transaction():
                restore_ownership()
                for coid in ((() if reused else (own_coid,))
                             + tuple(row.client_order_id for row in superseded)):
                    row = self.store_ctx.get_order(coid)
                    if row is not None and row.closed_ts_ms is None:
                        self._release_netting_ownership(coid)
            if proved_bare:
                # A flat position carries no trading stop.
                self._venue_proved_bare(int(_NETTING_LEG_ID))

        protects = 'buy' if intent.side == 'sell' else 'sell'
        # Whether the venue took the write on the position the run holds;
        # ``None`` once a later write or the next position decides.
        current: bool | None = True
        try:
            current = await self._post_trading_stop(
                market, tp_price=tp_price, sl_price=sl_price,
                trail_distance=trail_distance, row_coid=own_coid,
                protects=protects,
            )
        except VenueWritesQuarantinedError:
            restore_ownership()
            raise
        except BybitGonePositionWriteError as e:
            # The position went while the write was out, as below, but the
            # venue may hold the next position by now: nothing of its trading
            # stop is proven.
            release_ownership_on_flat(False)
            raise attach_reject("found the position already flat", moot=True) from e
        except BybitTradingStopWriteUnknownError as e:
            current = None if e.superseded else await self._resolve_ambiguous_trading_stop(
                market, tp_price=tp_price, sl_price=sl_price,
                trail_distance=trail_distance, row_coid=own_coid,
                protects=protects, owner_write=e.owner_write)
            if current is False:
                # Undecided after readback + one retry. The attach may
                # have landed, so the ownership row stays ACTIVE; the
                # defensive flatten below resolves the exposure and a
                # landed attach becomes moot on the flat position.
                raise attach_reject(
                    f"stayed unresolved after a server-side failure (retCode={e.ret_code})"
                    if e.ret_code is not None
                    else f"stayed unresolved after a transport failure: {e}",
                    moot=False) from e
        except BybitOvertakenTradingStopRefusalError:
            # The write changed nothing, and the later exit write that took
            # the trading stop over decides whether the position is
            # protected: no defensive close.
            restore_ownership()
            current = None
        except BybitAPIError as e:
            if e.ret_code == 34040:
                # "Not modified": the values are already attached — an
                # idempotent re-attach (restart replay, modify no-op).
                pass
            elif is_trading_stop_zero_position_reject(e):
                # The position vanished before the attach — the exit is
                # moot, not an unprotected-position emergency. Proven-flat
                # (qty=0) makes the engine skip the defensive close. The
                # write never took effect: the stop the venue carried until
                # the position vanished is the one the ownership held before
                # the attach, so that ownership is put back and released now.
                release_ownership_on_flat(True)
                raise attach_reject(
                    "found the position already flat", moot=True) from e
            else:
                restore_ownership()
                raise attach_reject(
                    f"rejected: {e}", moot=False,
                    level_crossed=is_trading_stop_level_crossed_reject(e),
                ) from e
        finally:
            # Landed or of unknown outcome unless a refusal ended it already.
            end_attach(False)
            if not refusal_ended:
                # Landed, of unknown outcome, or cut short (cancelled): the
                # attaches whose rows this one took over put nothing back. A
                # refusal's put-back takes them over itself.
                self._netting_deferred_put_backs.pop(own_coid, None)
        if current is None:
            logger.warning(
                "Bybit trading-stop attach of exit %r ended refused or of unknown outcome after "
                "a later write of the position took its trading stop over, or the position "
                "went: that write and the position the venue holds decide what stands",
                intent.pine_id,
            )
        else:
            if current:
                # The venue carries this write: no stop of other owner levels
                # stands, and none this row took over.
                self._settle_bracket_handovers_logged(
                    int(_NETTING_LEG_ID), owner_levels, replacement_coid=own_coid)
            self._answer_trading_stop_write(attach)
        if current is not None and self.store_ctx is not None:
            self.store_ctx.log_event(
                'trading_stop_attached', client_order_id=own_coid,
                intent_key=intent.intent_key,
                payload={
                    'tp': float(tp_price) if tp_price is not None else None,
                    'sl': float(sl_price) if sl_price is not None else None,
                    'trailing': (float(trail_distance)
                                 if trail_distance is not None else None),
                },
            )
        core_qty = self._core_qty(qty, anchor)
        legs: list[ExchangeOrder] = []
        if tp_price is not None:
            legs.append(ExchangeOrder(
                id=f"bracket:{_NETTING_LEG_ID}:{attach_coid}:tp",
                symbol=intent.symbol,
                side=intent.side,
                order_type=OrderType.LIMIT,
                qty=core_qty,
                filled_qty=0.0,
                remaining_qty=core_qty,
                price=float(tp_price),
                stop_price=None,
                average_fill_price=None,
                status=OrderStatus.OPEN,
                timestamp=epoch_time(),
                fee=0.0,
                fee_currency='',
                reduce_only=True,
                client_order_id=envelope.client_order_id(KIND_EXIT_TP),
            ))
        legs.append(ExchangeOrder(
            id=f"bracket:{_NETTING_LEG_ID}:{attach_coid}:sl",
            symbol=intent.symbol,
            side=intent.side,
            order_type=OrderType.TRAILING_STOP,
            qty=core_qty,
            filled_qty=0.0,
            remaining_qty=core_qty,
            price=None,
            stop_price=float(sl_price) if sl_price is not None else None,
            average_fill_price=None,
            status=OrderStatus.OPEN,
            timestamp=epoch_time(),
            fee=0.0,
            fee_currency='',
            reduce_only=True,
            client_order_id=attach_coid,
        ))
        return legs

    @staticmethod
    def _trail_distance(
            market: InstrumentInfo, trail_offset: float | None,
    ) -> Decimal | None:
        """Convert a Pine trailing offset (ticks) to a venue price distance.

        Clamped to one tick from below: ``trailingStop`` treats the
        literal ``"0"`` as "clear the trailing stop", so a zero-tick
        offset (trail exactly from the water mark) maps to the tightest
        distance the venue can express instead of erasing the stop.
        """
        if trail_offset is None:
            return None
        tick = Decimal(market.tick_size_str)
        distance = Decimal(str(trail_offset)) * tick
        return distance if distance >= tick else tick

    async def _post_trading_stop(
            self, market: InstrumentInfo, *,
            tp_price: Decimal | None, sl_price: Decimal | None,
            trail_distance: Decimal | None,
            row_coid: str | None, protects: str | None = None,
            resend_of: int | None = None,
    ) -> bool:
        """Write the one-way position's trading-stop attributes verbatim.

        Full-replacement semantics: every field is sent on every call and
        ``None`` maps to the literal ``"0"`` (Bybit's clear marker), so a
        call with all three ``None`` wipes the bracket wholesale. Raw —
        the callers own the error classification (attach, clear and
        modify need different taxonomies).

        The write is recorded with the protection guard around the request
        (:meth:`_settle_trading_stop_write`), so its own echo is never judged
        as an external edit. A zero-position refusal proves the position bare
        (:meth:`_venue_proved_bare`).

        The run may see the position go while the write is out: the venue
        may hold the next position by the answer, whose state the answer
        says nothing of. Any refusal then raises
        :class:`~pynecore_bybit.exceptions.BybitGonePositionWriteError` and
        proves nothing; a write the venue took leaves what the position
        carries unknown (:meth:`~_FailsafeMixin._trading_stop_outcome_unknown`)
        instead of landed, and a refusal leaves the owner layer to the next
        position's writes. A later exit write of the position may take its
        trading stop over while the write is out
        (:meth:`~_FailsafeMixin._owner_write_holds`): the venue may then apply
        the two in either order, so a write it took, or found "not modified",
        leaves what the position carries unknown as well, a zero-position
        refusal raises :class:`~pynecore_bybit.exceptions.BybitGonePositionWriteError`
        without proving anything of the position the later write found, and
        any other refusal raises
        :class:`~pynecore_bybit.exceptions.BybitOvertakenTradingStopRefusalError`:
        the later write decides whether the position is protected. A
        server-side or transport failure raises
        :class:`~pynecore_bybit.exceptions.BybitTradingStopWriteUnknownError`,
        which tells whether the write still decides what the position
        carries.

        The position's trading stop also carries the native fail-safe stop of
        a parent whose partial bracket protects the same position: the write
        sends the merge of these levels with it
        (:meth:`~_FailsafeMixin._owner_trading_stop`), so neither writer
        removes the other's levels, and a clear leaves the fail-safe stop,
        whose guarded levels then persist on the run's entry row instead of
        the ownership row the clear releases. A fail-safe write of the
        position in progress finishes first
        (:meth:`~_FailsafeMixin._await_failsafe_writes`).

        :param row_coid: The ownership row the levels persist on.
        :param protects: The position side the stop protects (``None`` on
            a clear).
        :param resend_of: For a resend of an exit write of unknown outcome,
            that write's id (:attr:`~OwnerWrite.write`):
            nothing is sent once it no longer holds the owner layer after the
            wait for a fail-safe write.
        :return: Whether the venue took the write and it still decides what
            the position carries; ``False`` when the run saw that position go
            while the write was out, a later exit write took the trading stop
            over (a "not modified" answer included), or a resend was dropped.
        """
        idx = int(_NETTING_LEG_ID)
        key = trading_stop_key(idx)
        owner = (
            float(tp_price) if tp_price is not None else None,
            float(sl_price) if sl_price is not None else None,
            float(trail_distance) if trail_distance is not None else None,
        )
        def wire(level: Decimal | None) -> str | None:
            return format_decimal(level) if level is not None else None

        await self._await_failsafe_writes(idx)
        if resend_of is not None and not self._owner_write_holds(idx, resend_of):
            # A later exit write took the trading stop over, or the position
            # went, while the resend waited: it would send obsolete levels.
            return False
        update = self._owner_trading_stop(idx, market, owner, protects=protects,
                                          row_coid=row_coid)
        merged = update.merged
        levels = trading_stop_levels(*merged)
        write = self._expect_protection(key, levels, row_coid=update.row_coid,
                                        protects=protects)
        body = self._trading_stop_body(
            market, idx, merged, owner=owner,
            owner_wire=(wire(tp_price), wire(sl_price), wire(trail_distance)))
        refused = False
        try:
            # Signed anew after an expired timestamp only while no later exit
            # write took the trading stop over.
            with timestamp_retry_while(lambda: self._owner_write_holds(idx, update.write)):
                await self._call('/v5/position/trading-stop', method='post', body=body,
                                 auth=True)
        except BybitAPIError as e:
            # Read before the settlement: a zero-position refusal of the
            # position forgets its layers.
            holds = self._owner_write_holds(idx, update.write)
            settled = self._settle_trading_stop_write(key, levels, e, write=write,
                                                      decides=holds)
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                self._trading_stop_outcome_unknown(idx)
                raise self._trading_stop_write_unknown(e, idx, update, ret_code=e.ret_code) from e
            if e.ret_code == 34040:
                if not settled:
                    raise BybitGonePositionWriteError(
                        str(e), ret_code=e.ret_code, status_code=e.status_code) from e
                self._trading_stop_taken(idx, merged, key, owner, holds)
                if not holds:
                    # Taken before or after the later write: that write decides.
                    return False
            elif is_trading_stop_zero_position_reject(e):
                if not (settled and holds):
                    # The position the venue holds by now may have opened
                    # after the refusal: nothing of its trading stop is proven.
                    if settled:
                        self._trading_stop_outcome_unknown(idx)
                    raise BybitGonePositionWriteError(
                        str(e), ret_code=e.ret_code, status_code=e.status_code) from e
                # A flat position carries no trading stop, a handed-over one neither.
                self._venue_proved_bare(idx)
            elif not settled:
                raise BybitGonePositionWriteError(
                    str(e), ret_code=e.ret_code, status_code=e.status_code) from e
            else:
                refused = True
                self._owner_trading_stop_refused(idx, update)
                if not holds:
                    raise BybitOvertakenTradingStopRefusalError(
                        str(e), ret_code=e.ret_code, status_code=e.status_code) from e
            raise
        except VenueWritesQuarantinedError:
            refused = True
            self._settle_protection(key, None, write=write)
            self._owner_trading_stop_refused(idx, update)
            raise
        except BaseException as e:
            self._settle_protection(key, None, write=write)
            self._trading_stop_outcome_unknown(idx)
            if isinstance(e, BybitError):
                raise self._trading_stop_write_unknown(e, idx, update) from e
            raise
        finally:
            if not refused:
                self._owner_write_ended(idx, update.write)
        holds = self._owner_write_holds(idx, update.write)
        current = self._settle_trading_stop_write(key, levels, None, write=write) and holds
        self._trading_stop_taken(idx, merged, key, owner, current)
        return current

    def _trading_stop_write_unknown(
            self, error: BybitError, idx: int, update: 'OwnerWrite', *,
            ret_code: int | None = None,
    ) -> BybitTradingStopWriteUnknownError:
        """The error :meth:`_post_trading_stop` raises for a write of unknown outcome.

        Built once the guard settled the write: the write is superseded when
        it no longer holds the owner layer of position ``idx``
        (:meth:`~_FailsafeMixin._owner_write_holds`).
        """
        return BybitTradingStopWriteUnknownError(
            str(error), owner_write=update.write,
            superseded=not self._owner_write_holds(idx, update.write), ret_code=ret_code)

    def _settle_trading_stop_write(
            self, key: str, levels: ProtectionLevels,
            error: BybitAPIError | None, *, write: int, decides: bool = True,
    ) -> bool:
        """Settle one trading-stop write with the protection guard.

        A success or a "not modified" reject means the venue carries
        ``levels``; a vanished position is no longer guarded. Any other
        answered reject refused ``levels``; a server-side failure leaves the
        outcome unknown and keeps every level recorded so far acceptable. A
        landed clear leaves the run's position bare, still guarded while the
        run holds it (:meth:`~_FailsafeMixin._trading_stop_landed`).

        :param write: The id :meth:`_expect_protection` returned for the write.
        :param decides: Whether the write still holds the owner layer
            (:meth:`~_FailsafeMixin._owner_write_holds`): a zero-position
            refusal of a write a later one took over says nothing of the
            position that write found, which stays guarded.
        :return: Whether the write still belonged to the guarded position;
            ``False`` for a write of a position the run saw go while it was
            out (:meth:`_settle_protection`).
        """
        if error is None or error.ret_code == 34040:
            return self._settle_protection(key, levels, write=write)
        if error.ret_code in AMBIGUOUS_DISPOSITION_CODES:
            return self._settle_protection(key, None, write=write)
        current = self._settle_protection(key, None, rejected=levels, write=write)
        if current and decides and is_trading_stop_zero_position_reject(error):
            # A write of a position gone since says nothing of the next one's.
            self._forget_protection(key)
        return current

    async def _resolve_ambiguous_trading_stop(
            self, market: InstrumentInfo, *,
            tp_price: Decimal | None, sl_price: Decimal | None,
            trail_distance: Decimal | None,
            row_coid: str | None, protects: str | None, owner_write: int,
    ) -> bool | None:
        """Resolve an ambiguous trading-stop write: readback, retry, readback.

        ``True`` when the position's attributes verifiably show the
        intended values (the write landed, or the bounded retry landed
        it); ``False`` when the outcome stays unknown — the caller
        escalates to the defensive flatten.

        The write resolves only while it still decides what the position
        carries (:meth:`~_FailsafeMixin._owner_write_holds`), checked again
        after every venue read and before the resend leaves, and the resend's
        own write after the final read: once a later exit write took the
        owner layer over, or the position went, a resend would replace the
        stop the venue holds now with obsolete levels, and a defensive
        flatten would close a position the later write protects.

        :param owner_write: The id of the ambiguous exit write
            (:attr:`~BybitTradingStopWriteUnknownError.owner_write`).
        :return: As above; ``None`` when the write no longer decides what the
            position carries, its outcome left unknown.
        """
        idx = int(_NETTING_LEG_ID)
        attached = await self._trading_stop_attached(
            market, tp_price=tp_price, sl_price=sl_price, trail_distance=trail_distance)
        if not self._owner_write_holds(idx, owner_write):
            return None
        if attached:
            return True
        try:
            if not await self._post_trading_stop(
                    market, tp_price=tp_price, sl_price=sl_price,
                    trail_distance=trail_distance, row_coid=row_coid,
                    protects=protects, resend_of=owner_write):
                return None
        except (BybitGonePositionWriteError, BybitOvertakenTradingStopRefusalError):
            return None
        except BybitTradingStopWriteUnknownError as e:
            return None if e.superseded else False
        except BybitAPIError as e:
            if e.ret_code != 34040:
                return False
        except (BybitError, VenueWritesQuarantinedError):
            # A quarantine-refused retry leaves the FIRST write's outcome
            # unknown: report it unresolved, never as a request that did
            # not leave the client.
            return False
        # The retry the venue took holds the owner layer until the next await.
        retry = self._owner_layer_write(idx)
        attached = await self._trading_stop_attached(
            market, tp_price=tp_price, sl_price=sl_price,
            trail_distance=trail_distance)
        if not self._owner_write_holds(idx, retry):
            return None
        return attached

    async def _trading_stop_attached(
            self, market: InstrumentInfo, *,
            tp_price: Decimal | None, sl_price: Decimal | None,
            trail_distance: Decimal | None,
    ) -> bool:
        """Whether the one-way position row shows exactly what this write sends.

        The levels compared are the write's merge with a native fail-safe stop
        on the position (:meth:`~_FailsafeMixin._trading_stop_merged_with`).
        """
        idx = int(_NETTING_LEG_ID)
        owner: Triple = (
            float(tp_price) if tp_price is not None else None,
            float(sl_price) if sl_price is not None else None,
            float(trail_distance) if trail_distance is not None else None,
        )
        try:
            rows = await self._fetch_position_rows(market)
        except BybitError:
            return False
        for row in rows:
            try:
                if int(row.get('positionIdx') or 0) != idx:
                    continue
            except (TypeError, ValueError):
                continue
            return self._position_row_carries(row, idx, market, owner)
        return False

    def _position_row_carries(
            self, row: dict, idx: int, market: InstrumentInfo, owner: 'Triple',
    ) -> bool:
        """Whether position ``row`` shows the trading stop a write of ``owner`` sends.

        The levels compared are the write's merge with a native fail-safe stop
        on the position (:meth:`~_FailsafeMixin._trading_stop_merged_with`),
        on the tick grid.
        """
        tp_want, sl_want, trail_want = (
            round_price(level, market.tick_size_str) if level is not None else None
            for level in self._trading_stop_merged_with(idx, market, owner)
        )
        return (self._bracket_field_matches(row, 'takeProfit', tp_want)
                and self._bracket_field_matches(row, 'stopLoss', sl_want)
                and self._bracket_field_matches(row, 'trailingStop', trail_want))

    @staticmethod
    def _bracket_field_matches(
            row: dict, field: str, want: Decimal | None,
    ) -> bool:
        """Compare one position-row bracket attribute against the target."""
        raw = str(row.get(field) or '').strip()
        if want is None:
            return raw in ('', '0', '0.0', '0.00000000')
        try:
            return Decimal(raw) == want
        except InvalidOperation:
            return False

    def _release_netting_ownership(self, own_coid: str, *,
                                   stood_until_ms: int | None = None) -> None:
        """Release + close one netting bracket-ownership row (no-op storeless).

        :param stood_until_ms: When the venue stopped carrying its bracket
            (:data:`~pynecore_bybit.helpers.BRACKET_OWN_STOOD_UNTIL_EXTRA`),
            if earlier than the release.
        """
        if self.store_ctx is not None:
            update_bracket_ownership_state(
                self.store_ctx, coid=own_coid,
                new_state=BRACKET_OWN_STATE_RELEASED, close_row=True,
                extras_patch=(None if stood_until_ms is None
                              else {BRACKET_OWN_STOOD_UNTIL_EXTRA: stood_until_ms}),
            )

    def _restore_netting_ownership(
            self, coid: str, snapshot: 'OrderRow | None', *, keep_guard_record: bool = False,
    ) -> None:
        """Put one netting ownership row back to a pre-attach snapshot.

        ``None`` means the row did not exist before the attach, so it is
        released as a row whose bracket never stood
        (:data:`~pynecore_bybit.helpers.BRACKET_OWN_STOOD_UNTIL_EXTRA` ``0``):
        no fire is ever its own. Otherwise the snapshot's contents and its
        live / closed status come back (no-op storeless). Reopening a
        released row restarts its ``created_ts_ms``, so a live snapshot's row
        then keeps the time its bracket has stood since
        (:data:`~pynecore_bybit.helpers.BRACKET_OWN_STOOD_SINCE_EXTRA`): the
        venue carried that stop all along, and a fire from before the
        restore is still the row's. A released snapshot's row, closed again,
        keeps the lifetime its bracket stood in before the attach, start and
        end, as the venue carried nothing of it since.

        :param keep_guard_record: Keep the protection guard's record
            (:data:`~pynecore.core.broker.protection_guard.POSITION_PROTECTION_LEVELS_EXTRA`)
            as the row holds it now: another write of the row landed, or
            ended of unknown outcome, after the snapshot was read, and the
            guard journalled its whole state of the key with that answer.
        """
        if self.store_ctx is None:
            return
        if snapshot is None:
            update_bracket_ownership_state(
                self.store_ctx, coid=coid,
                new_state=BRACKET_OWN_STATE_RELEASED, close_row=True,
                extras_patch={BRACKET_OWN_STOOD_UNTIL_EXTRA: 0},
            )
            return
        extras = dict(snapshot.extras or {})
        current = self.store_ctx.get_order(coid)
        if keep_guard_record and current is not None:
            record = (current.extras or {}).get(POSITION_PROTECTION_LEVELS_EXTRA)
            if record is None:
                extras.pop(POSITION_PROTECTION_LEVELS_EXTRA, None)
            else:
                extras[POSITION_PROTECTION_LEVELS_EXTRA] = record
        if snapshot.closed_ts_ms is not None:
            extras[BRACKET_OWN_STOOD_SINCE_EXTRA] = bracket_stood_since_ms(snapshot)
            extras[BRACKET_OWN_STOOD_UNTIL_EXTRA] = bracket_stood_until_ms(snapshot)
        elif current is not None and current.closed_ts_ms is not None:
            extras[BRACKET_OWN_STOOD_SINCE_EXTRA] = bracket_stood_since_ms(snapshot)
        self.store_ctx.reopen_order(coid)
        self.store_ctx.upsert_order(
            coid,
            symbol=snapshot.symbol,
            side=snapshot.side,
            qty=snapshot.qty,
            state=snapshot.state,
            intent_key=snapshot.intent_key,
            pine_entry_id=snapshot.pine_entry_id,
            from_entry=snapshot.from_entry,
            extras=extras,
        )
        if snapshot.closed_ts_ms is not None:
            self.store_ctx.close_order(coid)

    def _bracket_handover_records(self) -> dict[str, dict]:
        """Every journalled trading-stop handover of the run, by superseded row lifetime.

        See :data:`~pynecore_bybit.helpers.BRACKET_HANDOVERS_EVENT`; empty
        without a journal.
        """
        if self.store_ctx is None:
            return {}
        return self.store_ctx.keyed_events_for_run_id(BRACKET_HANDOVERS_EVENT)

    def _open_bracket_handovers(
            self, superseded: 'Sequence[OrderRow]', replacement: 'OrderRow', owner: 'Triple',
            market: InstrumentInfo,
    ) -> None:
        """Journal, before the replacement's write leaves, that the superseded stops may stand.

        One pending handover per superseded row lifetime
        (:func:`~pynecore_bybit.helpers.bracket_lifetime_key`), naming the
        replacement row's lifetime, the owner levels the superseded row's
        writer sent (:meth:`_sent_owner_levels`) and the ones the
        replacement's write sends, in the transaction that releases the rows
        and persists the replacement (:meth:`_stale_bracket_handovers` purged
        with them). Without a superseded row the handover journal is not
        touched.
        """
        if self.store_ctx is None or not superseded:
            return
        stale = self._stale_bracket_handovers(self._bracket_handover_records())
        self.store_ctx.replace_keyed_events(
            BRACKET_HANDOVERS_EVENT,
            {bracket_lifetime_key(row): {
                'idx': int(_NETTING_LEG_ID), 'replacement': replacement.client_order_id,
                'replacement_since': bracket_stood_since_ms(replacement),
                'superseded': list(self._sent_owner_levels(row, market)),
                'levels': list(owner), 'until_ms': None,
            } for row in superseded},
            removed=stale,
        )

    @staticmethod
    def _stale_bracket_handovers(records: dict[str, dict]) -> list[str]:
        """The keys of the handovers settled longer ago than :data:`_HANDOVER_RECORD_RETENTION_MS`."""
        now_ms = int(epoch_time() * 1000)
        return [
            key for key, record in records.items()
            if isinstance(until := record.get('until_ms'), int)
            and until < now_ms - _HANDOVER_RECORD_RETENTION_MS
        ]

    def _sent_owner_levels(self, row: 'OrderRow', market: InstrumentInfo) -> 'Triple':
        """The owner levels the writer of netting ownership ``row`` sent (:meth:`_row_trading_stop`)."""
        tp, sl, trail = self._row_trading_stop(row, market)
        return (float(tp) if tp is not None else None, float(sl) if sl is not None else None,
                float(trail) if trail is not None else None)

    def _row_trading_stop(
            self, row: 'OrderRow', market: InstrumentInfo,
    ) -> tuple[Decimal | None, Decimal | None, Decimal | None]:
        """The take-profit, stop-loss and trailing distance the writer of netting ownership ``row`` sent.

        Converted the way :meth:`_execute_exit_trading_stop` sends them: the
        take-profit and stop-loss on the tick grid, the trailing offset as a
        venue distance (:meth:`_trail_distance`).
        """
        extras = row.extras or {}

        def level(name: str) -> Decimal | None:
            value = extras.get(name)
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                return None
            return round_price(float(value), market.tick_size_str)

        offset = extras.get(EXTRAS_KEY_BRACKET_OWN_TRAIL_OFFSET)
        trail = (self._trail_distance(market, float(offset))
                 if isinstance(offset, (int, float)) and not isinstance(offset, bool) else None)
        return level(EXTRAS_KEY_BRACKET_OWN_TP), level(EXTRAS_KEY_BRACKET_OWN_SL), trail

    def _restore_bracket_handovers(
            self, superseded: 'Sequence[OrderRow]', replacement_coid: str,
    ) -> 'list[tuple[OrderRow, int | None]]':
        """Take back the handovers :meth:`_open_bracket_handovers` journalled: the write never took effect.

        Read again from the journal, only the handovers still naming the
        replacement row go. A pending one leaves its superseded row to be
        live again, in the lifetime it had: the venue still carries its stop.
        One something settled while the request was out (a proof that the
        position is bare, :meth:`_venue_proved_bare`, the zero-position
        reject included) leaves its row to stand until the handover's
        ``until_ms``, the moment the venue was proven to no longer carry its
        levels: the venue carried that stop until then, not only until the
        write left. Without a superseded row the handover journal is not
        touched.

        :return: Each superseded row whose handover it took back, with the
            time its stop is proven gone (``None`` while it still stands).
        """
        if self.store_ctx is None or not superseded:
            return []
        records = self._bracket_handover_records()
        taken: list[tuple[OrderRow, int | None]] = []
        for row in superseded:
            record = records.get(bracket_lifetime_key(row)) or {}
            if record.get('replacement') != replacement_coid:
                continue
            until = record.get('until_ms')
            settled = isinstance(until, int) and not isinstance(until, bool)
            taken.append((row, until if settled else None))
        if taken:
            self.store_ctx.replace_keyed_events(
                BRACKET_HANDOVERS_EVENT, {},
                removed=[bracket_lifetime_key(row) for row, _until in taken],
            )
        return taken

    def _open_netting_attach(self, coid: str) -> int:
        """Register a trading-stop attach of the netting ownership row ``coid`` as out.

        :return: The attach's id, increasing in the order the attaches left.
        """
        self._netting_attach_seq += 1
        self._netting_attaches_out.setdefault(coid, set()).add(self._netting_attach_seq)
        return self._netting_attach_seq

    def _end_netting_attach(
            self, coid: str, attempt: int, put_back: 'Callable[[bool], None] | None',
    ) -> 'Callable[[], None] | None':
        """End the attach ``attempt`` of ``coid``'s ownership row; the put-back to run now.

        Attaches of the row out at once (identical re-drives of one dispatch,
        or a modify) settle together, once none of them is out: one still out
        may land, and the venue then carries its stop with the rows it wrote.
        What stands then is the newest attach (by the order they left) that
        landed or whose outcome stays unknown: the attaches refused after it
        put back the rows of the earliest of them, the state that attach left
        (or the state before them all, when none may have landed). An attach
        refused before it leaves its rows to it. An attach already ended is a
        no-op.

        :param put_back: Restores the rows as they were before this attach,
            in the caller's journal transaction; ``None`` when it landed or
            its outcome is unknown. Its argument tells whether an attach of
            the row out at once landed or ended of unknown outcome: the
            protection guard's record of that write, journalled after the
            rows were read, then stays on them.
        :return: The put-back to run now, in one journal transaction; ``None``
            when nothing is put back. It may be another attach's, so the
            caller runs it whether its own attach was refused or not.
        """
        out = self._netting_attaches_out.get(coid)
        if out is None or attempt not in out:
            return None
        out.discard(attempt)
        landed = self._netting_attach_landed.get(coid, 0)
        held = self._netting_attach_rollbacks.get(coid)
        if put_back is None:
            if attempt > landed:
                self._netting_attach_landed[coid] = attempt
                if held is not None and held[0] < attempt:
                    del self._netting_attach_rollbacks[coid]
        elif attempt > landed and (held is None or attempt < held[0]):
            self._netting_attach_rollbacks[coid] = (attempt, put_back)
        if out:
            return None
        del self._netting_attaches_out[coid]
        peer_landed = self._netting_attach_landed.pop(coid, 0) > 0
        held = self._netting_attach_rollbacks.pop(coid, None)
        if held is None:
            return None
        rollback = held[1]
        return lambda: rollback(peer_landed)

    def _netting_put_back_receiver(self, coid: str) -> str | None:
        """The attach a put-back deferred to ``coid``'s attach waits for (:attr:`~_BybitBase._netting_deferred_put_backs`).

        ``coid`` itself while an attach of its row is out: refused, its
        put-back runs the deferred ones. Once none is out, its put-back (if
        it was refused) waits for the attach its own row's pending handover
        names, and so on along the chain. Without such an attach, ``coid``'s
        write landed or its outcome is unknown, and nothing is put back: the
        deferred put-back is dropped rather than kept for no one.

        :return: The ownership row coid to defer to; ``None`` to drop it.
        """
        seen: set[str] = set()
        while coid not in self._netting_attaches_out:
            if coid in seen or self.store_ctx is None:
                return None
            seen.add(coid)
            row = self.store_ctx.get_order(coid)
            handover = (self._bracket_handover_records().get(bracket_lifetime_key(row))
                        if row is not None else None)
            if (handover is None or handover.get('until_ms') is not None
                    or handover.get('replacement') == coid):
                return None
            coid = str(handover.get('replacement'))
        return coid

    def _later_trading_stop_write_landed(
            self, opened: tuple[int, int] | None, owner: 'OrderRow | None',
    ) -> bool:
        """Whether the venue answered a write of ``owner``'s bracket that left after the write ``opened``.

        Read from the position's journalled writes
        (:data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`). Such a
        write (an identical re-drive of the same dispatch) is what the venue
        carries, whatever became of ``opened``. A write left later when it
        was sent in a later millisecond, or in the same one under a higher
        id (ids grow in the order the writes are journalled). An answered
        write joined into an earlier entry counts by its ``last_sent_ms``;
        one sent in the millisecond of ``opened`` but after it never joins
        an entry from before ``opened``, which lies between the two while it
        is out, so such an entry sorts after ``opened`` itself.
        """
        if self.store_ctx is None or opened is None or owner is None:
            return False
        idx, write_id = opened
        writes = trading_stop_writes(self._trading_stop_write_records().get(str(idx)))
        mine = next((write for write in writes if write.write_id == write_id), None)
        if mine is None:
            return False
        key = bracket_lifetime_key(owner)
        return any(write.write_id != write_id and write.answered_ms is not None
                   and key in write.owners
                   and (write.last_sent_ms > mine.sent_ms
                        or (write.sent_ms, write.write_id) > (mine.sent_ms, write_id))
                   for write in writes)

    def _settle_bracket_handovers(
            self, idx: int, carried: 'Triple | None', *, until_ms: int | None = None,
            replacement: 'OrderRow | None' = None,
    ) -> None:
        """End the pending handovers of position ``idx`` whose superseded levels the venue no longer carries.

        A trading-stop write the venue took replaces the position's whole
        trading stop, the owner levels it was merged with (``carried``)
        winning their fields: a handover ends unless those are the levels the
        superseded row's writer sent, which the venue then still carries (a
        fail-safe write merged before the replacement took over the owner
        layer, or an older write of the superseded stop landing late). A
        handover to the row whose own write it was (``replacement``) ends
        whatever its levels: what stands is that write. A flat position
        (``carried`` ``None``) carries no trading stop at all, and ends every
        handover. The venue may have taken the write at any time up to its
        answer, so a handover ends now (local clock) by default.

        :param until_ms: When the venue was known to no longer carry the
            levels, if earlier than now.
        :param replacement: The row whose write ``carried`` was.
        """
        if self.store_ctx is None:
            return
        end_ms = int(epoch_time() * 1000) if until_ms is None else until_ms
        own = (None if replacement is None
               else (replacement.client_order_id, bracket_stood_since_ms(replacement)))
        records = self._bracket_handover_records()
        settled = {
            key: {**record, 'until_ms': end_ms}
            for key, record in records.items()
            if record.get('idx') == idx and record.get('until_ms') is None
            and (carried is None
                 or (record.get('replacement'), record.get('replacement_since')) == own
                 or ((superseded := _handover_levels(record, 'superseded')) is not None
                     and superseded != carried))
        }
        if not settled:
            return
        with self._journal_transaction():
            self.store_ctx.replace_keyed_events(BRACKET_HANDOVERS_EVENT, settled,
                                                removed=self._stale_bracket_handovers(records))

    def _settle_bracket_handovers_logged(
            self, idx: int, carried: 'Triple | None', *, replacement_coid: str | None = None,
            until_ms: int | None = None,
    ) -> None:
        """:meth:`_settle_bracket_handovers` for a venue outcome that stands whatever the journal does.

        A write the venue took, or a position the venue proved flat, is the
        outcome the caller acts on: a failed journal read or write is logged
        and leaves the handovers pending, which a later landed write, a flat
        position or a venue view settles.

        :param replacement_coid: The live ownership row whose write ``carried`` was.
        :param until_ms: When the venue was known to no longer carry the
            levels, if earlier than now.
        """
        try:
            replacement = (self.store_ctx.get_order(replacement_coid)
                           if self.store_ctx is not None and replacement_coid is not None
                           else None)
            self._settle_bracket_handovers(idx, carried, until_ms=until_ms,
                                           replacement=replacement)
        except sqlite3.Error as exc:
            logger.error(
                "Bybit trading-stop handovers of position %s could not be settled (%s); "
                "they stay pending until a later write or view settles them", idx, exc,
            )

    def _venue_proved_bare(self, idx: int) -> None:
        """Record that the venue proved position ``idx`` carries no trading stop now.

        A flat position (a zero-position reject, a flat view, the flat sweep),
        a one-way position that flipped side, and a "not modified" answer to a
        clear each prove it: the venue takes a position's trading stop off
        with the position. That ends every pending handover of the position
        (:meth:`_settle_bracket_handovers_logged`), and the position's write
        history (:data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`)
        gets an answered entry putting no field on it, sent and answered now:
        the venue carried none of the run's fields by now plus
        :data:`~pynecore_bybit.helpers.VENUE_CLOCK_LEAD_MAX_MS` (venue clock),
        whatever an earlier write of unknown outcome did. A position without
        a history gets none, and neither does one whose newest entry already
        put no field on it and was answered: nothing new is proven. The
        handovers end at the instant that entry records, so a superseded row
        released at a handover's end finds the proof among the writes sent by
        then. A failed journal read or write is logged.
        """
        now_ms = int(epoch_time() * 1000)
        self._settle_bracket_handovers_logged(idx, None, until_ms=now_ms)
        if self.store_ctx is None:
            return
        key = str(idx)
        try:
            writes = trading_stop_writes(self._trading_stop_write_records().get(key))
            if not writes or (writes[-1].answered_ms is not None
                              and not any(writes[-1].fields) and not writes[-1].owners):
                return
            write_id = max(write.write_id for write in writes) + 1
            writes = _writes_still_needed(writes, now_ms)
            writes.append(TradingStopWrite(write_id, now_ms, now_ms, (False, False, False),
                                           now_ms, ()))
            with self._journal_transaction():
                self.store_ctx.replace_keyed_events(TRADING_STOP_WRITES_EVENT, {key: {
                    'idx': idx, 'writes': [write.as_list() for write in writes]}})
        except sqlite3.Error as exc:
            logger.error(
                "Bybit trading-stop history of position %s could not record the bare "
                "position (%s)", idx, exc,
            )

    def _trading_stop_write_records(self) -> dict[str, dict]:
        """Every position's journalled record of trading-stop writes, by ``positionIdx`` as text.

        See :data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`; empty
        without a journal.
        """
        if self.store_ctx is None:
            return {}
        return self.store_ctx.keyed_events_for_run_id(TRADING_STOP_WRITES_EVENT)

    def _open_trading_stop_write(
            self, idx: int, fields: tuple[bool, bool, bool], owners: 'Sequence[OrderRow]',
            prior: TradingStopPrior | None = None,
    ) -> tuple[int, int] | None:
        """Journal, before a trading-stop write of position ``idx`` leaves, that it left.

        The position's record (see
        :data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`) gets an
        entry with the fields the write puts on the position, the lifetimes
        of the ownership rows whose bracket it attaches (``owners``) and what
        the position carried for the run's exits right before it (``prior``,
        :meth:`_trading_stop_prior_state`), its answer unknown, under an id
        no other write of the record has. On a hedge leg the core sends the
        leg's levels merged over every exit owning it, so the entry also
        keeps the fields each owner's own row declares. Every owner's
        quantity is kept as its row holds it now. The
        entries no fire the run can still be asked about may have stood on
        are left out (:func:`_writes_still_needed`).

        A failed journal read or write is logged and the write leaves all
        the same, as it did before the journal held writes: the history then
        misses it, and the rows it attaches count as written before the
        journal (:func:`~pynecore_bybit.events._legacy_write`).

        :return: ``(idx, write id)``, for :meth:`_answer_trading_stop_write`
            and :meth:`_drop_trading_stop_write`; ``None`` without a journal
            entry.
        """
        if self.store_ctx is None:
            return None
        now_ms = int(epoch_time() * 1000)
        key = str(idx)
        try:
            writes = trading_stop_writes(self._trading_stop_write_records().get(key))
            write_id = max((write.write_id for write in writes), default=0) + 1
            writes = _writes_still_needed(writes, now_ms)
            writes.append(TradingStopWrite(
                write_id, now_ms, None, fields, now_ms,
                tuple(bracket_lifetime_key(row) for row in owners), prior,
                () if idx == int(_NETTING_LEG_ID)
                else tuple((bracket_lifetime_key(row), self._row_declared_fields(row))
                           for row in owners),
                tuple((bracket_lifetime_key(row), float(row.qty), bracket_wire_qty(row))
                      for row in owners)))
            with self._journal_transaction():
                self.store_ctx.replace_keyed_events(TRADING_STOP_WRITES_EVENT, {key: {
                    'idx': idx, 'writes': [write.as_list() for write in writes]}})
        except sqlite3.Error as exc:
            logger.error(
                "Bybit trading-stop write of position %s could not be journalled (%s); "
                "it is sent all the same", idx, exc,
            )
            return None
        return idx, write_id

    def _row_declared_fields(self, row: 'OrderRow') -> tuple[bool, bool, bool]:
        """Whether an ownership row's own levels declare the take profit, stop loss and trailing stop."""
        return (self._row_owns_fired_field(row, LegType.TAKE_PROFIT),
                self._row_owns_fired_field(row, LegType.STOP_LOSS),
                self._row_owns_fired_field(row, LegType.TRAILING_STOP))

    def _trading_stop_prior_state(
            self, idx: int, rewritten: 'Sequence[OrderRow]' = (),
    ) -> TradingStopPrior | None:
        """What position ``idx`` carries for the run's exits before the write about to leave.

        Read from the protection guard's record of the position's trading
        stop (:data:`~pynecore.core.broker.protection_guard.POSITION_PROTECTION_LEVELS_EXTRA`
        on the live row it persists on), before the guard records the new
        write (:meth:`_post_trading_stop`, :meth:`~_PositionsMixin.amend_bracket`
        record it after this call): every trading-stop write of the position
        moves the record onto the row it persists its levels on (on the
        one-way position the writing exit's ownership row, or one of the
        run's entry rows when it leaves no exit levels; on a hedge leg one of
        the run's entry rows, :meth:`~_ProtectionMixin._trading_stop_write_owner`),
        and the venue answering it marks the write landed.
        Known only while the newest write of the record landed (its
        ``confirmed`` one, with no write of unknown outcome after it): that
        write is what the position carries. Its exits' own levels are the
        owner layer's (:meth:`~_FailsafeMixin._owner_layer_levels`), read
        before the new write records its own. The venue answered it no later
        than the record's last change (``written_at``).

        Each holder is credited with the fields its own levels declared, never
        with a field of the merged write only another exit asked for. A hedge
        leg's exit the write about to leave writes again (``rewritten``: the
        core persisted its new levels before this call) declared what its
        last journalled write of the leg recorded; without one, the fields of
        the merged write no other holder declares.

        :return: ``None`` without a journal, without such a record (a flat or
            flipped position the guard forgot), while its newest write's
            outcome is unknown, or when the run's trading stops predate the
            owner layer.
        """
        if self.store_ctx is None:
            return None
        owner = self._owner_layer_levels(idx)
        if owner is None:
            return None
        key = trading_stop_key(idx)
        for row in self.store_ctx.iter_live_orders():
            record = (row.extras or {}).get(POSITION_PROTECTION_LEVELS_EXTRA)
            if isinstance(record, dict) and record.get('key') == key:
                break
        else:
            return None
        gens = [item[0] for item in record.get('writes') or ()
                if isinstance(item, list) and item and isinstance(item[0], int)]
        confirmed = record.get('confirmed')
        if record.get('unresolved') or not gens or confirmed != max(gens):
            return None
        written_at = record.get('written_at')
        at_ms = (int(written_at * 1000) + 1
                 if isinstance(written_at, (int, float)) and not isinstance(written_at, bool)
                 and written_at > 0 else 0)
        fields = (owner[0] is not None, owner[1] is not None, owner[2] is not None)
        if idx == int(_NETTING_LEG_ID):
            holders = (((bracket_lifetime_key(row), fields),) if row.state == STATE_BRACKET_OWN
                       and str((row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_LEG_ID)) == str(idx)
                       else ())
            return TradingStopPrior(holders, fields, at_ms)
        again = {row.client_order_id for row in rewritten}
        standing = [live for live in iter_active_bracket_ownerships(self.store_ctx)
                    if str((live.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_LEG_ID)) == str(idx)
                    and bracket_stood_since_ms(live) < at_ms]
        kept = {bracket_lifetime_key(live): self._row_declared_fields(live)
                for live in standing if live.client_order_id not in again}
        last: dict[str, tuple[bool, bool, bool]] = {}
        for write in trading_stop_writes(self._trading_stop_write_records().get(str(idx))):
            for holder in write.owners:
                last[holder] = write.owner_fields(holder)
        exclusive = tuple(fields[position] and not any(declared[position]
                                                       for declared in kept.values())
                          for position in range(3))
        holders = tuple(
            (key, kept[key] if key in kept else last.get(key, exclusive))
            for key in (bracket_lifetime_key(live) for live in standing))
        return TradingStopPrior(
            tuple((key, (declared[0] and fields[0], declared[1] and fields[1],
                         declared[2] and fields[2])) for key, declared in holders),
            fields, at_ms)

    def _answer_trading_stop_write(self, opened: tuple[int, int] | None) -> None:
        """Journal that the venue answered the write :meth:`_open_trading_stop_write` journalled as taken.

        An answered write putting the same fields on for the same rows as the
        answered write right before it joins that one's entry. The write
        stands whatever the journal does: a failed journal write is logged
        and leaves the answer unknown, so fires are judged as if the venue
        may not have taken it yet.
        """
        self._rewrite_trading_stop_write(opened, answered_ms=int(epoch_time() * 1000))

    def _drop_trading_stop_write(self, opened: tuple[int, int] | None) -> None:
        """Take the write :meth:`_open_trading_stop_write` journalled out again: it never took effect."""
        self._rewrite_trading_stop_write(opened, answered_ms=None)

    def _rewrite_trading_stop_write(
            self, opened: tuple[int, int] | None, *, answered_ms: int | None,
    ) -> None:
        """Answer (``answered_ms``) or drop (``None``) the write ``opened`` names.

        A failed journal read or write is logged: the venue outcome stands,
        an entry left unanswered keeps the fires of its write's band
        ambiguous where it changed the fired field, and one left after a
        write that never took effect only widens that band.
        """
        if self.store_ctx is None or opened is None:
            return
        idx, write_id = opened
        try:
            key = str(idx)
            record = self._trading_stop_write_records().get(key)
            writes = trading_stop_writes(record)
            if record is None or all(write.write_id != write_id for write in writes):
                return
            kept: list[TradingStopWrite] = []
            for write in writes:
                if write.write_id != write_id:
                    kept.append(write)
                    continue
                if answered_ms is None:
                    continue
                write = write._replace(answered_ms=answered_ms)
                before = kept[-1] if kept else None
                if (before is not None and before.answered_ms is not None
                        and (before.fields, before.owners, before.declared, before.sizes)
                        == (write.fields, write.owners, write.declared, write.sizes)):
                    kept[-1] = before._replace(
                        answered_ms=min(before.answered_ms, answered_ms),
                        last_sent_ms=max(before.last_sent_ms, write.last_sent_ms))
                else:
                    kept.append(write)
            with self._journal_transaction():
                self.store_ctx.replace_keyed_events(TRADING_STOP_WRITES_EVENT, {key: {
                    **record, 'writes': [write.as_list() for write in kept]}})
        except sqlite3.Error as exc:
            logger.error(
                "Bybit trading-stop write %s of position %s could not be %s in the journal (%s)",
                write_id, idx, 'answered' if answered_ms is not None else 'withdrawn', exc,
            )

    def _settle_bracket_handovers_by_view(
            self, idx: int, row: dict, gone: bool, market: InstrumentInfo,
            read_started_at: float | None, read_started_mono: float | None,
    ) -> None:
        """Settle the pending handovers of position ``idx`` a venue view proves ended.

        A position that closed or flipped carries no trading stop (``gone``,
        :meth:`_venue_proved_bare`), and a view showing the levels a pending replacement's write sends
        (:meth:`_position_row_carries`), not those of the row it superseded,
        shows that write landed: either
        way none of the superseded stops stands
        (:meth:`_settle_bracket_handovers`). A snapshot showing the superseded
        stop once the replacements' writes can no longer land gives the
        position back to its exit (:meth:`_reconcile_handover_owner`). A view
        showing anything else proves nothing: the write may not have landed,
        and the old stop may still stand. The caller passes only views that postdate
        the bot's own writes of the position. A failed journal write is
        logged (:meth:`_settle_bracket_handovers_logged`).

        :param gone: Whether the view shows the position flat, or on the other
            side than the stop protects.
        :param read_started_at: Wall-clock start of a REST snapshot read;
            ``None`` for a push.
        :param read_started_mono: Monotonic-clock start of that read; ``None``
            for a push, or a read that took none (no stop is given back then).
        """
        pending = [
            record for record in self._bracket_handover_records().values()
            if record.get('idx') == idx and record.get('until_ms') is None
        ]
        if gone:
            self._venue_proved_bare(idx)
            return
        if not pending:
            return
        for record in pending:
            levels = _handover_levels(record, 'levels')
            superseded = _handover_levels(record, 'superseded')
            if (levels is not None and superseded is not None
                    and self._position_row_carries(row, idx, market, levels)
                    and not self._position_row_carries(row, idx, market, superseded)):
                self._settle_bracket_handovers_logged(idx, levels)
                return
        if read_started_at is not None and read_started_mono is not None:
            try:
                self._reconcile_handover_owner(idx, row, market, read_started_at,
                                               read_started_mono)
            except sqlite3.Error as exc:
                logger.error(
                    "Bybit trading-stop handovers of position %s could not be reconciled with "
                    "a position snapshot (%s); they stay pending until a later write or view "
                    "settles them", idx, exc,
                )

    def _reconcile_handover_owner(
            self, idx: int, row: dict, market: InstrumentInfo, read_started_at: float,
            read_started_mono: float,
    ) -> None:
        """Give position ``idx``'s trading stop back to the exit whose stop a snapshot shows standing over its pending replacements.

        A replacement's write of unknown outcome leaves its handover pending
        and its rows as the write left them, and the owner layer asking for
        its levels: the write may have landed. A restart makes every write it
        cut short such a write, and loses the put-backs a refused write
        deferred to it (:attr:`~_BybitBase._netting_deferred_put_backs`). A
        position snapshot decides what stands now, though not what stood
        before it: read once none of the run's unanswered writes of the
        position can still reach the venue
        (:data:`~pynecore_bybit.helpers.VENUE_CLOCK_LEAD_MAX_MS` plus
        :data:`~pynecore_bybit.helpers.VENUE_CLOCK_TRAIL_MAX_MS` after the
        last moment one of them can have been signed: its last send, the
        settlement of this process's last write of the position, and for a
        write of an earlier process this process's start; by the wall clock
        and by the monotonic clock alike, since a step of the wall clock
        makes no time pass), with no write of the position out and none
        answered for a replacement, it shows none of the levels a pending
        replacement's write sends, and the levels the rows the handovers took
        over from outside them (the oldest of each chain) stood with: their
        stop stands now and no replacement's does. In one journal
        transaction that re-reads every row, from the snapshot on:

        - each live replacement row is released: its stop may have stood
          until now, and its writes stay in the position's history;
        - each oldest row's exit owns the position again, with a live row of
          a new lifetime (the released one stays, a row of this process
          rewritten under the same id kept by its writes and handover), and
          without the protection guard's record when an earlier process
          released it;
        - every pending handover of the position ends now;
        - the owner layer asks for the levels that stand
          (:meth:`~_FailsafeMixin._put_back_owner_layer`).

        Nothing changes while an attach of this process is out or has a
        put-back deferred, or when a row is no longer as its handover left
        it.

        :param read_started_at: Wall-clock start of the snapshot read.
        :param read_started_mono: Monotonic-clock start of the same read, taken
            beside it: the wall clock may step while the read is out.
        """
        if self.store_ctx is None or self._netting_attaches_out or self._netting_deferred_put_backs:
            return
        store = self.store_ctx
        stop_key = trading_stop_key(idx)
        settled_write = self._protection_writes.get(stop_key)
        if settled_write is not None and settled_write[0] > 0:
            # A write of the position still out may land after the snapshot.
            return
        read_ms = int(read_started_at * 1000)
        settled_ms = int(settled_write[1] * 1000) if settled_write is not None else 0
        settled_mono = self._protection_writes_mono.get(stop_key)
        bound_ms = VENUE_CLOCK_LEAD_MAX_MS + VENUE_CLOCK_TRAIL_MAX_MS

        def passed_since(mono_s: float | None) -> bool:
            # Whether the bound passed from ``mono_s`` to the read, by the
            # monotonic clock (to within its rounding against the wall
            # clock's milliseconds).
            return mono_s is not None and (read_started_mono - mono_s) * 1000 >= bound_ms - 1

        def lifetime_row(coid: str, lifetime: str) -> 'tuple[OrderRow, bool] | None':
            # The row of ``lifetime``, and whether this process holds it.
            row_here = store.get_order(coid)
            if row_here is not None:
                return (row_here, True) if bracket_lifetime_key(row_here) == lifetime else None
            earlier = store.get_order_for_run_id(coid)
            if (earlier is None or earlier.closed_ts_ms is None
                    or bracket_lifetime_key(earlier) != lifetime):
                return None
            return earlier, False

        def reconcile() -> 'Triple | None':
            pending = {key: record for key, record in self._bracket_handover_records().items()
                       if record.get('idx') == idx and record.get('until_ms') is None}
            if not pending:
                return None
            replacements: dict[str, tuple[OrderRow, bool]] = {}
            for record in pending.values():
                levels = _handover_levels(record, 'levels')
                if levels is None or self._position_row_carries(row, idx, market, levels):
                    return None
                coid = str(record.get('replacement'))
                lifetime = f"{coid}@{record.get('replacement_since')}"
                found = lifetime_row(coid, lifetime)
                if found is None:
                    return None
                replacements[lifetime] = found
            oldest: list[tuple[OrderRow, bool]] = []
            stood: set[Triple] = set()
            for key, record in pending.items():
                if key in replacements:
                    continue
                superseded = _handover_levels(record, 'superseded')
                found = lifetime_row(key.rpartition('@')[0], key)
                if superseded is None or found is None or found[0].closed_ts_ms is None:
                    return None
                oldest.append(found)
                stood.add(superseded)
            if len(stood) != 1:
                return None
            base = next(iter(stood))
            if not self._position_row_carries(row, idx, market, base):
                return None
            for write in trading_stop_writes(self._trading_stop_write_records().get(str(idx))):
                if write.answered_ms is not None:
                    if set(write.owners) & replacements.keys():
                        return None
                    continue
                earlier = write.sent_ms < self._process_started_ms
                signed_by = max(write.last_sent_ms, settled_ms,
                                self._process_started_ms if earlier else 0)
                if (read_ms < signed_by + bound_ms or not passed_since(
                        self._process_started_mono if earlier else settled_mono)):
                    return None
            now_ms = int(epoch_time() * 1000)
            for replaced, here in replacements.values():
                if here and replaced.closed_ts_ms is None:
                    self._release_netting_ownership(replaced.client_order_id)
            for released, here in oldest:
                # A row of this process keeps its record of the guard; a row
                # of an earlier process's exit starts without one.
                extras = {name: value for name, value in (released.extras or {}).items()
                          if name not in (BRACKET_OWN_STOOD_SINCE_EXTRA,
                                          BRACKET_OWN_STOOD_UNTIL_EXTRA,
                                          POSITION_PROTECTION_LEVELS_EXTRA)}
                extras[EXTRAS_KEY_BRACKET_OWN_STATE] = BRACKET_OWN_STATE_ACTIVE
                self._restore_netting_ownership(
                    released.client_order_id,
                    replace(released, created_ts_ms=now_ms, closed_ts_ms=None, extras=extras),
                    keep_guard_record=here)
            store.replace_keyed_events(
                BRACKET_HANDOVERS_EVENT,
                {key: {**record, 'until_ms': now_ms} for key, record in pending.items()})
            return base

        owner = self._put_back_owner_layer(idx, reconcile)
        if owner is not None:
            logger.warning(
                "Bybit trading-stop of position %s given back to the exit whose stop a position "
                "snapshot shows standing: none of its pending replacements' writes stands", idx,
            )

    def _owned_netting_stop_rows(self, pine_id: str, from_entry: str | None) -> list:
        """Active netting (leg id '0') ownership rows of one exit intent."""
        if self.store_ctx is None:
            return []
        return [
            row for row in iter_active_bracket_ownerships(
                self.store_ctx, from_entry=from_entry)
            if (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_LEG_ID)
            == _NETTING_LEG_ID
            and row.pine_entry_id == pine_id
        ]

    async def _clear_position_trading_stop(
            self, market: InstrumentInfo, *, context_coid: str,
            row_coid: str | None,
    ) -> bool:
        """Clear the one-way position's trading stop (benign-tolerant).

        An already-clear bracket ("not modified") and a vanished position
        are both no-ops; a server-side / transport ambiguity parks as
        disposition-unknown keyed on the ownership row's coid so the
        cancel-tentative machine retries the clear.

        :return: Whether the venue took the clear; ``False`` on a benign
            no-op, which changed nothing on the position.
        :raises BybitGonePositionWriteError: The position the clear addressed
            went while it was out, as the caller has to tell from a
            vanished position the clear proves bare.
        :raises BybitTradingStopWriteUnknownError: The clear's outcome is
            unknown and a later write of the position took its trading stop
            over, or the position went: nothing is left to retry.
        """
        try:
            await self._post_trading_stop(
                market, tp_price=None, sl_price=None, trail_distance=None,
                row_coid=row_coid,
            )
        except BybitGonePositionWriteError:
            raise
        except BybitTradingStopWriteUnknownError as e:
            if e.superseded:
                raise
            raise OrderDispositionUnknownError(
                f"Bybit trading-stop clear server-side failure for "
                f"{context_coid} (retCode={e.ret_code}); disposition unknown"
                if e.ret_code is not None
                else f"Bybit trading-stop clear transport failure for "
                     f"{context_coid}; disposition unknown",
                client_order_id=context_coid, cause=e.__cause__ or e,
            ) from e
        except BybitAPIError as e:
            if is_benign_trading_stop_reject(e):
                return False
            mapped = map_broker_error(e)
            if mapped is not None:
                raise mapped from e
            raise reject_error(e) from e
        return True

    async def _remove_owned_trading_stop(
            self, market: InstrumentInfo, rows: 'Sequence[OrderRow]', *, context_coid: str,
    ) -> None:
        """Clear the one-way position's trading stop to take the brackets of netting ownership ``rows`` off.

        The position has one trading stop: the clear takes every live
        exit's levels off it, the other live netting exits' included. It is
        journalled as one of the position's writes, putting no field on it
        (:meth:`_open_trading_stop_write`). A benign no-op answers it all the
        same: "not modified" proves the position already carried nothing, and
        a zero-position reject that it is flat (:meth:`_venue_proved_bare`), so
        an earlier clear of unknown outcome is settled too. A write that cannot
        have taken anything off (a refusal, or one the quarantine kept from
        leaving) is taken out again, one of unknown outcome stays unanswered.
        A refusal of a position the run saw go while the clear was out (a
        zero-position reject among them) took nothing off either, and proves
        nothing of the position the venue holds now: the clear is taken out,
        and there is nothing left
        to clear. Neither is there once a clear of unknown outcome was
        overtaken by a later write of the position, or by the position going:
        it stays unanswered, and that write or the next position decides
        what stands. A gone position's "not modified" answer proves nothing
        either, and one the venue took is answered without proving anything
        of the position it holds now.
        """
        cleared = self._open_trading_stop_write(
            int(_NETTING_LEG_ID), (False, False, False), (),
            self._trading_stop_prior_state(int(_NETTING_LEG_ID)))
        try:
            taken = await self._clear_position_trading_stop(
                market, context_coid=context_coid,
                row_coid=rows[0].client_order_id if rows else None,
            )
        except OrderDispositionUnknownError:
            raise
        except BybitGonePositionWriteError:
            self._drop_trading_stop_write(cleared)
            return
        except BybitTradingStopWriteUnknownError:
            return
        except BaseException:
            self._drop_trading_stop_write(cleared)
            raise
        self._answer_trading_stop_write(cleared)
        if not taken:
            self._venue_proved_bare(int(_NETTING_LEG_ID))

    def _entry_coid_for(self, from_entry: str) -> str | None:
        """Resolve the live entry row's coid for a Pine entry id."""
        if self.store_ctx is not None:
            for row in self.store_ctx.iter_live_orders():
                extras = row.extras or {}
                if (row.pine_entry_id == from_entry
                        and extras.get('kind') in (ENTRY_KIND_POSITION,
                                                   ENTRY_KIND_WORKING)):
                    return row.client_order_id
        # Same-session fallback: the in-memory identity map still knows the
        # dispatch when the store row is unavailable (persistence off, or a
        # row closed by a race); the newest matching entry dispatch wins.
        for coid, (pine_id, _, leg_type) in reversed(self._order_identity.items()):
            if leg_type is LegType.ENTRY and pine_id == from_entry:
                return coid
        return None

    async def _place_exit_leg(
            self, envelope: DispatchEnvelope, intent: ExitIntent,
            market: InstrumentInfo, qty: Decimal, *,
            leg: str, price: Decimal, anchor: Decimal | None = None,
    ) -> ExchangeOrder:
        """Place one bracket leg: plain limit (TP) or conditional market (SL).

        On the derivatives both legs carry the native ``reduceOnly``
        flag; the SL is a plain trigger order (an exit stop triggers
        against the position: a sell SL on a fall, a buy SL on a rise).
        On inverse ``qty`` arrives in contracts with its reduce-side
        conversion ``anchor``.
        """
        coid = envelope.client_order_id(KIND_EXIT_TP if leg == 'tp' else KIND_EXIT_SL)
        is_spot = market.category == CATEGORY_SPOT
        body: dict = {
            'category': market.category,
            'symbol': market.symbol,
            'side': _SIDE_WIRE[intent.side],
            'qty': format_decimal(qty),
            'orderLinkId': coid,
        }
        if is_spot:
            body['isLeverage'] = 0
        else:
            body['reduceOnly'] = True
        if leg == 'tp':
            body['orderType'] = 'Limit'
            body['price'] = format_decimal(price)
            body['timeInForce'] = 'GTC'
        else:
            body['orderType'] = 'Market'
            if is_spot:
                body['marketUnit'] = 'baseCoin'
                body['orderFilter'] = 'StopOrder'
            else:
                body['triggerDirection'] = (TRIGGER_DIRECTION_FALL
                                            if intent.side == 'sell'
                                            else TRIGGER_DIRECTION_RISE)
            body['triggerPrice'] = format_decimal(price)
        leg_type = LegType.TAKE_PROFIT if leg == 'tp' else LegType.STOP_LOSS
        self._record_identity(coid, pine_id=intent.pine_id,
                              from_entry=intent.from_entry, leg_type=leg_type,
                              qty=float(qty))
        extras = self._record_anchor(coid, anchor, {
            'kind': 'exit_leg', 'leg': leg, 'exit_id': intent.pine_id,
        })
        self._persist_leg_row(
            coid, market=market, side=intent.side, qty=qty,
            intent_key=intent.intent_key, from_entry=intent.from_entry,
            tp_level=float(price) if leg == 'tp' else None,
            sl_level=float(price) if leg == 'sl' else None,
            extras=extras,
        )
        levels = exit_leg_levels(leg_type, float(price))
        self._note_own_order_qty(coid, float(qty))
        write = self._expect_protection(coid, levels, row_coid=coid)
        try:
            result = await self._order_post(
                '/v5/order/create', body, coid=coid, context=f"exit {leg} leg",
            )
        except Exception as exc:
            self._mark_dispatch_failure(coid, exc)
            if isinstance(exc, OrderDispositionUnknownError):
                self._settle_protection(coid, None, write=write)
            else:
                # Nothing landed under this id: there is no leg to guard.
                self._settle_protection(coid, None, rejected=levels, write=write)
                self._forget_protection(coid)
            raise
        except BaseException:
            self._settle_protection(coid, None, write=write)
            raise
        order_id = str(result.get('orderId') or '')
        self._confirm_row(coid, order_id, extras)
        # ``_confirm_row`` rewrote the row extras; the settle persists the
        # levels again. An adopted duplicate reports the levels it carries.
        self._settle_protection(
            coid, self._landed_leg_levels(result, leg_type) or levels, write=write,
        )
        if self.store_ctx is not None:
            self.store_ctx.log_event(
                'exit_leg_dispatched', client_order_id=coid,
                exchange_order_id=order_id, intent_key=intent.intent_key,
                payload={'leg': leg, 'price': float(price)},
            )
        core_qty = self._core_qty(qty, anchor)
        return ExchangeOrder(
            id=order_id,
            symbol=intent.symbol,
            side=intent.side,
            order_type=OrderType.LIMIT if leg == 'tp' else OrderType.STOP,
            qty=core_qty,
            filled_qty=0.0,
            remaining_qty=core_qty,
            price=float(price) if leg == 'tp' else None,
            stop_price=float(price) if leg == 'sl' else None,
            average_fill_price=None,
            status=OrderStatus.OPEN,
            timestamp=epoch_time(),
            fee=0.0,
            fee_currency='',
            reduce_only=True,
            client_order_id=coid,
        )

    @staticmethod
    def _landed_leg_levels(
            result: dict, leg_type: LegType,
    ) -> ProtectionLevels | None:
        """The levels an adopted duplicate exit leg carries on the venue.

        A duplicate ``orderLinkId`` create returns the already-landed order
        object (it carries ``orderStatus``); a plain create ACK carries no
        price and yields ``None``.
        """
        if not result.get('orderStatus'):
            return None
        field = 'price' if leg_type is LegType.TAKE_PROFIT else 'triggerPrice'
        try:
            price = float(result.get(field) or 0.0)
        except (TypeError, ValueError):
            return None
        if price <= 0.0:
            return None
        return exit_leg_levels(leg_type, price)

    @override
    async def execute_close(self, envelope: DispatchEnvelope) -> ExchangeOrder:
        """Reduce the position/inventory with a market order.

        Spot sells the held base inventory (or covers with a buy); linear
        sends a native ``reduceOnly`` market order against the one-way
        position (a hedge account routes closes through the emulator's
        ``close_leg`` primitive instead of this path).

        A ``held_execution_close`` (the engine's close over an entry whose
        execution evidence never arrived) is sized against the venue, not the
        journal: :meth:`_held_execution_close_qty`. It goes out as the same
        ``reduceOnly`` market order, journaled and labelled like any close
        (``from_entry`` is the intent's ``pine_id``), so its fills reach the
        engine under the envelope's ``KIND_CLOSE`` client order id.
        """
        await self._ensure_broker_started()
        intent = envelope.intent
        assert isinstance(intent, CloseIntent)
        market = await asyncio.to_thread(self._broker_market)
        coid = envelope.client_order_id(KIND_CLOSE)
        label = f"{market.symbol} close id={intent.pine_id!r}"
        anchor: Decimal | None = None
        if intent.synthetic_kind == 'held_execution_close':
            qty, anchor = await self._held_execution_close_qty(
                market, intent, label=label,
            )
        elif market.is_inverse:
            qty, anchor = await self._inverse_reduce_contracts(
                market, intent.qty, intent_key=intent.intent_key, label=label,
            )
        else:
            qty = self._quantize_or_skip(
                market, intent.qty, intent_key=intent.intent_key, label=label,
            )
        self._preflight_order(
            market, qty, is_market=True, price=None,
            intent_key=intent.intent_key, label=label,
            # Spot has no reduce-only concept — its sells stay behind the
            # venue minimums (the inventory machinery owns sub-minimum
            # dust); a derivative close must always be dispatchable.
            reduce_only=market.category != CATEGORY_SPOT,
        )
        body: dict[str, _JsonScalar] = {
            'category': market.category,
            'symbol': market.symbol,
            'side': _SIDE_WIRE[intent.side],
            'orderType': 'Market',
            'qty': format_decimal(qty),
            'orderLinkId': coid,
        }
        if market.category == CATEGORY_SPOT:
            body['marketUnit'] = 'baseCoin'
            body['isLeverage'] = 0
        else:
            body['reduceOnly'] = True
        self._record_identity(coid, pine_id=None,
                              from_entry=intent.pine_id, leg_type=LegType.CLOSE,
                              qty=float(qty))
        extras = self._record_anchor(coid, anchor, {
            'kind': 'close', 'close_of_entry': intent.pine_id,
        })
        self._persist_leg_row(
            coid, market=market, side=intent.side, qty=qty,
            intent_key=intent.intent_key, from_entry=intent.pine_id,
            extras=extras,
        )
        try:
            result = await self._order_post('/v5/order/create', body,
                                            coid=coid, context="close")
        except Exception as exc:
            self._mark_dispatch_failure(coid, exc)
            raise
        order_id = str(result.get('orderId') or '')
        self._confirm_row(coid, order_id, extras)
        if self.store_ctx is not None:
            self.store_ctx.log_event(
                'close_dispatched', client_order_id=coid,
                exchange_order_id=order_id, intent_key=intent.intent_key,
            )
        core_qty = self._core_qty(qty, anchor)
        return ExchangeOrder(
            id=order_id,
            symbol=intent.symbol,
            side=intent.side,
            order_type=OrderType.MARKET,
            qty=core_qty,
            filled_qty=0.0,
            remaining_qty=core_qty,
            price=None,
            stop_price=None,
            average_fill_price=None,
            status=OrderStatus.OPEN,
            timestamp=epoch_time(),
            fee=0.0,
            fee_currency='',
            reduce_only=True,
            client_order_id=coid,
        )

    # --- cancel -------------------------------------------------------------------

    def _live_coids_for_cancel(self, intent: CancelIntent) -> list[str]:
        """Collect the live dispatch coids a cancel intent addresses.

        An exit cancel (``from_entry`` set) targets the bracket legs of
        that ``(exit_id, from_entry)`` pair; an entry cancel targets the
        working entry order(s) of the Pine id. Sources: the in-memory
        identity map (always current in-process) merged with the live
        BrokerStore rows (authoritative across restarts).

        The identity map keeps every dispatch of the process (late events
        still reverse-map through it), so a dispatch whose row is closed —
        a filled or cancelled order — is not addressed. A script reuses its
        ids for every new bracket: re-cancelling the filled leg of an
        earlier one reads back ``Filled`` and reports the live bracket's
        cancel as lost to a fill (measured live: bybit-spot cycle 309,
        2026-10-17 — every spot full close after an earlier TP/SL fill was
        withheld for the whole pre-clear fill wait).
        """
        want_exit = intent.from_entry is not None
        coids: list[str] = []
        for coid, (pine_id, from_entry, leg_type) in self._order_identity.items():
            if want_exit:
                if not (leg_type in (LegType.TAKE_PROFIT, LegType.STOP_LOSS)
                        and pine_id == intent.pine_id
                        and from_entry == intent.from_entry):
                    continue
            elif not (leg_type is LegType.ENTRY and pine_id == intent.pine_id):
                continue
            if self.store_ctx is not None:
                row = self.store_ctx.get_order(coid)
                if row is not None and row.closed_ts_ms is not None:
                    continue
            coids.append(coid)
        if self.store_ctx is not None:
            for row in self.store_ctx.iter_live_orders():
                if row.client_order_id in coids:
                    continue
                extras = row.extras or {}
                if want_exit:
                    if (extras.get('kind') == 'exit_leg'
                            and extras.get('exit_id') == intent.pine_id
                            and row.from_entry == intent.from_entry):
                        coids.append(row.client_order_id)
                elif (extras.get('kind') in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING)
                        and row.pine_entry_id == intent.pine_id):
                    coids.append(row.client_order_id)
        return coids

    @override
    async def execute_cancel(self, envelope: DispatchEnvelope) -> bool:
        """Cancel the pending order(s) behind a Pine cancel intent.

        Idempotent: no matching dispatch, or an "order does not exist"
        response (already filled / cancelled — retCode 170213) is a
        benign no-op returning ``True``.

        An entry is reported landed only once its journal row proves how the
        order ended (:meth:`~_ExecutionMixin._entry_cancel_verdict` is not
        ``UNKNOWN``): Bybit
        processes a cancel asynchronously and a fill can still win it (the
        private ``order`` stream documents that race), so a bare ACK returns
        ``False`` — the engine keeps the order's mapping and its pending
        partial protection and retries (a SOFTWARE partial-bracket parent
        through the outcome-based cancel-tentative machine). An entry whose
        booked fill the core has not taken yet (its event still queued,
        :meth:`_fill_awaits_engine`) returns ``False`` too: a landed cancel
        lets the core drop the entry's pending partial protection before the
        fill it would arm on reaches the books. A retry does
        not send the cancel again for an entry whose remainder cancel the
        venue already acknowledged
        (:data:`~pynecore_bybit.helpers.ENTRY_REMAINDER_CANCELLED_EXTRA`); it
        answers from the row once the order's terminal push or the reconcile
        readback (:meth:`~_ReconcileMixin._settle_cancelled_entries`) has
        settled it.
        """
        await self._ensure_broker_started()
        intent = envelope.intent
        assert isinstance(intent, CancelIntent)
        market = await asyncio.to_thread(self._broker_market)
        cancelled_any = True
        for coid in self._live_coids_for_cancel(intent):
            entry_row = self._entry_row(coid)
            if (entry_row is None or entry_row.closed_ts_ms is not None
                    or not (entry_row.extras or {}).get(ENTRY_REMAINDER_CANCELLED_EXTRA)):
                if not await self._cancel_by_coid(market, coid):
                    cancelled_any = False
                    continue
                # Only the unfilled remainder is gone. The ACK carries no
                # fill figure, so an entry row stays live until the venue's
                # terminal order truth settles what it executed.
                self._retire_cancelled_row(coid)
            entry_row = self._entry_row(coid)
            if entry_row is None:
                continue
            verdict = self._entry_cancel_verdict(entry_row, None)
            if verdict is CancelDispositionOutcome.UNKNOWN or (
                    verdict is CancelDispositionOutcome.ALREADY_FILLED
                    and self._fill_awaits_engine(coid)):
                cancelled_any = False
        # A trading-stop-attached exit has no venue order to cancel — its
        # "cancel" is clearing the position attributes and releasing the
        # ownership row. Entry cancels (``from_entry`` None) never touch
        # the bracket (TV semantics: cancelling an entry leaves its exit).
        if intent.from_entry is not None:
            for row in self._owned_netting_stop_rows(intent.pine_id, intent.from_entry):
                await self._clear_owned_trading_stop(market, row)
        return cancelled_any

    def _fill_awaits_engine(self, coid: str) -> bool:
        """Whether a fill event this process emitted for ``coid`` is not booked by the core yet.

        The plugin books a fill on its row when the execution arrives, and
        the event reaches the core's books only when the core drains it; the
        core's durable fill receipt
        (:meth:`~pynecore.core.broker.storage.RunContext.fill_delivered`) is
        the proof it did. Delivered ids are pruned. Without persistence there
        is no receipt to read, and nothing is reported pending.

        :param coid: The order's ``orderLinkId``.
        """
        ids = self._undelivered_fill_ids.get(coid)
        if not ids or self.store_ctx is None:
            return False
        store = self.store_ctx
        pending = {fill_id for fill_id in ids if not store.fill_delivered(fill_id)}
        if pending:
            self._undelivered_fill_ids[coid] = pending
            return True
        del self._undelivered_fill_ids[coid]
        return False

    async def _clear_owned_trading_stop(
            self, market: InstrumentInfo, row,
    ) -> None:
        """Clear one owned netting trading stop + release its row (:meth:`_remove_owned_trading_stop`)."""
        await self._remove_owned_trading_stop(market, [row], context_coid=row.client_order_id)
        self._release_netting_ownership(row.client_order_id)
        if self.store_ctx is not None:
            self.store_ctx.log_event(
                'trading_stop_cleared',
                client_order_id=row.client_order_id,
                intent_key=row.intent_key,
            )

    async def _cancel_by_coid(self, market: InstrumentInfo, coid: str) -> bool:
        """Cancel one order by ``orderLinkId``; not-found is a benign True."""
        try:
            await self._call('/v5/order/cancel', method='post', body={
                'category': market.category,
                'symbol': market.symbol,
                'orderLinkId': coid,
            }, auth=True)
        except BybitAPIError as e:
            if e.ret_code in ORDER_NOT_FOUND_CODES:
                return True
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                raise OrderDispositionUnknownError(
                    f"Bybit cancel server-side failure for {coid} "
                    f"(retCode={e.ret_code}); disposition unknown",
                    client_order_id=coid, cause=e,
                ) from e
            mapped = map_broker_error(e)
            if mapped is not None:
                raise mapped from e
            raise reject_error(e) from e
        except BybitError as e:
            raise OrderDispositionUnknownError(
                f"Bybit cancel transport failure for {coid}; disposition unknown",
                client_order_id=coid, cause=e,
            ) from e
        return True

    async def _rollback_spent_sibling(
            self, market: InstrumentInfo, coid: str,
    ) -> tuple[bool, Decimal | None]:
        """Roll back one already-placed bracket leg after a spent sibling id.

        ``(True, 0)`` only when the leg is verifiably dead with nothing
        executed — the state in which the engine may safely re-dispatch
        the whole bracket under fresh ids. An ambiguous cancel is
        resolved locally instead of leaking upward (which would replace
        the spent signal and park the whole dispatch on this leg's id):
        the order is read back by its deterministic ``orderLinkId`` and
        the cancel is retried once. A NOMINAL cancel answer is no proof
        by itself either: a fill can land right before the cancel (the
        leg dies as ``PartiallyFilledCanceled`` with executed quantity)
        and the benign "order not found" mapping may hide a fully
        ``Filled`` leg — so every accepted cancel is followed by a
        readback that must show the leg dead with zero fills. A leg
        that executed — fully or partially — can never be rolled back
        (its fills are already booked by the event stream), so it
        reports ``(False, executed)`` and the caller escalates to the
        defensive-flatten path rather than re-dispatching a doubled
        exit — the executed WIRE quantity lets the caller size the
        defensive close to the confirmed residual instead of the
        pre-fill bracket size. The executed amount is ``None`` when it
        could not be measured (unreadable readback or an unresolvable
        cancel).
        """
        try:
            await self._cancel_by_coid(market, coid)
        except VenueWritesQuarantinedError:
            # The quarantine refused the rollback cancel: the already-placed
            # leg is still live, so the cleanup is unverified.
            return False, None
        except OrderDispositionUnknownError:
            verdict, executed = await self._rollback_readback(coid)
            if verdict is not None:
                return verdict, executed
            try:
                await self._cancel_by_coid(market, coid)
            except (OrderDispositionUnknownError, VenueWritesQuarantinedError):
                return False, None
        verdict, executed = await self._rollback_readback(coid)
        if verdict is None:
            # A nominal cancel whose confirming readback stayed
            # undecided (leg shows alive, or both lookup endpoints
            # unreadable): the zero-fill invariant is unproven and any
            # executed number seen would not be final — escalate with
            # the fill state unknown.
            return False, None
        return verdict, executed

    async def _rollback_readback(
            self, coid: str) -> tuple[bool | None, Decimal | None]:
        """Classify a rollback leg's disposition by readback.

        Returns ``(verdict, executed)`` where ``executed`` is the leg's
        cumulative executed WIRE quantity when it could be read (base
        units on spot/linear, contracts on inverse), else ``None``.
        Verdict ``True`` — the leg is dead with zero executed quantity
        (the bracket may be re-dispatched under fresh ids); ``False`` —
        the leg executed or its fill state is unparseable (never safe
        to re-dispatch); ``None`` — undecided (still alive, or both
        lookup endpoints unreadable), the caller may retry the cancel
        once.
        """
        existing = await self._lookup_order_by_coid(coid)
        if existing is None:
            return None, None
        status = str(existing.get('orderStatus') or '')
        ended = status == 'Filled' or status in _DEAD_ORDER_STATUSES
        figure = _ended_cum_exec_qty(existing) if ended else _cum_exec_qty(existing)
        if figure is None:
            # A missing, unparsable or status-contradicting ``cumExecQty``
            # proves no zero: never safe to re-dispatch.
            return False, None
        executed = Decimal(str(figure))
        if executed > 0:
            return False, executed
        if ended:
            return True, Decimal(0)
        return None, None

    @override
    async def execute_cancel_with_outcome(
            self, envelope: DispatchEnvelope,
    ) -> CancelDispositionOutcome:
        """Cancel and classify the precise disposition.

        Every live dispatch the intent addresses is cancelled
        (:meth:`_cancel_outcome_for`). A clean cancel response is a confirmed
        cancel for an exit leg; for an entry it only acknowledges the request,
        and the entry's journal row decides (a later probe reads the order
        back when the row proves nothing). On an
        "order does not exist" reject the order is read back by
        ``orderLinkId``; an entry is then classified from that order and its
        journal row (:meth:`_entry_cancel_verdict`), an exit leg from the
        order alone: ``Filled`` → the race was lost to a fill; a dead status →
        the cancel landed earlier; anything unreadable stays UNKNOWN so the
        cancel-tentative machine keeps retrying. Multi-leg intents (a
        bracket's TP+SL) aggregate conservatively: any leg lost to a fill
        dominates, any ambiguity degrades to UNKNOWN, and only an
        all-legs-confirmed round reports confirmed.

        An entry with no live row left has already ended: a cancel push, the
        flat sweep, a refused dispatch or a restart pass closed its row. The
        probe then answers from the entry's most recent row of the run
        (:meth:`_ended_entry_cancel_outcome`), reading the order back only
        when the row alone proves nothing, instead of answering UNKNOWN and
        blocking new entries past the cancel-tentative stale grace.
        """
        await self._ensure_broker_started()
        intent = envelope.intent
        assert isinstance(intent, CancelIntent)
        market = await asyncio.to_thread(self._broker_market)
        coids = self._live_coids_for_cancel(intent)
        owned = ([] if intent.from_entry is None
                 else self._owned_netting_stop_rows(intent.pine_id, intent.from_entry))
        if not coids and not owned:
            if intent.from_entry is not None:
                return CancelDispositionOutcome.UNKNOWN
            return await self._ended_entry_cancel_outcome(market, intent.pine_id)
        outcomes: list[CancelDispositionOutcome] = []
        for coid in coids:
            outcomes.append(await self._cancel_outcome_for(market, coid))
        for row in owned:
            # A trading-stop "cancel" is the attribute clear: deterministic
            # when it completes, UNKNOWN on an ambiguous write so the
            # cancel-tentative machine retries this same path.
            try:
                await self._clear_owned_trading_stop(market, row)
            except OrderDispositionUnknownError:
                outcomes.append(CancelDispositionOutcome.UNKNOWN)
            else:
                outcomes.append(CancelDispositionOutcome.CANCEL_CONFIRMED)
        if CancelDispositionOutcome.ALREADY_FILLED in outcomes:
            return CancelDispositionOutcome.ALREADY_FILLED
        if all(o is CancelDispositionOutcome.CANCEL_CONFIRMED for o in outcomes):
            return CancelDispositionOutcome.CANCEL_CONFIRMED
        if all(o is CancelDispositionOutcome.FILLED_AND_CLOSED for o in outcomes):
            return CancelDispositionOutcome.FILLED_AND_CLOSED
        return CancelDispositionOutcome.UNKNOWN

    def _last_entry_row(self, pine_id: str) -> 'OrderRow | None':
        """The most recently created closed entry row of ``pine_id`` in the run.

        Read across every process instance of the run, since a row closed
        before a restart stays with the instance that closed it. A row
        retired as a prior instance's order (:meth:`_retire_spent_dispatch`)
        never held this run's order and is skipped.

        :param pine_id: The entry's Pine id.
        :return: The row, or ``None`` when the run has no closed entry row of
            the id (none was written, or the retention purge removed it).
        """
        if self.store_ctx is None:
            return None
        last: 'OrderRow | None' = None
        for row in self.store_ctx.iter_orders_closed_since_for_run_id(0):
            extras = row.extras or {}
            if (extras.get('kind') not in (ENTRY_KIND_POSITION, ENTRY_KIND_WORKING)
                    or row.pine_entry_id != pine_id
                    or extras.get(_PRIOR_INSTANCE_ORDER_EXTRA)):
                continue
            if last is None or row.created_ts_ms >= last.created_ts_ms:
                last = row
        return last

    async def _ended_entry_cancel_outcome(
            self, market: InstrumentInfo, pine_id: str,
    ) -> CancelDispositionOutcome:
        """The cancel outcome of an entry that has no live row left.

        The cancel aims at the entry's most recent order, whose row is closed
        (:meth:`_last_entry_row`). Its journal answers first
        (:meth:`_entry_cancel_verdict`); when the journal alone proves
        nothing, the order is read back by ``orderLinkId`` and the verdict is
        taken again with it. A failed read decides nothing, and neither does
        an order the venue no longer shows, except for a dispatch the
        parked-dispatch resolver rejected on its absence
        (:data:`~pynecore.core.broker.store_helpers.EXTRAS_KEY_REJECTED_ON_ABSENCE`):
        a complete read that still does not show it confirms the cancel.

        :param market: The run's instrument.
        :param pine_id: The entry's Pine id.
        :return: The outcome; ``UNKNOWN`` without a row or a proof.
        """
        row = self._last_entry_row(pine_id)
        if row is None:
            return CancelDispositionOutcome.UNKNOWN
        outcome = self._entry_cancel_verdict(row, None)
        if outcome is not CancelDispositionOutcome.UNKNOWN:
            return outcome
        order, conclusive = await self._confirm_lookup(market, row.client_order_id)
        if not conclusive:
            return CancelDispositionOutcome.UNKNOWN
        if order is None:
            # The resolver rejected the dispatch because the venue did not
            # show it; a complete read made now still does not, so the order
            # never landed. Any other row the venue does not show proves
            # nothing.
            if (row.state == STATE_REJECTED and row.closed_ts_ms is not None
                    and venue_filled_qty(row) <= _FILL_EPS
                    and (row.extras or {}).get(EXTRAS_KEY_REJECTED_ON_ABSENCE)):
                return CancelDispositionOutcome.CANCEL_CONFIRMED
            return CancelDispositionOutcome.UNKNOWN
        return self._entry_cancel_verdict(row, order)

    @staticmethod
    def _entry_cancel_verdict(
            row: 'OrderRow', order: dict | None,
    ) -> CancelDispositionOutcome:
        """Classify a cancel of an entry order from its journal row and venue order.

        The one verdict of the cancel probe for an entry, for a row of this
        process and one a restart adopted or left closed alike. Fills booked
        on the row (:func:`~pynecore_bybit.helpers.venue_filled_qty`) and its
        open or closed state are the journal's evidence; the venue order
        (``orderStatus`` with ``cumExecQty``, the order's cumulative executed
        quantity) is the venue's, ``None`` when it was not read or not found.
        An entry row stays live for as long as the position its fills opened
        (the flat sweep closes it), so a live row with an execution is a
        position still open. A closed row proves its position closed only
        with :data:`~pynecore_bybit.helpers.ENTRY_CLOSED_FLAT_EXTRA`: the other
        closers (the FIFO netting of reducing fills, a startup orphan pass, a
        disappearance verdict) do not tie the close to this entry's trade.

        ==========  =====================================  ======  ===================
        Row         Venue order                            Booked  Outcome
        ==========  =====================================  ======  ===================
        any         not ended (working)                    any     ``UNKNOWN``
        any         ended, ``cumExecQty`` unreadable       any     ``UNKNOWN``
        any         dead, ``cumExecQty`` 0                 no      ``CANCEL_CONFIRMED``
        any         ``Filled`` / partial cancel, 0         any     ``UNKNOWN``
        any         dead, 0, but fills booked              yes     ``UNKNOWN``
        live        executed (``cumExecQty`` > 0)          any     ``ALREADY_FILLED``
        live        not read / not found                   yes     ``ALREADY_FILLED``
        live        not read / not found                   no      ``UNKNOWN``
        closed      not read / not found                   no      see below
        closed      executed, or not read                  yes     see below
        ==========  =====================================  ======  ===================

        A closed row with nothing booked and no venue order is
        ``CANCEL_CONFIRMED`` when the journal proves it ended unfilled: the
        venue's zero ``cumExecQty`` recorded under
        :data:`~pynecore_bybit.helpers.ENTRY_CANCEL_CUM_EXEC_EXTRA`, or a
        ``rejected`` row the venue's answer made one (a create the venue
        refused, a pending dispatch the startup recovery found dead with
        nothing executed, one the parked-dispatch resolver found refused:
        :func:`~pynecore.core.broker.store_helpers.is_proven_refusal`);
        otherwise ``UNKNOWN``. A row the parked-dispatch resolver rejected only
        because the venue did not show the order is no proof: the order may
        still show up executed. A closed row with
        fills booked is ``FILLED_AND_CLOSED`` when the flat sweep closed it,
        otherwise ``UNKNOWN``; a closed row whose execution the venue shows
        but the journal never booked is ``UNKNOWN`` too.

        :param row: The entry's journal row.
        :param order: The venue order object, or ``None``.
        :return: The outcome.
        """
        extras = row.extras or {}
        booked = venue_filled_qty(row) > _FILL_EPS
        if order is None:
            if not booked:
                if row.closed_ts_ms is None:
                    return CancelDispositionOutcome.UNKNOWN
                zero = extras.get(ENTRY_CANCEL_CUM_EXEC_EXTRA)
                if is_proven_refusal(row) or (
                        isinstance(zero, (int, float)) and abs(float(zero)) <= _FILL_EPS):
                    return CancelDispositionOutcome.CANCEL_CONFIRMED
                return CancelDispositionOutcome.UNKNOWN
        else:
            status = str(order.get('orderStatus') or '')
            if status != 'Filled' and status not in _DEAD_ORDER_STATUSES:
                return CancelDispositionOutcome.UNKNOWN
            cum_exec = _ended_cum_exec_qty(order)
            if cum_exec is None:
                return CancelDispositionOutcome.UNKNOWN
            if cum_exec <= _FILL_EPS:
                if status in ('Filled', 'PartiallyFilledCanceled') or booked:
                    return CancelDispositionOutcome.UNKNOWN
                return CancelDispositionOutcome.CANCEL_CONFIRMED
        if row.closed_ts_ms is None:
            return CancelDispositionOutcome.ALREADY_FILLED
        if booked and extras.get(ENTRY_CLOSED_FLAT_EXTRA):
            return CancelDispositionOutcome.FILLED_AND_CLOSED
        return CancelDispositionOutcome.UNKNOWN

    async def _cancel_outcome_for(
            self, market: InstrumentInfo, coid: str,
    ) -> CancelDispositionOutcome:
        """Cancel one order and classify its terminal disposition.

        Only an answer from the venue yields an outcome: an ambiguous
        server-side reply is ``UNKNOWN``, while a transport failure (the
        request never reached the venue or its answer was lost) raises
        :class:`OrderDispositionUnknownError`, so the sync engine's
        cancel-retry loop does not count it as a probe the venue answered.
        A clean cancel response of an entry only acknowledges the request
        (Bybit processes it asynchronously, and a fill can still win), so the
        entry is classified by :meth:`_entry_cancel_verdict` from its journal
        row alone: fills booked → ``ALREADY_FILLED``, a row a terminal push
        already closed as unfilled → ``CANCEL_CONFIRMED``, otherwise
        ``UNKNOWN`` until a later probe reads the ended order back. On "order
        does not exist" an entry is classified by the same verdict from its
        row and the order read back.
        """
        try:
            await self._call('/v5/order/cancel', method='post', body={
                'category': market.category,
                'symbol': market.symbol,
                'orderLinkId': coid,
            }, auth=True)
        except BybitAPIError as e:
            if e.ret_code not in ORDER_NOT_FOUND_CODES:
                if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                    # Server-side failure — the cancel may or may not have
                    # landed; UNKNOWN keeps the cancel-tentative machine
                    # retrying instead of trusting an ambiguous answer.
                    return CancelDispositionOutcome.UNKNOWN
                mapped = map_broker_error(e)
                if mapped is not None:
                    raise mapped from e
                raise reject_error(e) from e
            existing = await self._lookup_order_by_coid(coid)
            status = str((existing or {}).get('orderStatus') or '')
            if existing is not None and status in _DEAD_ORDER_STATUSES:
                self._retire_cancelled_row(
                    coid, _ended_cum_exec_qty(existing),
                    str(existing.get('orderId') or '') or None,
                    venue_status=status,
                )
            entry_row = self._entry_row(coid)
            if entry_row is not None:
                return self._entry_cancel_verdict(entry_row, existing)
            if status == 'Filled':
                return CancelDispositionOutcome.ALREADY_FILLED
            if status in _DEAD_ORDER_STATUSES:
                return CancelDispositionOutcome.CANCEL_CONFIRMED
            return CancelDispositionOutcome.UNKNOWN
        except BybitError as e:
            raise OrderDispositionUnknownError(
                f"Bybit cancel transport failure for {coid}; disposition unknown",
                client_order_id=coid, cause=e,
            ) from e
        self._retire_cancelled_row(coid)
        entry_row = self._entry_row(coid)
        if entry_row is not None:
            # Bybit acknowledges a cancel request asynchronously: an entry
            # may still execute after the ACK, so the ACK proves no unfilled
            # end. The journal answers (booked fills, or a terminal push that
            # already closed the row as unfilled); otherwise the next probe
            # reads the order back.
            return self._entry_cancel_verdict(entry_row, None)
        return CancelDispositionOutcome.CANCEL_CONFIRMED

    def _entry_row(self, coid: str) -> 'OrderRow | None':
        """The journal row of ``coid`` when it is an entry's, else ``None``."""
        if self.store_ctx is None:
            return None
        row = self.store_ctx.get_order(coid)
        if row is None or (row.extras or {}).get('kind') not in (
                ENTRY_KIND_POSITION, ENTRY_KIND_WORKING):
            return None
        return row

    @override
    async def cancel_broker_order_ref(self, ref: str) -> None:
        """Cancel a residual order by its raw ``orderId`` (idempotent)."""
        market = await asyncio.to_thread(self._broker_market)
        try:
            await self._call('/v5/order/cancel', method='post', body={
                'category': market.category,
                'symbol': market.symbol,
                'orderId': ref,
            }, auth=True)
        except BybitAPIError as e:
            if e.ret_code in ORDER_NOT_FOUND_CODES:
                return
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                raise OrderDispositionUnknownError(
                    f"Bybit residual cancel server-side failure for order "
                    f"{ref} (retCode={e.ret_code}); disposition unknown",
                    client_order_id=f"__pyne_residual_cancel__{ref}", cause=e,
                ) from e
            mapped = map_broker_error(e)
            if mapped is not None:
                raise mapped from e
            raise reject_error(e) from e
        except BybitError as e:
            raise OrderDispositionUnknownError(
                f"Bybit residual cancel transport failure for order {ref}",
                client_order_id=f"__pyne_residual_cancel__{ref}", cause=e,
            ) from e

    @override
    async def execute_cancel_all(self, symbol: str | None = None) -> int:
        """Cancel every open order of the (single) instrument, natively."""
        await self._ensure_broker_started()
        market = await asyncio.to_thread(self._broker_market)
        # Arm the engine's expected-cancel set BEFORE the venue round-trip so the
        # follow-up ``CANCELLED`` pushes for the orders this endpoint removes are
        # routed as the engine's own cancels rather than tripping the
        # ``on_unexpected_cancel`` quarantine. The marker rides the engine event
        # queue, FIFO-ordered ahead of those pushes. A quarantine-refused
        # cancel-all must never arm the marker, so the gate runs first.
        self.ensure_venue_writes_allowed("cancel-all")
        if self.native_cancel_all_expected_sink is not None:
            self.native_cancel_all_expected_sink(market.symbol)
        try:
            result = await self._call('/v5/order/cancel-all', method='post', body={
                'category': market.category,
                'symbol': market.symbol,
            }, auth=True)
        except BybitAPIError as e:
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                raise OrderDispositionUnknownError(
                    f"Bybit cancel-all server-side failure "
                    f"(retCode={e.ret_code}); disposition unknown",
                    client_order_id='__pyne_cancel_all__', cause=e,
                ) from e
            mapped = map_broker_error(e)
            if mapped is not None:
                raise mapped from e
            raise reject_error(e) from e
        except BybitError as e:
            raise OrderDispositionUnknownError(
                "Bybit cancel-all transport failure; disposition unknown",
                client_order_id='__pyne_cancel_all__', cause=e,
            ) from e
        return len(result.get('list') or [])

    # --- modify (atomic amend) -----------------------------------------------------

    @override
    async def modify_entry(
            self, old: DispatchEnvelope, new: DispatchEnvelope,
    ) -> list[ExchangeOrder]:
        """Amend a pending entry in place (``POST /v5/order/amend``).

        Price and qty amend verified live on the demo (price); a change
        the amend endpoint rejects falls back to the base
        cancel+recreate. MARKET entries have nothing to amend and always
        take the base path.
        """
        intent = new.intent
        assert isinstance(intent, EntryIntent)
        if intent.order_type is OrderType.MARKET:
            return await super().modify_entry(old, new)
        old_intent = old.intent
        assert isinstance(old_intent, EntryIntent)
        old_coid = old.client_order_id(
            KIND_ENTRY_TRIGGERED if old_intent.triggered_entry else KIND_ENTRY,
        )
        market = await asyncio.to_thread(self._broker_market)
        label = (f"{market.symbol} {intent.side.upper()} entry amend "
                 f"id={intent.pine_id!r}")
        anchor: Decimal | None = None
        if market.is_inverse:
            # The dispatched anchor is pinned for the coid's whole
            # lifetime: a fill can land while the amend request is in
            # flight and it converts at the recorded anchor, so
            # installing a different anchor afterwards would mix two
            # conversion rates in one cumulative accounting (fills,
            # mirror and the order's total). Re-anchoring is only safe
            # through cancel+recreate, which ends up on a fresh coid:
            # Bybit refuses the recreate under the cancelled order's id
            # (never allows client-id reuse), ``_order_post`` raises
            # :class:`ClientOrderIdSpentError`, and the engine re-anchors
            # the envelope and re-dispatches under a bumped ``retry_seq``.
            anchor = self._inverse_anchor_for(old_coid)
            if anchor is None:
                # No recorded anchor (restart crash window) — resolve
                # through the base cancel+recreate, which re-anchors
                # the recreated dispatch cleanly.
                return await super().modify_entry(old, new)
            qty = self._inverse_entry_contracts(
                market, intent.qty, anchor,
                intent_key=intent.intent_key, label=label,
            )
        else:
            qty = self._quantize_or_skip(
                market, intent.qty, intent_key=intent.intent_key, label=label,
            )
        body: dict = {
            'category': market.category,
            'symbol': market.symbol,
            'orderLinkId': old_coid,
            'qty': format_decimal(qty),
        }
        price: Decimal | None = None
        if intent.order_type is OrderType.LIMIT and intent.limit is not None:
            limit_price = round_price(intent.limit, market.tick_size_str)
            body['price'] = format_decimal(limit_price)
            price = limit_price
            # Keep a stop-limit order's trigger in step with the amended stop.
            trigger = self._stop_limit_trigger(intent, market)
            if trigger is not None:
                body['triggerPrice'] = format_decimal(trigger)
        elif intent.order_type is OrderType.STOP and intent.stop is not None:
            body['triggerPrice'] = format_decimal(
                round_price(intent.stop, market.tick_size_str),
            )
        levels = self._entry_order_levels(intent, market)
        guarded = levels is not None
        write: int | None = None
        if guarded:
            assert levels is not None
            self._note_own_order_qty(old_coid, float(qty))
            write = self._expect_protection(old_coid, levels, row_coid=old_coid)
        else:
            # The amended order is one the guard does not judge (it became a
            # stop-limit): the levels it was placed with are no longer its own.
            self._forget_protection(old_coid)
        try:
            result = await self._amend_or_none(body, coid=old_coid)
        except BybitAPIError as e:
            if guarded:
                self._settle_protection(old_coid, None, rejected=levels, write=write)
                self._retract_own_order_qty(old_coid, float(qty))
            mapped = map_broker_error(e)
            if mapped is not None:
                raise mapped from e
            raise reject_error(e) from e
        except BaseException:
            if guarded:
                self._settle_protection(old_coid, None, write=write)
            raise
        if guarded:
            if result is not None:
                self._settle_protection(old_coid, levels, write=write)
            else:
                self._settle_protection(old_coid, None, rejected=levels, write=write)
        if result is None:
            # The working order is gone (filled / cancelled race) — the
            # base cancel+recreate resolves the disposition cleanly.
            self._forget_protection(old_coid)
            return await super().modify_entry(old, new)
        self._dispatch_qty[old_coid] = float(qty)
        if self.store_ctx is not None:
            if anchor is not None:
                row = self.store_ctx.get_order(old_coid)
                self.store_ctx.upsert_order(
                    old_coid, qty=float(qty),
                    extras=self._record_anchor(
                        old_coid, anchor,
                        dict(row.extras or {}) if row is not None else {},
                    ),
                )
            else:
                self.store_ctx.upsert_order(old_coid, qty=float(qty))
            self.store_ctx.log_event(
                'entry_amended', client_order_id=old_coid,
                intent_key=intent.intent_key,
                payload={'qty': float(qty),
                         'price': float(price) if price is not None else None},
            )
        elif anchor is not None:
            self._wire_anchor[old_coid] = anchor
        core_qty = self._core_qty(qty, anchor)
        return [ExchangeOrder(
            id=str(result.get('orderId') or ''),
            symbol=intent.symbol,
            side=intent.side,
            order_type=intent.order_type,
            qty=core_qty,
            filled_qty=0.0,
            remaining_qty=core_qty,
            price=float(price) if price is not None else None,
            stop_price=(float(round_price(intent.stop, market.tick_size_str))
                        if intent.order_type is OrderType.STOP
                        and intent.stop is not None else None),
            average_fill_price=None,
            status=OrderStatus.OPEN,
            timestamp=epoch_time(),
            fee=0.0,
            fee_currency='',
            reduce_only=False,
            client_order_id=old_coid,
        )]

    @override
    async def modify_exit(
            self, old: DispatchEnvelope, new: DispatchEnvelope,
    ) -> list[ExchangeOrder]:
        """Amend the bracket legs' prices/qty in place, leg by leg.

        Only when the leg SHAPE is unchanged (same TP/SL presence) — a
        shape change (leg added or removed) falls back to the base
        cancel+recreate, which handles the asymmetry uniformly.
        """
        new_intent = new.intent
        old_intent = old.intent
        assert isinstance(new_intent, ExitIntent)
        assert isinstance(old_intent, ExitIntent)
        trail_old = (old_intent.trail_price is not None
                     or old_intent.trail_offset is not None)
        trail_new = (new_intent.trail_price is not None
                     or new_intent.trail_offset is not None)
        if trail_old and self._position_mode != POSITION_MODE_HEDGE:
            market = await asyncio.to_thread(self._broker_market)
            if market.category != CATEGORY_SPOT:
                return await self._modify_trading_stop_exit(
                    old, new, market, trail_new=trail_new,
                )
        same_shape = (
            (new_intent.tp_price is None) == (old_intent.tp_price is None)
            and (new_intent.sl_price is None) == (old_intent.sl_price is None)
            and new_intent.trail_offset is None and new_intent.trail_price is None
        )
        if not same_shape:
            return await super().modify_exit(old, new)
        market = await asyncio.to_thread(self._broker_market)
        label = (f"{market.symbol} exit amend id={new_intent.pine_id!r} "
                 f"from={new_intent.from_entry!r}")
        anchor: Decimal | None = None
        if market.is_inverse:
            # Both legs share the dispatched anchor and it is pinned
            # for their whole lifetime: a leg fill can land while an
            # amend request is in flight (converting at the recorded
            # anchor), so installing a different anchor afterwards
            # would mix two conversion rates in one cumulative
            # accounting. Re-anchoring is only safe through
            # cancel+recreate, which mints fresh coids.
            for kind in (KIND_EXIT_TP, KIND_EXIT_SL):
                anchor = self._inverse_anchor_for(old.client_order_id(kind))
                if anchor is not None:
                    break
            if anchor is None:
                # No recorded anchor (restart crash window) — resolve
                # through the base cancel+recreate.
                return await super().modify_exit(old, new)
            qty = self._inverse_amend_contracts(
                market, new_intent.qty, anchor,
                intent_key=new_intent.intent_key, label=label,
            )
        else:
            qty = self._quantize_or_skip(
                market, new_intent.qty, intent_key=new_intent.intent_key,
                label=label,
            )
        legs: list[ExchangeOrder] = []
        for leg, kind, level in (
                ('tp', KIND_EXIT_TP, new_intent.tp_price),
                ('sl', KIND_EXIT_SL, new_intent.sl_price),
        ):
            if level is None:
                continue
            old_coid = old.client_order_id(kind)
            price = round_price(level, market.tick_size_str)
            body: dict = {
                'category': market.category,
                'symbol': market.symbol,
                'orderLinkId': old_coid,
                'qty': format_decimal(qty),
            }
            if leg == 'tp':
                body['price'] = format_decimal(price)
            else:
                body['triggerPrice'] = format_decimal(price)
            leg_levels = exit_leg_levels(
                LegType.TAKE_PROFIT if leg == 'tp' else LegType.STOP_LOSS,
                float(price),
            )
            self._note_own_order_qty(old_coid, float(qty))
            write = self._expect_protection(old_coid, leg_levels, row_coid=old_coid)
            try:
                result = await self._amend_or_none(body, coid=old_coid)
            except BybitAPIError as e:
                # ``_amend_or_none`` parks every ambiguous outcome as
                # disposition-unknown: a raw API error is an answered reject.
                self._settle_protection(old_coid, None, rejected=leg_levels, write=write)
                self._retract_own_order_qty(old_coid, float(qty))
                mapped = map_broker_error(e)
                if mapped is not None:
                    raise mapped from e
                raise reject_error(e) from e
            except BaseException:
                self._settle_protection(old_coid, None, write=write)
                raise
            if result is not None:
                self._settle_protection(old_coid, leg_levels, write=write)
            else:
                self._settle_protection(old_coid, None, rejected=leg_levels, write=write)
            if result is None:
                self._forget_protection(old_coid)
                executed = await self._executed_ended_leg(old_coid)
                if executed is not None:
                    # The leg vanished because it executed: the bracket
                    # is consumed by that fill, which the event stream
                    # books and whose OCA cascade retires the sibling. A
                    # cancel+recreate here would re-send the pinned leg id
                    # of the filled order, adopt that filled order as the
                    # recreated leg, hit the spent sibling id and escalate
                    # to a defensive close of the residual (measured live:
                    # bybit-spot cycle 510, 2026-12-02 — a dust-grown qty
                    # amend raced the TP fill).
                    return legs + await self._unamended_exit_legs(
                        old, new_intent, done={leg_order.client_order_id
                                               for leg_order in legs},
                        executed=(old_coid, executed),
                    )
                # Leg vanished unexecuted (cancelled elsewhere) — resolve
                # the whole bracket through cancel+recreate.
                return await super().modify_exit(old, new)
            self._dispatch_qty[old_coid] = float(qty)
            if self.store_ctx is not None:
                if anchor is not None:
                    row = self.store_ctx.get_order(old_coid)
                    self.store_ctx.upsert_order(
                        old_coid, qty=float(qty),
                        tp_level=float(price) if leg == 'tp' else None,
                        sl_level=float(price) if leg == 'sl' else None,
                        extras=self._record_anchor(
                            old_coid, anchor,
                            dict(row.extras or {}) if row is not None else {},
                        ),
                    )
                else:
                    self.store_ctx.upsert_order(
                        old_coid, qty=float(qty),
                        tp_level=float(price) if leg == 'tp' else None,
                        sl_level=float(price) if leg == 'sl' else None,
                    )
            elif anchor is not None:
                self._wire_anchor[old_coid] = anchor
            core_qty = self._core_qty(qty, anchor)
            legs.append(ExchangeOrder(
                id=str(result.get('orderId') or ''),
                symbol=new_intent.symbol,
                side=new_intent.side,
                order_type=OrderType.LIMIT if leg == 'tp' else OrderType.STOP,
                qty=core_qty,
                filled_qty=0.0,
                remaining_qty=core_qty,
                price=float(price) if leg == 'tp' else None,
                stop_price=float(price) if leg == 'sl' else None,
                average_fill_price=None,
                status=OrderStatus.OPEN,
                timestamp=epoch_time(),
                fee=0.0,
                fee_currency='',
                reduce_only=True,
                client_order_id=old_coid,
            ))
        if legs and self.store_ctx is not None:
            self.store_ctx.log_event(
                'exit_amended', intent_key=new_intent.intent_key,
                payload={'qty': float(qty), 'tp': new_intent.tp_price,
                         'sl': new_intent.sl_price},
            )
        return legs

    async def _modify_trading_stop_exit(
            self, old: DispatchEnvelope, new: DispatchEnvelope,
            market: InstrumentInfo, *, trail_new: bool,
    ) -> list[ExchangeOrder]:
        """Re-point a trading-stop-attached exit at its new levels.

        The trading stop is a position attribute with full-replacement
        write semantics: while the new intent still trails, the fresh
        attach simply overwrites the old values — no cancel window ever
        leaves the position unprotected. The core builds ``old`` and ``new``
        from the exit's pinned dispatch anchor
        (:meth:`~pynecore.core.broker.sync_engine.OrderSyncEngine._build_envelope`),
        so their attach ids are the same: the attach re-attaches the exit's
        own live row in place, and the venue carries the old levels until it
        takes the write (the position's journalled writes,
        :data:`~pynecore_bybit.helpers.TRADING_STOP_WRITES_EVENT`, keep that
        apart). An ownership row of the exit under another dispatch id (an
        earlier dispatch whose row is still live) is handed to the attach as
        ``supersedes``: released in the same store transaction that persists
        the new row, and restored when the new write never took effect,
        since the venue then still carries the old stop. When the new shape
        dropped the trail, the attribute is explicitly cleared
        (:meth:`_remove_owned_trading_stop`) — even with no ownership row on
        the books, a crash window may have left the venue attribute set —
        before the order-leg path takes over through the same
        :meth:`execute_exit` dispatch.
        """
        old_intent = old.intent
        assert isinstance(old_intent, ExitIntent)
        rows = self._owned_netting_stop_rows(old_intent.pine_id, old_intent.from_entry)
        if trail_new:
            return await self._execute_exit(new, supersedes=tuple(rows))
        await self._remove_owned_trading_stop(
            market, rows, context_coid=old.client_order_id(KIND_EXIT_SL))
        for row in rows:
            self._release_netting_ownership(row.client_order_id)
        return await self.execute_exit(new)

    async def _known_order_id(self, coid: str) -> str:
        """The venue ``orderId`` of ``coid``: its journal row, else a venue read."""
        if self.store_ctx is not None:
            row = self.store_ctx.get_order(coid)
            if row is not None and row.exchange_order_id:
                return row.exchange_order_id
        existing = await self._lookup_order_by_coid(coid)
        return str((existing or {}).get('orderId') or '')

    async def _executed_ended_leg(self, coid: str) -> ExchangeOrder | None:
        """The ended exit leg ``coid`` when the venue shows it executed, else ``None``.

        Read back by ``orderLinkId`` after an amend found the leg gone. Only
        an ended order with a positive, status-consistent executed quantity
        counts; an unreadable, still-live or zero-fill leg returns ``None``.
        """
        existing = await self._lookup_order_by_coid(coid)
        if existing is None:
            return None
        if str(existing.get('orderStatus') or '') not in _ENDED_ORDER_STATUSES:
            return None
        executed = _ended_cum_exec_qty(existing)
        if executed is None or executed <= 0:
            return None
        return parse_exchange_order(existing)

    async def _unamended_exit_legs(
            self, old: DispatchEnvelope, intent: ExitIntent, *,
            done: set[str | None], executed: tuple[str, ExchangeOrder],
    ) -> list[ExchangeOrder]:
        """The bracket legs an amend left as they were, for the engine's mapping.

        :param old: The envelope the bracket was dispatched under.
        :param intent: The modified exit intent.
        :param done: Client order ids of the legs the amend already changed.
        :param executed: The client order id and venue order of the leg that
            executed mid-amend.
        """
        executed_coid, executed_order = executed
        orders: list[ExchangeOrder] = []
        for kind, level in ((KIND_EXIT_TP, intent.tp_price),
                            (KIND_EXIT_SL, intent.sl_price)):
            if level is None:
                continue
            coid = old.client_order_id(kind)
            if coid in done:
                continue
            if coid == executed_coid:
                orders.append(executed_order)
                continue
            order_id = await self._known_order_id(coid)
            qty = intent.qty
            orders.append(ExchangeOrder(
                id=order_id,
                symbol=intent.symbol,
                side=intent.side,
                order_type=OrderType.LIMIT if kind == KIND_EXIT_TP else OrderType.STOP,
                qty=qty,
                filled_qty=0.0,
                remaining_qty=qty,
                price=None,
                stop_price=None,
                average_fill_price=None,
                status=OrderStatus.OPEN,
                timestamp=epoch_time(),
                fee=0.0,
                fee_currency='',
                reduce_only=True,
                client_order_id=coid,
            ))
        return orders

    async def _amend_or_none(self, body: dict, *, coid: str) -> dict | None:
        """Run one ``/v5/order/amend``; ``None`` when the order is gone.

        Transport ambiguity parks as disposition-unknown like every other
        write; a not-found reject returns ``None`` so the caller can fall
        back to cancel+recreate. Other rejects propagate raw
        (:class:`BybitAPIError`) for the caller's uniform mapping.
        """
        try:
            return await self._call('/v5/order/amend', method='post',
                                    body=body, auth=True)
        except BybitAPIError as e:
            if is_order_amend_unchanged_reject(e):
                # The order already carries the requested price/qty — the
                # amend's goal state holds, an idempotent success (the
                # engine's diff works in unrounded engine-domain values,
                # so a tick-rounded / anchor-converted leg can land on
                # its live values legitimately). The reject carries no
                # ``orderId``, and the engine maps the leg by it: an empty
                # id drops the leg from its mapping (measured live:
                # bybit-inverse cycle 248, 2026-10-18 — the unchanged TP's
                # own cancel was then logged as an external one).
                return {'orderId': await self._known_order_id(coid)}
            if e.ret_code in ORDER_NOT_FOUND_CODES:
                return None
            if e.ret_code in AMBIGUOUS_DISPOSITION_CODES:
                raise OrderDispositionUnknownError(
                    f"Bybit amend server-side failure for {coid} "
                    f"(retCode={e.ret_code}); disposition unknown",
                    client_order_id=coid, cause=e,
                    predecessor_cancel_ids=(),
                ) from e
            raise
        except BybitError as e:
            raise OrderDispositionUnknownError(
                f"Bybit amend transport failure for {coid}; disposition unknown",
                client_order_id=coid, cause=e,
                predecessor_cancel_ids=(),
            ) from e

    @override
    def get_residual_orders_after_bracket_attach_reject(self, context) -> list[str]:
        """Enumerate residual live orders after a bracket-leg reject.

        The SOFTWARE bracket places its legs one by one; a reject on the
        second leg leaves the first one live. Enumerated from the live
        BrokerStore rows of the same ``(exit_id, from_entry)`` pair; the
        refs go through :meth:`cancel_broker_order_ref`, whose not-found
        normalization makes repeated calls safe.
        """
        if self.store_ctx is None:
            return []
        refs: list[str] = []
        for row in self.store_ctx.iter_live_orders():
            extras = row.extras or {}
            if extras.get('kind') != 'exit_leg':
                continue
            if context.exit_id is not None \
                    and extras.get('exit_id') != context.exit_id:
                continue
            if context.from_entry is not None \
                    and row.from_entry != context.from_entry:
                continue
            if row.exchange_order_id:
                refs.append(row.exchange_order_id)
        return refs
