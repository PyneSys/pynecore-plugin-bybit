"""Type-only shared base class for the Bybit plugin's mix-ins.

Mirrors the Capital.com / cTrader plugin layout — every mix-in inherits
from :class:`_BybitBase` so static analysers (PyCharm, pyright) can resolve
``self.<attr>`` and Bybit-private cross-mix-in method calls without
warnings. The class declares:

* Every instance attribute the constructor sets, as a class-level type
  annotation. The runtime ``__init__`` of the final :class:`~pynecore_bybit.plugin.Bybit` class
  assigns concrete values; the annotations exist purely for the type
  system.

* Bybit-private method signatures that one mix-in calls on another (with
  ``...`` body). The implementation lives in whichever mix-in owns the
  concern.

Since M2 the base derives from :class:`~pynecore.core.plugin.broker.BrokerPlugin`
(which extends the live-provider surface), so the provider mix-ins keep
working unchanged while the broker mix-ins add the execution side.
"""
import asyncio
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from pynecore.core.broker.models import LegType
from pynecore.core.plugin.broker import BrokerPlugin
from pynecore.types.ohlcv import OHLCV

from .config import BybitConfig

if TYPE_CHECKING:
    import threading
    from collections.abc import Sequence
    from contextlib import AbstractContextManager
    from decimal import Decimal
    from typing import Callable

    import httpx

    from pynecore.core.broker.disappearance import DisappearanceTracker
    from pynecore.core.broker.parked_dispatch import ParkedDispatchResolver
    from pynecore.core.broker.models import (
        DispatchEnvelope,
        EntryIntent,
        ExchangeOrder,
        ExchangePosition,
        OrderEvent,
        PositionLeg,
    )
    from pynecore.core.broker.protection_guard import (
        ProtectionLevelGuard,
        ProtectionLevels,
    )
    from pynecore.core.broker.spot_inventory import SpotInventoryManager
    from pynecore.core.broker.storage import OrderRow, RunContext, SpotExecutionRow

    from .hosts import BybitHosts
    from .inventory import _BybitSpotPort
    from .failsafe import OwnerWrite, TradingStopLayers, Triple
    from .helpers import TradingStopPrior, VenueClockBounds
    from .ledger import LedgerSnapshot, LegLedger
    from .models import InstrumentInfo
    from .ws import BybitWebSocket


_JsonScalar = str | int | float | bool | None


class _BybitBase(BrokerPlugin[BybitConfig], ABC):
    """Shared instance state + Bybit-private cross-mix-in surface.

    Concrete implementations live in the individual mix-ins; this class
    declares the attribute and method surface so static analysis resolves
    ``self.<x>`` references uniformly across mix-ins.
    """

    plugin_name = "Bybit"
    Config = BybitConfig
    timezone = 'UTC'

    # ``orderLinkId`` accepts up to 36 characters (letters, digits, dash,
    # underscore) — wider than the canonical 30, so canonical ids pass
    # through unshortened.
    client_order_id_max_len = 36

    # Fills arrive on the private WS ``execution`` topic within seconds, but
    # one the stream missed is only recovered by the execution backfill: it
    # runs every ``RECONCILE_CADENCE_S`` (10 s) and re-reads
    # ``EXECUTION_CURSOR_OVERLAP_MS`` (60 s) behind its watermark, and a REST
    # read may take up to 20 s. An execution indexed later than that overlap
    # is booked by the per-order read once the venue's ``cumExecQty`` proves
    # it — for a vanished order after the 25 s disappearance grace — so its
    # delay is bounded by the venue's indexing lag. Measured on the spot
    # lane: the execution list still missed a fill 61 s after the balance
    # showed it.
    fill_report_grace_s = 90.0

    # The kline topic pushes only on trade activity (plus the confirm
    # snapshot at bar close), so a quiet instrument legitimately produces
    # no ``watch_ohlcv`` updates for several bars while the transport-level
    # ping/pong watchdog keeps covering dead sockets. The framework default
    # (3 bars) would reconnect-churn on every tradeless stretch; 30 bars
    # keeps the framework's dead-feed safety net (the only guard against a
    # lost subscription while pongs keep flowing) with rare false positives.
    feed_timeout_bars = 30

    # Narrow the base ``ProviderPlugin.config: ConfigT | None`` — the
    # runtime ``__init__`` raises unless the value is a ``BybitConfig``,
    # so every method can treat it as non-``None``.
    config: BybitConfig

    # --- Host / REST state (rest.py) ---
    # Host triple resolved from ``(config.region, config.demo)`` at
    # construction time; never changes over the instance's lifetime.
    _hosts: 'BybitHosts'
    # Pooled HTTP client, built lazily on first request so plugin
    # discovery / config generation never opens sockets.
    _http_client: 'httpx.Client | None'
    # Guards the client and its leases: the requests running on each client
    # (a retired one included), so it is closed only after its last request.
    _http_lock: 'threading.Lock'
    _http_leases: 'dict[httpx.Client, int]'

    # --- Instrument resolution state (provider.py) ---
    # Normalized instrument-rule cache keyed by ``(category, symbol)``,
    # shared by symbol resolution, SymInfo synthesis and order quantization.
    _instruments: 'dict[tuple[str, str], InstrumentInfo]'
    # The currently configured chart symbol's resolved instrument.
    _market: 'InstrumentInfo | None'
    # User-facing ``self.symbol`` value for which ``_market`` was resolved.
    # The symbol browser reuses one provider instance and changes ``self.symbol``
    # as the cursor moves, so the cached market must follow it.
    _market_symbol: str | None

    # --- WebSocket state (live_provider.py) ---
    # Public market-stream connection. ``None`` until ``connect()`` has run
    # (and again after ``disconnect()`` / a watchdog force-close).
    _public_ws: 'BybitWebSocket | None'
    # Async queue carrying the socket's closed bars in emission order, plus a
    # ``None`` sentinel when the stream is force-closed so ``watch_ohlcv`` can
    # re-raise.
    # Intra-bar (forming) snapshots do NOT go here; see ``_latest_snapshot``.
    _update_queue: 'asyncio.Queue[OHLCV | None] | None'
    # Coalesced forming-bar snapshot: only the newest intra-bar update
    # carries value, so the dispatcher overwrites this single slot instead
    # of flooding the queue. ``watch_ohlcv`` drains the queue first, so a
    # forming snapshot can never leapfrog a bar close.
    _latest_snapshot: 'OHLCV | None'
    # Wake signal for ``watch_ohlcv``; the data always lives in the queue /
    # snapshot slot, so a missed or spurious set cannot lose an update.
    _data_ready: 'asyncio.Event | None'
    # Stale-feed watchdog task. Cancelled on disconnect.
    _watchdog_task: 'asyncio.Task | None'
    # Open timestamp of the newest closed bar the socket delivered (epoch
    # milliseconds, the unit both the Bybit kline API and OHLCV records use).
    # Kept across reconnects: guards against the venue's re-pushed confirm of
    # an already-closed bar and its forming re-push of a settled slot.
    _last_closed_bar_ts: int | None
    # Most recent trade price observed on the kline stream (forming or
    # closed bar close). Feeds the spot position mark and the market-order
    # minimum-notional pre-check; ``None`` before the first push.
    _last_price: float | None

    # --- Broker state (state.py / execution.py / events.py) ---
    # Private-stream connection, owned by the ``watch_orders`` loop.
    _private_ws: 'BybitWebSocket | None'
    # Raw private-stream frames (order / execution / wallet topics),
    # produced by the WS callback, consumed by ``watch_orders``. ``None``
    # sentinel = the private transport died (reconnect needed).
    _private_events: 'asyncio.Queue[dict | None] | None'
    # Non-consuming raw-frame observers used by direct broker canaries. The
    # production event stream remains the only queue consumer.
    _private_account_update_subscribers: 'set[Callable[[dict], None]]'
    _private_account_updates_started: asyncio.Event
    _soak_account_update_task: 'asyncio.Task[None] | None'
    # Private frames parked by ``watch_orders`` while the startup adoption
    # baseline (F2) has not committed yet (derivatives with persistence
    # only). ``run_event_stream`` is scheduled BEFORE the engine's startup
    # reconcile, so a fill pushed during the baseline's venue reads would
    # otherwise be BOTH folded into the adopted position snapshot (the
    # stable-pass walks reach it) AND emitted as an OrderEvent the engine
    # applies on the next drain — doubling the position. Parked frames are
    # replayed through the normal translator once the baseline latches;
    # the baseline-seeded ``execId`` frontier then drops every adopted
    # slice and only genuinely post-adoption activity is emitted.
    _pre_adoption_frames: 'list[dict]'
    # Core spot inventory manager, constructed on the first broker call
    # after ``store_ctx`` is available. ``None`` without persistence.
    _spot_manager: 'SpotInventoryManager | None'
    # The inventory port instance behind ``_spot_manager`` — the event
    # stream reuses its execution-row parser. ``None`` alongside the manager.
    _spot_port: '_BybitSpotPort | None'
    # One-shot guard + lock around the broker-startup sequence
    # (manager construction + ``startup()``), shared by every entry point
    # on the broker event loop.
    _broker_started: bool
    _broker_start_lock: asyncio.Lock
    # One-shot guard for the startup adoption baseline (F2). The FIRST
    # engine-facing derivative position snapshot after startup — the same
    # ``get_position`` read the engine's startup reconcile adopts the net
    # position from — silently seeds each live row's WIRE-domain fill cursor
    # + execId de-dup from the venue's per-order execution history, so a
    # post-restart execution backfill cannot re-apply a pre-restart fill
    # slice on top of the already-adopted size. Latched only when the
    # baseline COMMITS (stable snapshot, every read conclusive); until then
    # each position read retries. Carries a class-level default because the
    # runtime ``__init__`` does not assign it: the attribute must exist
    # before that first read (and the persistence-off test paths that call
    # the position methods without going through ``__init__``-driven broker
    # startup).
    _adoption_baselined: bool = False
    # In-memory Pine-identity index for dispatched orders, keyed by the
    # ``orderLinkId``: ``(pine_id, from_entry, leg_type)``. The BrokerStore
    # rows are the durable copy; this map serves the persistence-off test
    # paths and saves a store read per event.
    _order_identity: 'dict[str, tuple[str | None, str | None, LegType]]'
    # ``execId`` values already booked/emitted, bounded replay dedup for
    # the private execution stream (the ledger dedups durably; this saves
    # the store round-trip on the common echo).
    _seen_exec_ids: 'set[str]'
    # The core rule releasing a parked ``disposition_unknown`` dispatch the
    # venue never accepted (:meth:`_resolve_parked_dispatches`). Its miss
    # streaks are in memory only: a restart re-counts from zero, its startup
    # recovery pass owns the parked rows there.
    _parked_resolver: 'ParkedDispatchResolver'
    # Derivative rows the venue reports more fills for than their
    # ``filled_qty`` cursor holds, keyed by client order id:
    # ``(orderId, venue cumExecQty)`` in the wire domain. Noted from the
    # open-orders snapshot and the vanished-order confirmation; the reconcile
    # cadence reads each order's executions by ``orderId`` until the cursor
    # covers the venue figure (:meth:`_recover_unbooked_order_fills`). The
    # time-windowed backfill misses an execution the venue indexes later than
    # its read overlap; this read has no time cursor to fall behind.
    # Every target is journaled first (``FILL_RECOVERY_TARGET_EVENT``) and
    # cleared with a done record: a restart's adoption baseline re-seeds every
    # live row from the same per-order venue truth and settles the targets of
    # rows an earlier process closed.
    _unbooked_fill_orders: 'dict[str, tuple[str, Decimal]]'
    # Recovery queue changes made inside the open plugin write span
    # (:meth:`_journal_transaction`), applied to :attr:`_unbooked_fill_orders`
    # when the outermost span commits and discarded on a rollback; ``None``
    # outside a span. Client order id -> target, ``None`` = drop.
    _fill_recovery_staged: 'dict[str, tuple[str, Decimal] | None] | None'
    # Client order ids of derivative MARKET entry rows whose terminal venue
    # order truth was already read once (:meth:`_note_unbooked_market_entries`).
    # A market entry leaves the open set at once and is never tracked by the
    # disappearance pass, so this one lookup is what queues its late-indexed
    # fill; the set keeps a partially filled, residual-cancelled order from
    # being looked up again every pass. Pruned to the matching live rows.
    _market_entries_checked: 'set[str]'
    # Exchange order ids for which a ``created`` OrderEvent has already been
    # emitted. Bybit re-pushes ``orderStatus='New'`` (or ``'Untriggered'``)
    # after an in-place amend (``POST /v5/order/amend``) on the SAME order id;
    # without this guard the ``order`` topic would translate that echo into a
    # second ``created`` event, mislabelling the amend as a fresh order. A
    # ``New`` / ``Untriggered`` push for a known id is emitted as ``amended``
    # instead. In-memory only (a restart re-learns the first push as created).
    _created_order_ids: 'set[str]'
    # Dispatch quantity + cumulative fill per ``orderLinkId`` — the
    # in-memory partial-vs-filled discriminator behind the BrokerStore's
    # durable ``filled_qty`` cursor (and its stand-in when persistence
    # is off). WIRE units: base for spot/linear, whole USD contracts for
    # inverse — the exec-push quantities compare exactly in this domain.
    _dispatch_qty: 'dict[str, float]'
    _filled_cum: 'dict[str, float]'
    # ``execId`` of every entry fill event this process emitted, per ``orderLinkId``,
    # pruned once the core's durable fill receipt shows it booked
    # (:meth:`~pynecore.core.broker.storage.RunContext.fill_delivered`). A
    # fill the plugin booked on the row can still wait in the event queue
    # while the core runs a cancel of its order; this tells the cancel so.
    _undelivered_fill_ids: 'dict[str, set[str]]'
    # Entry fills an earlier process of the run journaled and the engine never
    # took (no booked fill receipt), found by the adoption baseline's
    # per-order walk: delivered once by the next backfill pass, flagged
    # :attr:`~pynecore.core.broker.models.OrderEvent.journaled_before_restart`,
    # so the engine records their receipt and books their fee onto the
    # entry's open trades (:meth:`_inherited_fill_event`). On spot: every fill
    # of the inventory ledger the engine never took, entry or close, found by
    # the startup and delivered by the next reconcile pass
    # (:meth:`_queue_inherited_spot_fills`).
    _inherited_fill_events: 'list[OrderEvent]'
    # The rows the startup orphan pass retired on a flat symbol, as they were:
    # the adoption baseline runs after it and reads what they executed while
    # the bot was down (:meth:`_apply_adoption_baseline`).
    _startup_retired_rows: 'list[OrderRow]'
    # The inverse mirror the earlier process left, before the startup seed
    # replaced it: signed contracts and base (:meth:`_inverse_seed_net`).
    _inherited_inverse_mirror: 'tuple[float, float] | None'
    # Events whose plugin state a pass already committed but which never
    # reached the engine: the pass that built them raised before it handed
    # them over. :meth:`watch_orders` yields them first on its next turn (a
    # reopened stream included), so a commit never strands its event.
    _event_outbox: 'list[OrderEvent]'
    # Whether this process re-delivered the ready owed terminal events
    # (:data:`~pynecore_bybit.helpers.OWED_TERMINAL_EVENT_READY_EVENT`) whose
    # entry the engine still holds for its execution evidence.
    _owed_terminal_restored: bool
    # Spot executions whose order booking has not landed yet, by ``execId``,
    # entered before the inventory ledger takes the execution: the ledger
    # commits it as delivered (and may raise after that commit) and dedups
    # every later copy, so the booking is retried from the execution row kept
    # here (:meth:`_retry_spot_bookings`) until it lands.
    _spot_bookings_pending: 'dict[str, dict]'
    # Legs whose run share an own execution started inside the booking now in
    # progress: their bare trading-stop baseline is set once that booking
    # committed (:meth:`_baseline_started_shares`).
    _share_baselines_due: 'list[int]'
    # Per-``orderLinkId`` base<->contract conversion anchor price (inverse
    # only): fills convert back to the Pine base denomination at the SAME
    # price the dispatch converted at, so a full fill sums exactly to the
    # dispatched base quantity. Mirrored into the BrokerStore row extras
    # (``anchor``) for restart resolution.
    _wire_anchor: 'dict[str, Decimal]'
    # Signed net-position mirror of the inverse one-way path:
    # venue contracts and the base quantity reported to the core, folded
    # from this strategy's own fills (stored on every change and resumed at
    # startup while the venue still holds them, else seeded from the venue) and
    # netted with the journal when the position ledger books a close of the
    # run's share that no own fill made (``_net_inverse_mirror``).
    # Their ratio is the position's effective conversion anchor — reduce
    # dispatches (close / exit legs) convert through it so a core
    # full-close lands exactly on the venue's contract count even after
    # price drift between entries (reversal auto-flip included).
    _inverse_net_contracts: float
    _inverse_net_base: float
    # Account position mode of the linear category, detected once by
    # ``_ensure_broker_started`` (``positions.POSITION_MODE_*``). ``None``
    # before broker startup and on spot runs.
    _position_mode: str | None
    # Last-known venue position size per ``positionIdx`` (linear only),
    # fed by the private WS ``position`` topic and the reconcile snapshot.
    # ``None`` until the first snapshot — the entry-row flat sweep must
    # never fire on ignorance.
    _deriv_sizes: 'dict[int, float] | None'
    # Causal-freshness anchors for the entry-row flat sweep (derivatives).
    # The sweep must never trust a flat position reading that predates this
    # strategy's own most recent fill: the bot's opening ``execution`` push
    # can be processed BEFORE the ``position`` push refreshes
    # :attr:`_deriv_sizes`, so a stale-flat cache would close a freshly
    # filled entry row while the venue position is open.
    # ``_last_own_fill_ms`` is the max ``execTime`` of this strategy's own
    # derivative fills; ``_deriv_snapshot_ms`` is the max ``updatedTime`` of
    # the ingested position snapshots (WS push + reconcile REST).
    # :meth:`_deriv_is_flat` trusts a flat reading only when the snapshot is
    # at least as fresh as the last own fill. Class-level defaults because
    # the runtime ``__init__`` may not have assigned them before the first
    # position read (like :attr:`_adoption_baselined`).
    _last_own_fill_ms: int = 0
    _deriv_snapshot_ms: int = 0
    # Lazily-built core disappearance tracker (reconcile.py); ``None`` until
    # the first runtime reconcile pass wires it.
    _disappearance: 'DisappearanceTracker | None'
    # Durable derivative execution-backfill cursor (F4). Time watermark in
    # epoch-ms up to which the reconnect / cadence fill-recovery has drained
    # ``/v5/execution/list`` on the deriv categories; the seen-execId frontier
    # is the shared :attr:`_seen_exec_ids`. ``None`` until the first backfill
    # seeds it — at the venue clock on a fresh run, or the persisted value on
    # restart. Advanced only when a window drains completely, mirroring the
    # spot inventory cursor. Class-level defaults because the runtime
    # ``__init__`` does not assign them (like :attr:`_adoption_baselined`).
    _deriv_exec_watermark: int | None = None
    # Last watermark value written to the audit log (persistence throttle
    # anchor): the durable cursor is re-persisted only after advancing at
    # least the read overlap, bounding the append-log write rate.
    _deriv_exec_persisted_ms: int = 0
    # Adoption floor for the execution backfill (epoch-ms, VENUE clock).
    # Stamped when the F2 adoption baseline latches, with a server-time read
    # taken BEFORE the adoption snapshot: every execution below it is
    # pre-adoption history the baseline provably owns (live rows' fills are
    # execId-seeded from per-order reads, everything else is folded into the
    # adopted size), while a post-adoption fill's venue-clocked ``execTime``
    # lands at or above it — the backfill must never re-emit a pre-adoption
    # slice (a persisted watermark from the previous run necessarily
    # predates it). Clamps both the resumed watermark and the overlapped
    # window start.
    _deriv_exec_floor_ms: int = 0
    # External-intervention detection (protection.py). The guard holds the
    # SL/TP levels the bot put on the venue; built lazily against the
    # journal it persists to, rebuilt if ``store_ctx`` is replaced. Class
    # defaults because the runtime ``__init__`` does not assign them.
    _protection_guard_instance: 'ProtectionLevelGuard | None' = None
    _protection_guard_store: 'RunContext | None' = None
    # Position side each one-way trading-stop key protects, recorded at the
    # write (the venue clears the stop when that position closes or flips).
    _protected_sides: dict[str, str]
    # Per protection key: own writes in flight and the wall-clock time the
    # last one was sent or settled. A position view older than that must
    # not retire the key (a flat read that predates the bot's own attach).
    _protection_writes: dict[str, tuple[int, float]]
    # Per protection key: the local monotonic time (seconds) of the same
    # moment as :attr:`_protection_writes`, which a step of the wall clock
    # does not move.
    _protection_writes_mono: dict[str, float]
    # Write id :meth:`~_ProtectionMixin._expect_protection` returned -> its
    # protection key and the guard's id of the write, while the write is
    # unanswered and its key still guarded. Forgetting a key drops its
    # writes, so a late answer to a write of a position gone since settles
    # nothing of the next position on the same key.
    _protection_write_ids: dict[int, tuple[str, int]]
    # How many protection writes this process recorded: the id of the newest.
    _protection_writes_seq: int = 0
    # Netting ownership row ``orderLinkId`` -> ids of its trading-stop
    # attaches still awaiting their outcome, the newest of the attaches out
    # together that landed or whose outcome stays unknown, and the put-back of
    # the earliest attach refused after it
    # (:meth:`~_ExecutionMixin._end_netting_attach`).
    _netting_attaches_out: dict[str, set[int]]
    _netting_attach_landed: dict[str, int]
    _netting_attach_rollbacks: 'dict[str, tuple[int, Callable[[bool], None]]]'
    _netting_attach_seq: int
    # Netting ownership row ``orderLinkId`` of an attach still out -> the
    # put-backs of the refused attaches whose rows it took over, run after
    # its own put-back when it is refused and dropped once it is not (landed,
    # of unknown outcome, or cancelled;
    # :meth:`~_ExecutionMixin._netting_put_back_receiver`). In memory only: a
    # restart loses them, and a position snapshot showing the stop they took
    # over standing gives the position back to its exit
    # (:meth:`~_ExecutionMixin._reconcile_handover_owner`).
    _netting_deferred_put_backs: 'dict[str, list[Callable[[], None]]]'
    # Quantities the bot itself sent per guarded order ``orderLinkId`` (the
    # dispatch and every own amend): a venue view showing another quantity
    # was amended by someone else. The journal row's quantity counts too, so
    # a restart that empties this map still judges against it.
    _own_order_qtys: dict[str, list[float]]
    # Polled quantity mismatches awaiting their confirming snapshot, per
    # ``orderLinkId``: ``(venue quantity, observations)``.
    _qty_mismatches: dict[str, tuple[float, int]]
    # Orders already reported for a quantity edit (one report per order).
    _qty_reported: set[str]
    # Derivative orders whose quantity cut was already logged, with the
    # quantity logged (one log per cut quantity; a cut is never reported).
    _qty_cut_logged: dict[str, float]
    # Orders whose next judged quantity view is the operator-resume baseline,
    # and the ones whose baseline this process already took.
    _qty_rebaseline_pending: set[str]
    _qty_rebaselined: set[str]
    # ``positionIdx`` -> the leg's ledger (``ledger.py``): position views,
    # executions and the run's share, judged in ``seq`` order.
    _leg_ledgers: 'dict[int, LegLedger]'
    # Execution ids already entered into the ledgers, in arrival order (the
    # live push and the backfill overlap re-read deliver every execution).
    _ledger_exec_ids: dict[str, None]
    # ``seq`` of every execution of the symbol known to the ledgers, in
    # arrival order: a position view stamped with one of them may close an
    # interval (its last transaction is known).
    _ledger_exec_seqs: dict[int, None]
    # Open execution batches (one push, one backfill window): the ledgers
    # judge once the whole batch is entered.
    _ledger_hold: int
    # Foreign order ids (or execution ids) already reported as a close of
    # the run's share: one report per foreign order.
    _reported_close_orders: set[str]
    # ``positionIdx`` -> ``(seq, execTime)`` of the own execution that gave
    # the run its current share on the leg; absent when the run holds none
    # there or the start is not known (a restart). A position view older
    # than it cannot set the bare trading-stop baseline.
    _share_start: dict[int, tuple[int, int]]
    # ``positionIdx`` -> venue time (ms) from which the run is proven to hold
    # its current share on the leg, when the own execution that started it
    # is not known (:attr:`_share_start` absent): the adoption baseline's
    # floor after a restart. Dropped when the share's side changes.
    _share_held_since: dict[int, int]
    # Local wall-clock time (epoch ms) this plugin instance was created: no
    # instant this process records is earlier, and no instant an earlier
    # process of the run recorded is much later
    # (:meth:`~_EventStreamMixin._venue_clock_bounds`).
    _process_started_ms: int
    # The local monotonic time (seconds) of the same moment.
    _process_started_mono: float
    # Foreign TP/SL orders already judged (reported or logged): venue order
    # id -> ``(quantity, trigger price)`` of the newest verdict, ``None`` once
    # reported. Restored from the journal on first use; ``None`` before.
    _foreign_tpsl_judged: dict[str, tuple[float | None, float | None] | None] | None = None
    # Foreign partial TP/SL orders seen resting on a leg the run holds a
    # share of, awaiting the evidence of their verdict: venue order id ->
    # ``(newest order row, wall-clock time first seen)``.
    _pending_tpsl_orders: dict[str, tuple[dict, float]]
    # ``positionIdx`` -> wall-clock time the newest position view of the leg
    # the ledger holds was taken (a push's arrival, a REST read's start).
    _leg_view_at: dict[int, float]
    # ``positionIdx`` -> the newest position row of the leg seen (by ``seq``,
    # then arrival). An own execution booked after the view of the position
    # it built sets the bare trading-stop baseline from it
    # (:meth:`_note_share_start`): the venue pushes ``position`` and
    # ``execution`` as separate frames, in either order.
    _leg_last_view: dict[int, dict]
    # Legs whose current share an own execution started before any view of
    # the position it built arrived, the trading stop still unguarded then:
    # the first such view may reach the guard only after the bot's own
    # attach, and shows the venue as it stood before it
    # (:meth:`_precede_own_trading_stop`).
    _share_unviewed: set[int]
    # Wall-clock epoch-ms of the latest private-stream open whose outage
    # window the execution backfill has not re-read yet; ``None`` once it
    # has. A stream outage loses position views and executions alike, so
    # the ledgers prove no interval meanwhile (``LegLedger.advance``). Class
    # default because the runtime ``__init__`` does not assign it.
    _ledger_stream_opened_ms: int | None = None
    # Credit the own execution being booked took from the ledger
    # (``_ledger_reduce_credit`` / ``_ledger_entry_credit``), summed over its
    # fill slices for its ledger entry.
    _ledger_credit_taken: float = 0.0
    # Native fail-safe (failsafe.py): the layers of every position's trading
    # stop (the exits' levels and the fail-safe components merged into it),
    # restored from the journal on first use and rebuilt if ``store_ctx`` is
    # replaced. Class defaults because the runtime ``__init__`` does not
    # assign them.
    _trading_stop_layers_instance: 'dict[int, TradingStopLayers] | None' = None
    _trading_stop_layers_store: 'RunContext | None' = None
    # Whether the run's trading stops predate the layers (an earlier plugin
    # version wrote them): a position without layers then takes its owner
    # levels from the live bracket-ownership rows.
    _trading_stop_layers_legacy: bool = False
    # How many exit writes took an owner layer in this process, across every
    # position and every layers object: the id of the newest one
    # (:attr:`~pynecore_bybit.failsafe.TradingStopLayers.owner_write`), so a
    # write of a position gone since never passes for one of the next.
    _owner_writes_seq: int = 0
    # positionIdx -> the parents whose stops its journalled layers hold
    # suspended: the committed state the engine is told, restored with the
    # layers (``_failsafe_withheld_journal``).
    _failsafe_withheld_journalled: 'dict[int, frozenset[str]] | None' = None
    # Changes of ``_failsafe_withheld_journalled`` journalled inside the open
    # plugin write span (:meth:`_journal_transaction`), applied when the
    # outermost span commits and discarded on a rollback; ``None`` outside a
    # span.
    _failsafe_withheld_staged: 'dict[int, frozenset[str]] | None' = None
    # positionIdx -> parent ref -> (the time (ms) its stop stopped standing,
    # the flat view's ``updatedTime`` or None), for the parents whose stand
    # records a teardown of the position's layers has yet to close in a
    # committed write (``_trading_stop_teardowns``): the layers left memory
    # first, the reconcile pass retries; reset with the layers.
    _trading_stop_teardowns_instance: 'dict[int, dict[str, tuple[int, int | None]]] | None' = None
    # Parent ref -> (its own stop and trailing, the ones the venue carries)
    # last logged as differing; created on first use.
    _failsafe_cover_noted_instance: 'dict[str, tuple] | None' = None
    # positionIdx -> the lock a fail-safe write of the position's trading
    # stop holds from its merge to its settlement; created on first use.
    _trading_stop_locks_instance: 'dict[int, asyncio.Lock] | None' = None
    # Protection key -> the event its waiters for no own write in flight
    # await (protection.py); created on first use.
    _protection_idle_events_instance: 'dict[str, asyncio.Event] | None' = None

    # ------------------------------------------------------------------
    # Bybit-private cross-mix-in method surface.
    # Implementation lives in one of the mix-ins; declared here so other
    # mix-ins can call ``self.<name>(...)`` without analyser warnings.
    # ------------------------------------------------------------------

    # --- REST core (rest.py) ---
    @abstractmethod
    def __call__(self, endpoint: str, params: dict[str, _JsonScalar] | None = None, *,
                 method: str = 'get', body: dict[str, _JsonScalar] | None = None,
                 auth: bool = False) -> dict: ...

    @abstractmethod
    async def _call(self, endpoint: str, params: dict[str, _JsonScalar] | None = None, *,
                    method: str = 'get', body: dict[str, _JsonScalar] | None = None,
                    auth: bool = False) -> dict: ...

    @abstractmethod
    def _lease_http_client(self) -> 'httpx.Client': ...

    @abstractmethod
    def _release_http_client(self, client: 'httpx.Client') -> None: ...

    @abstractmethod
    def _sign_headers(self, payload: str, recv_window_ms: int) -> dict[str, str]: ...

    @abstractmethod
    def _close_http_client(self) -> None: ...

    # --- Instrument resolution (provider.py) ---
    @abstractmethod
    def _fetch_instrument(self, category: str, symbol: str) -> 'InstrumentInfo | None': ...

    @abstractmethod
    def _resolve_market(self, symbol: str) -> 'InstrumentInfo': ...

    @abstractmethod
    def _get_market(self) -> 'InstrumentInfo': ...

    # --- Live streaming (live_provider.py) ---
    @abstractmethod
    def _on_ws_message(self, data: dict) -> None: ...

    @abstractmethod
    async def _on_ws_closed(self) -> None: ...

    @abstractmethod
    async def _feed_watchdog_loop(self) -> None: ...

    @abstractmethod
    def _enqueue_closed(self, queue: 'asyncio.Queue[OHLCV | None]', bar: OHLCV) -> None: ...

    # --- Broker lifecycle (state.py) ---
    @abstractmethod
    def _spot_market(self) -> 'InstrumentInfo': ...

    @abstractmethod
    def _broker_market(self) -> 'InstrumentInfo': ...

    @abstractmethod
    async def _ensure_broker_started(self) -> None: ...

    @abstractmethod
    async def _fetch_wallet_coin(self, coin: str) -> dict: ...

    @abstractmethod
    async def call_api(
            self, endpoint: str, params: dict[str, _JsonScalar] | None = None, *,
            method: str = 'get', body: dict[str, _JsonScalar] | None = None,
            auth: bool = False,
    ) -> dict: ...

    @abstractmethod
    async def fetch_wallet_coin(self, coin: str) -> dict: ...

    @abstractmethod
    def owns_order_link_id(self, link_id: str) -> bool: ...

    # --- Restart recovery (recovery.py) ---
    @abstractmethod
    async def _recover_in_flight_submissions(self) -> None: ...

    @abstractmethod
    async def _recovery_open_order_ids(
            self, market: 'InstrumentInfo',
    ) -> 'tuple[set[str], bool]': ...

    @abstractmethod
    async def _recovery_open_orders(
            self, market: 'InstrumentInfo',
    ) -> 'tuple[dict[str, Decimal], bool]': ...

    @abstractmethod
    async def _open_order_rows(
            self, market: 'InstrumentInfo',
    ) -> 'tuple[list[dict], bool]': ...

    @abstractmethod
    async def _order_executions(
            self, market: 'InstrumentInfo', order_id: str, from_ms: int,
            until_ms: int | None = None, *, order_link_id: str | None = None,
    ) -> 'tuple[list[dict], bool]': ...

    @abstractmethod
    async def _recovery_fill_ids(
            self, market: 'InstrumentInfo', order_id: str, from_ms: int,
            until_ms: int | None = None,
    ) -> 'tuple[set[str], float, bool, list[dict]]': ...

    @abstractmethod
    def _inverse_order_to_base(self, order: 'ExchangeOrder') -> 'ExchangeOrder': ...

    # --- Linear position path (positions.py) ---
    @abstractmethod
    async def _detect_position_mode(self, market: 'InstrumentInfo') -> str: ...

    @abstractmethod
    async def _fetch_position_rows(self, market: 'InstrumentInfo') -> list[dict]: ...

    @staticmethod
    @abstractmethod
    def _position_row_size(row: dict) -> float: ...

    @staticmethod
    @abstractmethod
    def _position_row_index(row: dict) -> int: ...

    @staticmethod
    @abstractmethod
    def _position_row_updated_ms(row: dict) -> int: ...

    @abstractmethod
    def _run_owned_signed_size(self) -> float: ...

    @abstractmethod
    def _ingest_position_sizes(self, rows: list[dict]) -> None: ...

    @abstractmethod
    def _deriv_is_flat(self) -> bool: ...

    @abstractmethod
    async def _unbooked_venue_stop_executions(
            self, market: 'InstrumentInfo', floor_ms: int,
    ) -> list[dict]: ...

    @abstractmethod
    def _ownership_wire_qty(
            self, row: 'OrderRow', market: 'InstrumentInfo', exec_price: float,
    ) -> float: ...

    @abstractmethod
    def _baseline_entry_rows(self) -> 'list[OrderRow]': ...

    @abstractmethod
    async def _unbooked_venue_closeouts(
            self, market: 'InstrumentInfo', floor_ms: int,
    ) -> list[dict]: ...

    @abstractmethod
    async def _fetch_deriv_position(
            self, market: 'InstrumentInfo',
    ) -> 'ExchangePosition | None': ...

    @abstractmethod
    async def _venue_exposure_to_close(
            self, market: 'InstrumentInfo', close_side: str,
    ) -> 'tuple[Decimal, float] | None': ...

    @abstractmethod
    def _inverse_seed_net(self, rows: list[dict]) -> None: ...

    @abstractmethod
    def _inverse_core_size(self, side: str, contracts: float, avg_price: float) -> float: ...

    @abstractmethod
    def _apply_inverse_fill(self, side: str, contracts: float, base: float) -> None: ...

    @abstractmethod
    def _net_inverse_mirror(self, side: str, contracts: float) -> None: ...

    # PositionPort transport primitives (hedge-mode one-way emulation) —
    # declared on the base so ``position_port = self`` satisfies the core
    # Protocol from any mix-in (the cTrader plugin's pattern).
    @abstractmethod
    async def fetch_raw_positions(self, symbol: str) -> 'list[PositionLeg]': ...

    @abstractmethod
    async def get_volume_quantizer(
            self, symbol: str,
    ) -> 'Callable[[float], int]': ...

    @abstractmethod
    async def close_leg(
            self, symbol: str, leg_id: str, volume: int, coid: str,
    ) -> None: ...

    @abstractmethod
    async def close_leg_executed(
            self, symbol: str, leg_id: str, coids: 'Sequence[str]', since_ms: int,
    ) -> int | None: ...

    @abstractmethod
    async def reject_out_of_range(
            self, envelope: 'DispatchEnvelope', qty: float,
    ) -> None: ...

    @abstractmethod
    async def place_leg(
            self, envelope: 'DispatchEnvelope', qty: float,
    ) -> 'list[ExchangeOrder]': ...

    @abstractmethod
    async def amend_bracket(
            self, symbol: str, leg_id: str, *,
            side: str,
            tp_price: float | None,
            sl_price: float | None,
            trail_offset: float | None,
            qty: float,
            coid: str,
    ) -> bool | None: ...

    @abstractmethod
    async def bracket_matches(
            self, symbol: str, leg_id: str, *,
            side: str,
            tp_price: float | None,
            sl_price: float | None,
            trail_offset: float | None,
            qty: float,
    ) -> bool | None: ...

    # --- Execution internals (execution.py) ---
    @abstractmethod
    def _record_identity(self, coid: str, *, pine_id: str | None,
                         from_entry: str | None, leg_type: LegType,
                         qty: float) -> None: ...

    @abstractmethod
    def _resolve_identity(
            self, order_link_id: str | None, order_id: str | None,
    ) -> 'tuple[str | None, str | None, LegType | None]': ...

    @staticmethod
    @abstractmethod
    def _row_identity(row: 'OrderRow') -> 'tuple[str | None, str | None, LegType | None]': ...

    @abstractmethod
    def _queue_inherited_spot_fills(
            self, untaken: 'Sequence[SpotExecutionRow]', market: 'InstrumentInfo',
    ) -> None: ...

    @abstractmethod
    def _own_order_link_id(self, order_link_id: str | None, order_id: str | None) -> str: ...

    @abstractmethod
    def _core_client_order_id(self, order_link_id: str | None) -> str | None: ...

    @abstractmethod
    def _deliver_owed_terminal_event(
            self, coid: str, readback: dict, event_type: str | None,
    ) -> dict | None: ...

    @abstractmethod
    def _order_lifecycle_event(
            self, entry: dict, event_type: str, coid: str,
            identity: 'tuple[str | None, str | None, LegType | None]',
            market: 'InstrumentInfo', *, seen: float | None = None,
    ) -> 'OrderEvent': ...

    @abstractmethod
    def _inherited_fill_event(
            self, row: 'OrderRow', entry: dict, market: 'InstrumentInfo',
    ) -> 'OrderEvent | None': ...

    @abstractmethod
    def _translate_executions(
            self, frame: dict, market: 'InstrumentInfo',
    ) -> 'list[OrderEvent]': ...

    @abstractmethod
    def _backfill_one_execution(
            self, entry: dict, market: 'InstrumentInfo',
    ) -> 'list[OrderEvent]': ...

    @abstractmethod
    def _book_execution_once(
            self, exec_id: str, entry: dict, market: 'InstrumentInfo', *, coid: str,
            pine_id: str | None, from_entry: str | None,
            leg_type: LegType | None,
            claims: 'list[tuple[str, str | None, LegType, float]]',
            audit: 'list[tuple[str, str | None, str | None, dict]] | None' = None,
    ) -> 'list[OrderEvent]': ...

    @abstractmethod
    async def _drain_deriv_exec_window(
            self, market: 'InstrumentInfo', start_ms: int, end_ms: int,
    ) -> tuple[list[dict], bool]: ...

    @abstractmethod
    def _close_entry_rows_when_flat(self, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _bracket_handover_records(self) -> dict[str, dict]: ...

    @abstractmethod
    def _settle_bracket_handovers(
            self, idx: int, carried: 'Triple | None', *, until_ms: int | None = None,
            replacement: 'OrderRow | None' = None,
    ) -> None: ...

    @abstractmethod
    def _settle_bracket_handovers_logged(
            self, idx: int, carried: 'Triple | None', *, replacement_coid: str | None = None,
            until_ms: int | None = None,
    ) -> None: ...

    @abstractmethod
    def _venue_proved_bare(self, idx: int) -> None: ...

    @abstractmethod
    def _trading_stop_write_records(self) -> dict[str, dict]: ...

    @abstractmethod
    def _open_trading_stop_write(
            self, idx: int, fields: tuple[bool, bool, bool], owners: 'Sequence[OrderRow]',
            prior: 'TradingStopPrior | None' = None,
    ) -> tuple[int, int] | None: ...

    @abstractmethod
    def _trading_stop_prior_state(
            self, idx: int, rewritten: 'Sequence[OrderRow]' = (),
    ) -> 'TradingStopPrior | None': ...

    @abstractmethod
    def _answer_trading_stop_write(self, opened: tuple[int, int] | None) -> None: ...

    @abstractmethod
    def _drop_trading_stop_write(self, opened: tuple[int, int] | None) -> None: ...

    @abstractmethod
    def _settle_bracket_handovers_by_view(
            self, idx: int, row: dict, gone: bool, market: 'InstrumentInfo',
            read_started_at: float | None, read_started_mono: float | None,
    ) -> None: ...

    # --- Order-history read (history.py) ---
    @abstractmethod
    def _queue_inherited_closes(self, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _hand_over_failed_pass(self, start: int, events: 'list[OrderEvent]') -> None: ...

    @abstractmethod
    def _persist_leg_row(
            self, coid: str, *, market: 'InstrumentInfo', side: str,
            qty: 'Decimal', intent_key: str | None, extras: dict,
            from_entry: str | None = None,
            sl_level: float | None = None, tp_level: float | None = None,
    ) -> None: ...

    @abstractmethod
    def _confirm_row(self, coid: str, order_id: str, extras: dict) -> None: ...

    @abstractmethod
    def _mark_dispatch_failure(self, coid: str, exc: Exception) -> None: ...

    @abstractmethod
    async def _order_post(self, endpoint: str, body: dict[str, _JsonScalar], *,
                          coid: str, context: str) -> dict: ...

    @abstractmethod
    async def _lookup_order_by_coid(self, coid: str) -> dict | None: ...

    @abstractmethod
    def _duplicate_original_is_spent(self, coid: str, existing: dict) -> bool: ...

    # --- Runtime reconcile (reconcile.py) ---
    @abstractmethod
    async def _confirm_lookup(
            self, market: 'InstrumentInfo', coid: str,
    ) -> 'tuple[dict | None, bool]': ...

    @abstractmethod
    def _inverse_anchor_for(self, coid: str, *,
                            fallback: 'float | None' = None) -> 'Decimal | None': ...

    @abstractmethod
    def _entry_coid_for(self, from_entry: str) -> str | None: ...

    @abstractmethod
    def _inverse_fill_anchor(
            self, coid: str, *, from_entry: 'str | None', side: str,
            contracts: float, exec_price: float, reducing: bool,
    ) -> 'Decimal': ...

    @staticmethod
    @abstractmethod
    def _quantize_or_skip(market: 'InstrumentInfo', qty: float, *,
                          intent_key: str, label: str) -> 'Decimal': ...

    @abstractmethod
    def _preflight_order(self, market: 'InstrumentInfo', qty: 'Decimal', *,
                         is_market: bool, price: 'Decimal | None',
                         intent_key: str, label: str) -> None: ...

    # --- Direct private account observation (events.py) ---
    @abstractmethod
    def soak_subscribe_account_updates(
            self, callback: 'Callable[[dict], None]',
    ) -> 'Callable[[], None]': ...

    @abstractmethod
    async def soak_wait_account_updates_started(self) -> None: ...

    @abstractmethod
    def soak_set_account_update_task(self, task: 'asyncio.Task[None]') -> None: ...

    @abstractmethod
    async def soak_close_account_updates(self) -> None: ...

    @abstractmethod
    def _publish_private_account_update(self, frame: dict) -> None: ...

    @abstractmethod
    async def _place_entry_order(
            self, envelope: 'DispatchEnvelope', intent: 'EntryIntent',
            market: 'InstrumentInfo', qty: 'Decimal',
            anchor: 'Decimal | None' = None,
    ) -> 'list[ExchangeOrder]': ...

    # --- Disappearance detection (reconcile.py) ---
    @abstractmethod
    async def _reconcile_disappearance(
            self, market: 'InstrumentInfo', position_rows: list[dict] | None,
    ) -> 'list[OrderEvent]': ...

    @abstractmethod
    async def _resolve_parked_dispatches(self, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    async def _note_unbooked_market_entries(self, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _note_unbooked_fills(
            self, row: 'OrderRow', order_id: str, cum_exec: 'Decimal',
    ) -> None: ...

    @abstractmethod
    def _clear_fill_recovery(self, coid: str) -> None: ...

    @abstractmethod
    def _journal_transaction(self) -> 'AbstractContextManager[None]': ...

    @abstractmethod
    def _journal_fill_recovery_done(
            self, coid: str, order_id: str, cum_exec: 'Decimal', **payload: object,
    ) -> None: ...

    @abstractmethod
    def _durable_fill_recovery_targets(self) -> 'dict[str, tuple[str, Decimal]]': ...

    @abstractmethod
    async def _settle_cancelled_entries(
            self, market: 'InstrumentInfo', events: 'list[OrderEvent]',
    ) -> None: ...

    # --- External-intervention detection (protection.py) ---
    @abstractmethod
    def _expect_protection(
            self, key: str, levels: 'ProtectionLevels', *,
            row_coid: str | None, protects: str | None = None,
    ) -> int: ...

    @abstractmethod
    def _settle_protection(
            self, key: str, confirmed: 'ProtectionLevels | None', *,
            rejected: 'ProtectionLevels | None' = None, write: int | None = None,
    ) -> bool: ...

    @abstractmethod
    def _forget_protection(self, key: str, *, flat_venue_ms: int | None = None) -> None: ...

    @abstractmethod
    def _forget_trading_stop_if_flat(self, side: str) -> None: ...

    @abstractmethod
    def _guard_cleared_trading_stop(self, key: str, idx: int) -> None: ...

    @abstractmethod
    def _note_share_start(
            self, entry: dict, before: dict[int, float], after: dict[int, float],
            market: 'InstrumentInfo',
    ) -> None: ...

    @abstractmethod
    def _baseline_started_shares(self) -> None: ...

    @abstractmethod
    def _ledger_state_snapshot(self) -> 'LedgerSnapshot': ...

    @abstractmethod
    def _restore_ledger_state(self, snapshot: 'LedgerSnapshot') -> None: ...

    @abstractmethod
    def _note_share_held_since(self, since_ms: int, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _observe_foreign_tpsl_order(
            self, entry: dict, market: 'InstrumentInfo',
    ) -> None: ...

    @abstractmethod
    def _trading_stop_write_owner(self, leg_id: str, coid: str) -> tuple[str | None, bool]: ...

    @abstractmethod
    def _attached_bracket_rows(self, leg_id: str, coid: str) -> list['OrderRow']: ...

    @abstractmethod
    def _trading_stop_origin_unproven(self, idx: int) -> bool: ...

    # --- Native fail-safe stop (failsafe.py) ---
    @abstractmethod
    async def _await_failsafe_writes(self, idx: int) -> None: ...

    @abstractmethod
    def _owner_trading_stop(
            self, idx: int, market: 'InstrumentInfo', owner: 'Triple', *,
            protects: str | None, row_coid: str | None,
    ) -> 'OwnerWrite': ...

    @abstractmethod
    def _owner_trading_stop_refused(self, idx: int, write: 'OwnerWrite') -> None: ...

    @abstractmethod
    def _owner_write_holds(self, idx: int, write: int) -> bool: ...

    @abstractmethod
    def _owner_layer_write(self, idx: int) -> int: ...

    @abstractmethod
    def _owner_write_ended(self, idx: int, write: int) -> None: ...

    @abstractmethod
    def _owner_layer_levels(self, idx: int) -> 'Triple | None': ...

    @abstractmethod
    def _put_back_owner_layer(
            self, idx: int, rows: 'Callable[[], Triple | None]',
    ) -> 'Triple | None': ...

    @abstractmethod
    def _trading_stop_merged_with(
            self, idx: int, market: 'InstrumentInfo', owner: 'Triple',
    ) -> 'Triple': ...

    @abstractmethod
    def _trading_stop_landed(
            self, idx: int, merged: 'Triple', key: str, owner: 'Triple',
    ) -> None: ...

    @abstractmethod
    def _trading_stop_taken(
            self, idx: int, merged: 'Triple', key: str, owner: 'Triple', current: bool,
    ) -> None: ...

    @abstractmethod
    def _trading_stop_outcome_unknown(self, idx: int) -> None: ...

    @staticmethod
    @abstractmethod
    def _trading_stop_body(
            market: 'InstrumentInfo', idx: int, merged: 'Triple', *,
            owner: 'Triple' = (None, None, None),
            owner_wire: tuple[str | None, str | None, str | None] = (None, None, None),
    ) -> dict: ...

    @abstractmethod
    def _drop_trading_stop_layers_of_key(self, key: str, *,
                                         flat_venue_ms: int | None = None) -> None: ...

    @abstractmethod
    def _commit_failsafe_withheld(self, changes: dict[int, frozenset[str]]) -> None: ...

    @abstractmethod
    def _failsafe_stop_label_at(
            self, entry: dict, exec_side: str,
    ) -> tuple[tuple[str, str | None] | None, bool]: ...

    @abstractmethod
    def _failsafe_stop_records(self) -> dict[str, dict]: ...

    @abstractmethod
    def _venue_clock_bounds(self, *venue_ms: int) -> 'VenueClockBounds': ...

    @abstractmethod
    def _failsafe_stop_label_within(
            self, entry: dict, exec_side: str, bounds: 'VenueClockBounds',
    ) -> tuple[tuple[str, str | None] | None, bool]: ...

    @abstractmethod
    def _failsafe_stop_may_stand(
            self, entry: dict, exec_side: str, leg: LegType, bounds: 'VenueClockBounds',
    ) -> bool: ...

    @abstractmethod
    def _held_entry_exposure(self) -> dict[str, float]: ...

    @abstractmethod
    def _scope_hedge_rows_to_run(self, rows: list[dict]) -> list[dict]: ...

    @staticmethod
    @abstractmethod
    def _row_owns_fired_field(row: 'OrderRow', leg: LegType) -> bool: ...

    @abstractmethod
    def _failsafe_ever_on_leg(self, idx: int) -> bool: ...

    @abstractmethod
    async def _retire_orphan_failsafe_components(
            self, market: 'InstrumentInfo', rows: list[dict],
    ) -> None: ...

    @abstractmethod
    async def _rearm_suspended_failsafe_components(
            self, market: 'InstrumentInfo', rows: list[dict],
    ) -> None: ...

    @abstractmethod
    def _feed_native_failsafe_observations(
            self, rows: list[dict], market: 'InstrumentInfo', *,
            read_started_at: float | None,
    ) -> None: ...

    @abstractmethod
    def _observe_exit_leg_push(
            self, entry: dict, coid: str, leg_type: LegType,
            market: 'InstrumentInfo',
    ) -> None: ...

    @abstractmethod
    def _observe_position_rows(
            self, rows: list[dict], market: 'InstrumentInfo', *,
            read_started_at: float | None, read_started_mono: float | None = None,
    ) -> None: ...

    @abstractmethod
    def _observe_entry_push(
            self, entry: dict, coid: str, market: 'InstrumentInfo',
    ) -> None: ...

    @abstractmethod
    def _observe_open_order_levels(
            self, orders: list[dict], market: 'InstrumentInfo', *,
            read_started_at: float,
    ) -> None: ...

    @abstractmethod
    async def _observe_resume_baseline(self, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _note_own_order_qty(self, coid: str, qty: float) -> None: ...

    @abstractmethod
    def _retract_own_order_qty(self, coid: str, qty: float) -> None: ...

    @abstractmethod
    def _note_external_execution(
            self, entry: dict, market: 'InstrumentInfo', *, ambiguous: bool,
    ) -> None: ...

    @abstractmethod
    def _note_non_trade_execution(self, entry: dict, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _note_own_execution(
            self, entry: dict, market: 'InstrumentInfo', *,
            reducing: bool, share: dict[int, float], credit: float = 0.0,
    ) -> None: ...

    @abstractmethod
    def _journal_leg_shares(self) -> dict[int, float]: ...

    @abstractmethod
    def _closed_leg(self, side: str) -> int: ...

    @abstractmethod
    def _ledger_advance(self, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _ledger_batch(self, market: 'InstrumentInfo') -> 'AbstractContextManager[None]': ...

    @abstractmethod
    def _note_ledger_seq(self, entry: dict, market: 'InstrumentInfo') -> None: ...

    @abstractmethod
    def _ledger_reduce_credit(
            self, entry: dict, side: str, qty: float, market: 'InstrumentInfo',
    ) -> float: ...

    @abstractmethod
    def _ledger_reduce_credit_open(
            self, entry: dict, side: str, market: 'InstrumentInfo',
    ) -> float: ...

    @abstractmethod
    def _ledger_entry_credit_due(self, entry: dict, market: 'InstrumentInfo') -> bool: ...

    @abstractmethod
    def _ledger_entry_credit(
            self, entry: dict, side: str, qty: float, journal_before: float,
            market: 'InstrumentInfo',
    ) -> float: ...

    @abstractmethod
    def _take_persisted_ledger_credits(
            self, reduces: list[tuple[str, float, list[dict]]], tolerance: float,
    ) -> list[tuple[str, float, list[tuple[dict, float]]]]: ...

    @abstractmethod
    def _sweep_waits_for_ledger(self) -> bool: ...

    @abstractmethod
    def _record_position_views(self, rows: list[dict]) -> None: ...

    @abstractmethod
    def _position_view_superseded(self, idx: int, row: dict) -> bool: ...

    # --- Entry-row ownership (events.py) ---
    @abstractmethod
    def _net_entry_row(self, row: 'OrderRow', consumed: float) -> None: ...

    @abstractmethod
    def _reduce_entry_ownership(self, side: str, qty: float) -> None: ...

    @abstractmethod
    def _retire_cancelled_row(
            self, coid: str, venue_cum_exec: float | None = None,
            order_id: str | None = None, venue_status: str | None = None,
    ) -> None: ...

    @abstractmethod
    def _journal_close_ending(
            self, coid: str, venue_status: str, venue_cum_exec: float | None,
    ) -> None: ...
