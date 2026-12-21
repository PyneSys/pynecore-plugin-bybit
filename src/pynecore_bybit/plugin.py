"""Bybit v5 integration for PyneCore.

Implementation follows the plan in
``docs/pynecore/plugin-system/broker/bybit-broker-plan.md`` — a thin
``httpx`` + ``websockets`` client over the Bybit v5 Open API (no vendor
SDK), composed from concern-scoped mix-ins on top of a shared
:class:`._base._BybitBase`, mirroring the Capital.com / cTrader layout.

The provider side serves historical OHLCV download, ``SymInfo`` synthesis
and live WebSocket kline streaming for the ``spot``, ``linear`` and
``inverse`` categories. The broker side covers spot (M2), linear (M3) and
inverse (M4) order execution — entries, SOFTWARE exit brackets, cancels,
in-place amends, the private order/execution/position event stream, the
core spot-inventory integration on spot and the venue position model
(with hedge-mode one-way emulation on linear) on the derivatives; inverse
maps the Pine base denomination onto whole-USD contracts at dispatch.
"""
import asyncio
import os
import threading
from pathlib import Path
from time import monotonic, time as epoch_time

from pynecore.core.broker.parked_dispatch import ParkedDispatchResolver

from ._base import _BybitBase
from .config import BybitConfig
from .events import _EventStreamMixin
from .execution import _ExecutionMixin
from .failsafe import _FailsafeMixin
from .history import _OrderHistoryMixin
from .hosts import resolve_hosts
from .live_provider import _LiveProviderMixin
from .positions import _PositionsMixin
from .protection import _ProtectionMixin
from .provider import _ProviderMixin
from .reconcile import (
    _PARKED_DISPATCH_GRACE_S,
    _PARKED_DISPATCH_MISSES_TO_REJECT,
    _ReconcileMixin,
    logger as reconcile_logger,
)
from .recovery import _RecoveryMixin
from .rest import _RestMixin
from .state import _StateMixin

__all__ = [
    'Bybit',
]


class Bybit(
    _EventStreamMixin,
    _OrderHistoryMixin,
    _ExecutionMixin,
    _ReconcileMixin,
    _FailsafeMixin,
    _ProtectionMixin,
    _RecoveryMixin,
    _PositionsMixin,
    _StateMixin,
    _LiveProviderMixin,
    _ProviderMixin,
    _RestMixin,
    _BybitBase,
):
    """Bybit v5 plugin for PyneCore.

    Provides historical OHLCV download, ``SymInfo`` and live WebSocket
    market-data streaming for Bybit spot, linear and inverse instruments,
    plus live spot and linear order execution over the same key pair.
    Spot pairs use the plain symbol (``BTCUSDT``), perpetuals the ``.P``
    suffix (``BTCUSDT.P``), dated futures their native Bybit name.

    Spot execution integrates the core spot-inventory layer: the plugin
    exposes a :class:`~pynecore.core.broker.spot_inventory.SpotInventoryPort`
    over ``/v5/execution/list`` + ``/v5/account/wallet-balance`` and the
    core :class:`~pynecore.core.broker.spot_inventory.SpotInventoryManager`
    owns the fill ledger, the balance invariant and the position
    synthesis. Derivative execution reads the venue's native position
    object (``/v5/position/list`` + the private ``position`` topic); a
    one-way account runs the netting-native path, a hedge account opts
    into the core one-way emulation through the plugin's ``PositionPort``
    on linear (inverse requires one-way mode). Inverse quantities are
    Pine-base-denominated and map onto whole-USD contracts at dispatch.
    Order idempotency is exchange-native via ``orderLinkId``.
    """

    def __init__(self, *, symbol: str | None = None, timeframe: str | None = None,
                 ohlcv_dir: Path | None = None, config: BybitConfig | None = None):
        """
        :param symbol: The Bybit symbol in user-facing notation.
        :param timeframe: The timeframe in TradingView format.
        :param ohlcv_dir: The directory to save OHLCV data.
        :param config: Pre-loaded :class:`BybitConfig` instance.
        """
        super().__init__(symbol=symbol, timeframe=timeframe,
                         ohlcv_dir=ohlcv_dir, config=config)
        # Explicit raise instead of ``assert``: the check is a startup
        # config-contract gate and must survive ``python -O``.
        if not isinstance(self.config, BybitConfig):
            raise TypeError(
                f"BybitConfig is required, got {type(self.config).__name__}"
            )
        # Per-process endpoint overrides (a proxy in front of the venue):
        # the environment wins over the config file so one bot process can
        # be redirected without touching the shared plugin config.
        self._hosts = resolve_hosts(
            self.config.region,
            demo=self.config.demo,
            rest_host=os.environ.get("PYNE_BYBIT_REST_HOST") or self.config.rest_host,
            ws_public_host=os.environ.get("PYNE_BYBIT_WS_PUBLIC_HOST") or self.config.ws_public_host,
            ws_private_host=os.environ.get("PYNE_BYBIT_WS_PRIVATE_HOST") or self.config.ws_private_host,
        )

        # REST state (built lazily by ``_RestMixin``).
        self._http_client = None
        self._http_lock = threading.Lock()
        self._http_leases = {}

        # Instrument resolution caches.
        self._instruments = {}
        self._market = None
        self._market_symbol = None

        # Live streaming state (set on connect by ``_LiveProviderMixin``).
        self._public_ws = None
        self._update_queue = None
        self._latest_snapshot = None
        self._data_ready = None
        self._watchdog_task = None
        self._last_closed_bar_ts = None
        self._last_price = None

        # Broker state (driven by the state/execution/events mix-ins).
        self._private_ws = None
        self._private_events = None
        self._private_account_update_subscribers = set()
        self._private_account_updates_started = asyncio.Event()
        self._soak_account_update_task = None
        self._pre_adoption_frames = []
        self._spot_manager = None
        self._spot_port = None
        self._broker_started = False
        self._broker_start_lock = asyncio.Lock()
        self._order_identity = {}
        self._seen_exec_ids = set()
        self._parked_resolver = ParkedDispatchResolver(
            venue="Bybit", log=reconcile_logger,
            grace_s=_PARKED_DISPATCH_GRACE_S,
            misses_to_reject=_PARKED_DISPATCH_MISSES_TO_REJECT,
        )
        self._unbooked_fill_orders = {}
        self._fill_recovery_staged = None
        self._market_entries_checked = set()
        self._created_order_ids = set()
        self._dispatch_qty = {}
        self._filled_cum = {}
        self._undelivered_fill_ids = {}
        self._inherited_fill_events = []
        self._startup_retired_rows = []
        self._inherited_inverse_mirror = None
        self._event_outbox = []
        self._owed_terminal_restored = False
        self._spot_bookings_pending = {}
        self._share_baselines_due = []
        self._wire_anchor = {}
        self._inverse_net_contracts = 0.0
        self._inverse_net_base = 0.0
        self._position_mode = None
        self._deriv_sizes = None
        self._last_own_fill_ms = 0
        self._deriv_snapshot_ms = 0
        self._disappearance = None
        self._protected_sides = {}
        self._protection_writes = {}
        self._protection_writes_mono = {}
        self._protection_write_ids = {}
        self._netting_attaches_out = {}
        self._netting_attach_landed = {}
        self._netting_attach_rollbacks = {}
        self._netting_attach_seq = 0
        self._netting_deferred_put_backs = {}
        self._own_order_qtys = {}
        self._qty_mismatches = {}
        self._qty_reported = set()
        self._qty_cut_logged = {}
        self._qty_rebaseline_pending = set()
        self._qty_rebaselined = set()
        self._leg_ledgers = {}
        self._ledger_exec_ids = {}
        self._ledger_exec_seqs = {}
        self._ledger_hold = 0
        self._reported_close_orders = set()
        self._share_start = {}
        self._process_started_ms = int(epoch_time() * 1000)
        self._process_started_mono = monotonic()
        self._share_held_since = {}
        self._pending_tpsl_orders = {}
        self._leg_view_at = {}
        self._leg_last_view = {}
        self._share_unviewed = set()
