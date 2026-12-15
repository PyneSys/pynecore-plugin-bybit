"""
@pyne

The native fail-safe stop of an engine-driven partial bracket on Bybit linear
and inverse: the actuator writes it as the position's ``tpslMode=Full``
trading stop, merged with the levels the whole-row exits keep on the same
position, under the protection guard; the reconcile feed reports back the
fail-safe component the venue carries, so a restart-replayed parent confirms
and a moved stop is still judged an external edit.
"""
import asyncio
import contextlib
import logging
import threading
import time
from collections.abc import Callable
from types import SimpleNamespace

import pytest

from pynecore import lib
from pynecore.core.broker import storage as storage_module
from pynecore.core.broker.exceptions import (
    BracketAttachAfterFillRejectedError,
    ExchangeOrderRejectedError,
    OrderDispositionUnknownError,
    OrderSkippedByPlugin,
    VenueWritesQuarantinedError,
)
from pynecore.core.broker.models import (
    INTENT_KEY_SEP,
    CancelIntent,
    DispatchEnvelope,
    EntryIntent,
    ExitIntent,
    LegType,
    OrderType,
    PositionLeg,
    QuarantineKind,
)
from pynecore.core.broker.native_failsafe_manager import (
    ENTRY_BLOCK_WITHHELD,
    FailsafeHealth,
    FailsafeObservation,
    FailsafeOwner,
    NativeBracketSnapshot,
    NativeFailsafeManager,
)
from pynecore.core.broker.one_way_emulator import OneWayEmulator
from pynecore.core.broker.position import BrokerPosition
from pynecore.core.broker.protection_guard import POSITION_PROTECTION_LEVELS_EXTRA
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.software_partial_bracket_engine import PartialBracketLeg
from pynecore.core.broker.storage import BrokerStore
from pynecore.core.broker.store_helpers import (
    ENTRY_KIND_POSITION,
    LEG_KIND_SL_PARTIAL,
    LEG_STATE_ARMED,
    LEG_STATE_CASCADED_CANCEL,
    create_bracket_ownership_row,
    create_engine_trigger_partial_leg_row,
    iter_active_bracket_ownerships,
    update_engine_trigger_partial_leg_state,
)
from pynecore.core.broker.sync_engine import OrderSyncEngine

import pynecore_bybit.events as events_module
import pynecore_bybit.execution as execution_module
import pynecore_bybit.failsafe as failsafe_module
import pynecore_bybit.positions as positions_module
import pynecore_bybit.protection as protection_module
import pynecore_bybit.rest as rest_module
from pynecore_bybit import Bybit, BybitConfig
from pynecore_bybit.exceptions import BybitAPIError, BybitConnectionError, BybitError
from pynecore_bybit.failsafe import (
    NATIVE_FAILSAFE_ORPHAN_EVENT,
    NATIVE_FAILSAFE_PUT_EVENT,
    TRADING_STOP_LAYERS_EVENT,
)
from pynecore_bybit.helpers import (
    BRACKET_ATTACH_ANSWER_MAX_MS,
    TRADING_STOP_WRITES_EVENT,
    BRACKET_HANDOVERS_EVENT,
    VENUE_CLOCK_LEAD_MAX_MS,
    VENUE_CLOCK_TRAIL_MAX_MS,
    VenueClockBounds,
    trading_stop_writes,
    bracket_lifetime_key,
    bracket_stood_since_ms,
    trading_stop_key,
    trading_stop_levels,
)
from pynecore_bybit.models import InstrumentInfo
from pynecore_bybit.positions import POSITION_MODE_HEDGE, POSITION_MODE_ONE_WAY


def main():
    """Dummy main to make this a valid Pyne script."""
    pass


# === Fixtures ==============================================================

def __test_helper_linear() -> InstrumentInfo:
    return InstrumentInfo(
        category='linear', symbol='BTCUSDT', base_coin='BTC', quote_coin='USDT',
        settle_coin='USDT', status='Trading', tick_size_str='0.10', tick_size=0.1,
        qty_step_str='0.001', qty_step=0.001, min_order_qty=0.001, min_order_amt=0.0,
        min_notional=5.0, max_limit_order_qty=1500.0, max_market_order_qty=150.0,
        contract_type='LinearPerpetual', delivery_time=None,
    )


def __test_helper_inverse() -> InstrumentInfo:
    return InstrumentInfo(
        category='inverse', symbol='BTCUSD', base_coin='BTC', quote_coin='USD',
        settle_coin='BTC', status='Trading', tick_size_str='0.50', tick_size=0.5,
        qty_step_str='1', qty_step=1.0, min_order_qty=1.0, min_order_amt=0.0,
        min_notional=1.0, max_limit_order_qty=1_000_000.0,
        max_market_order_qty=1_000_000.0, contract_type='InversePerpetual',
        delivery_time=None,
    )


def __test_helper_spot() -> InstrumentInfo:
    return InstrumentInfo(
        category='spot', symbol='BTCUSDT', base_coin='BTC', quote_coin='USDT',
        settle_coin='', status='Trading', tick_size_str='0.01', tick_size=0.01,
        qty_step_str='0.000001', qty_step=0.000001, min_order_qty=0.000048,
        min_order_amt=1.0, min_notional=0.0, max_limit_order_qty=100.0,
        max_market_order_qty=50.0, contract_type='', delivery_time=None,
    )


class _FailsafeFake(Bybit):
    """Bybit with canned REST answers and an in-request hook.

    ``responses`` are returned (or raised) in order. ``during`` maps an
    endpoint to a callable run inside the request, before the answer.
    """

    def __init__(self, market: InstrumentInfo, responses=None, *,
                 mode: str = POSITION_MODE_ONE_WAY, symbol: str = 'BTCUSDT.P'):
        super().__init__(config=BybitConfig(), symbol=symbol, timeframe='1')
        self._market = market
        self._broker_started = True
        self._position_mode = mode
        self.responses = list(responses or [])
        self.during: dict[str, Callable[[dict], object]] = {}
        self.calls: list = []
        self.quarantines: list = []
        self.on_unexpected_cancel = 'stop'
        self.quarantine_sink = (
            lambda reason, ctx, *, kind: self.quarantines.append((reason, ctx, kind))
        )

    def __call__(self, endpoint, params=None, *, method='get', body=None, auth=False):
        self.calls.append((endpoint, dict(params or {}), dict(body or {})))
        hook = self.during.get(endpoint)
        if hook is not None:
            hook(dict(body or {}))
        if not self.responses:
            raise AssertionError(f"Unexpected REST call: {endpoint} {params} {body}")
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def __test_helper_plugin(tmp_path, name: str, responses=None, *,
                         mode: str = POSITION_MODE_ONE_WAY,
                         market: InstrumentInfo | None = None) -> _FailsafeFake:
    plugin = _FailsafeFake(market or __test_helper_linear(), responses, mode=mode)
    store = BrokerStore(tmp_path / f"{name}.sqlite", plugin_name=plugin.plugin_name)
    identity = RunIdentity(strategy_id="failsafe", symbol=plugin._market.symbol,
                           timeframe="1", account_id=f"failsafe-{name}")
    plugin.store_ctx = store.open_run(identity, script_source="// failsafe")
    plugin._adoption_baselined = True
    return plugin


def __test_helper_restarted(plugin: _FailsafeFake, responses=None) -> _FailsafeFake:
    """A fresh plugin instance on the same journal (a process restart)."""
    fresh = _FailsafeFake(plugin._market, responses, mode=plugin._position_mode)
    fresh.store_ctx = plugin.store_ctx
    fresh._adoption_baselined = True
    return fresh


def __test_helper_entry(plugin, coid: str = 'entry-1', *, side: str = 'buy',
                        qty: float = 0.02, pine_id: str = 'Long') -> None:
    plugin.store_ctx.upsert_order(
        coid, symbol=plugin._market.symbol, side=side, qty=qty, filled_qty=qty,
        state='confirmed', intent_key=coid, pine_entry_id=pine_id,
        extras={'kind': ENTRY_KIND_POSITION},
    )


def __test_helper_stop_leg(plugin, parent: str = 'entry-1', *, coid: str = 'leg-sl',
                           pine_id: str = 'SL-part', from_entry: str = 'Long',
                           level: float = 90000.0) -> None:
    create_engine_trigger_partial_leg_row(
        plugin.store_ctx, coid=coid, symbol='BTCUSDT.P', side='sell', qty=0.01,
        intent_key=f'{pine_id}\x00{from_entry}', pine_entry_id=pine_id, from_entry=from_entry,
        leg_kind=LEG_KIND_SL_PARTIAL, leg_state=LEG_STATE_ARMED,
        parent_pine_entry_id=from_entry, parent_entry_dispatch_ref=parent,
        intent_partial_qty=0.01, trigger_level=level,
    )


def __test_helper_snapshot(stop: float | None, *, ref: str = 'entry-1', side: str = 'long',
                           profit: float | None = None, trailing: float | None = None,
                           generation: int = 1,
                           symbol: str = 'BTCUSDT.P') -> NativeBracketSnapshot:
    return NativeBracketSnapshot(
        parent_entry_dispatch_ref=ref, symbol=symbol, parent_side=side,
        stop_level=stop, profit_level=profit, trailing_stop=trailing, generation=generation,
    )


def __test_helper_publish(plugin, snapshot: NativeBracketSnapshot) -> None:
    actuator = plugin.publish_native_failsafe_sl
    assert actuator is not None
    asyncio.run(actuator(snapshot))


def __test_helper_bodies(plugin) -> list[dict]:
    return [body for endpoint, _, body in plugin.calls
            if endpoint == '/v5/position/trading-stop']


def __test_helper_levels(plugin) -> list[tuple[str, str, str]]:
    return [(body['takeProfit'], body['stopLoss'], body['trailingStop'])
            for body in __test_helper_bodies(plugin)]


def __test_helper_view(*, idx: int = 0, side: str = 'Buy', size: str = '0.02', tp: str = '0',
                       sl: str = '0', trail: str = '0', seq: int = 10,
                       symbol: str = 'BTCUSDT', category: str = 'linear') -> dict:
    return {
        'symbol': symbol, 'category': category, 'positionIdx': idx, 'side': side,
        'size': size, 'takeProfit': tp, 'stopLoss': sl, 'trailingStop': trail,
        'avgPrice': '100000', 'unrealisedPnl': '0', 'createdTime': '1752600000000',
        'updatedTime': str(1752600000000 + seq), 'seq': str(seq),
    }


def __test_helper_position(**view) -> dict:
    """The ``/v5/position/list`` answer the actuator reads before a write."""
    return {'list': [__test_helper_view(**view)]}


def __test_helper_push(plugin, *rows: dict) -> list:
    return plugin._translate_private_frame({'topic': 'position', 'data': list(rows)},
                                           plugin._market)


def __test_helper_kinds(plugin) -> list:
    return [kind for _, _, kind in plugin.quarantines]


def __test_helper_feed(plugin, rows: list[dict]) -> list[tuple]:
    """Run the reconcile feed over ``rows``; return what it reported."""
    seen: list[tuple] = []
    plugin.native_failsafe_observed_sink = (
        lambda ref, *, stop_level, profit_level, trailing_stop:
        seen.append((ref, stop_level, profit_level, trailing_stop))
    )
    plugin._feed_native_failsafe_observations(rows, plugin._market, read_started_at=None)
    return seen


def __test_helper_audits(plugin, kind: str) -> list:
    return [payload for _, _, _, payload
            in plugin.store_ctx.iter_events_by_kind_for_run_id(kind)]


def __test_helper_fire(exec_id: str = 'fs-1', *, qty: str = '0.02',
                       stop_type: str = 'StopLoss') -> dict:
    """A fired position stop: a market order with no ``orderLinkId``.

    It executed past the venue clock bound of a stop armed now, so no clock
    offset puts it before the arm.
    """
    return {
        'symbol': 'BTCUSDT', 'category': 'linear', 'execType': 'Trade',
        'execId': exec_id, 'orderId': f'venue-{exec_id}', 'orderLinkId': '',
        'side': 'Sell', 'execQty': qty, 'execPrice': '89990', 'execFee': '0',
        'execTime': str(int(time.time() * 1000) + VENUE_CLOCK_LEAD_MAX_MS + 1_000),
        'closedSize': qty,
        'stopOrderType': stop_type, 'createType': f'CreateBy{stop_type}', 'seq': '100',
    }


def __test_helper_executions(plugin, *fires: dict) -> list:
    return plugin._translate_private_frame({'topic': 'execution', 'data': list(fires)},
                                           plugin._market)


# === The actuator: account modes and categories ============================

def __test_one_way_linear_write_is_the_full_position_stop__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "one-way", [__test_helper_position(), {}])
    __test_helper_entry(plugin)

    __test_helper_publish(plugin, __test_helper_snapshot(89999.96))

    assert __test_helper_bodies(plugin) == [{
        'category': 'linear', 'symbol': 'BTCUSDT', 'positionIdx': 0, 'tpslMode': 'Full',
        'takeProfit': '0', 'stopLoss': '90000', 'trailingStop': '0',
    }]
    # The write went through the guard: nothing in flight, the levels persist
    # on the parent's entry row, and the venue carrying them is not an edit.
    assert plugin._protection_writes['trading-stop:0'][0] == 0
    saved = (plugin.store_ctx.get_order('entry-1').extras or {})[POSITION_PROTECTION_LEVELS_EXTRA]
    assert saved['key'] == 'trading-stop:0'
    view = __test_helper_view(sl='90000')
    __test_helper_push(plugin, view)
    __test_helper_push(plugin, view)
    assert plugin.quarantines == []
    (audit,) = __test_helper_audits(plugin, NATIVE_FAILSAFE_PUT_EVENT)
    assert audit['sent'] is True and audit['position_idx'] == 0


@pytest.mark.parametrize('side, idx, venue_side, stop, wire', [
    ('long', 1, 'Buy', 90000.0, '90000'),
    ('short', 2, 'Sell', 110000.0, '110000'),
])
def __test_hedge_write_addresses_the_parent_side_leg__(tmp_path, side, idx, venue_side,
                                                       stop, wire):
    plugin = __test_helper_plugin(tmp_path, f"hedge-{side}", [
        __test_helper_position(idx=idx, side=venue_side), {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin, 'entry-1', side='buy' if side == 'long' else 'sell')

    __test_helper_publish(plugin, __test_helper_snapshot(stop, side=side))

    assert [(body['positionIdx'], body['tpslMode'], body['stopLoss'])
            for body in __test_helper_bodies(plugin)] == [(idx, 'Full', wire)]


def __test_inverse_write_is_a_price_level_on_the_one_way_position__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "inverse", [
        __test_helper_position(size='165', symbol='BTCUSD', category='inverse'), {}],
        market=__test_helper_inverse())
    # Inverse entry rows and the venue position hold whole contracts; the
    # stop is a price level.
    __test_helper_entry(plugin, qty=165.0)

    __test_helper_publish(plugin, __test_helper_snapshot(82000.3))

    assert __test_helper_bodies(plugin) == [{
        'category': 'inverse', 'symbol': 'BTCUSD', 'positionIdx': 0, 'tpslMode': 'Full',
        'takeProfit': '0', 'stopLoss': '82000.5', 'trailingStop': '0',
    }]


def __test_spot_has_no_actuator__():
    spot = _FailsafeFake(__test_helper_spot(), symbol='BTCUSDT')
    assert spot.publish_native_failsafe_sl is None
    assert _FailsafeFake(__test_helper_linear()).publish_native_failsafe_sl is not None


def __test_clear_on_retire_removes_only_the_failsafe_stop__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "clear", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11), {}])
    __test_helper_entry(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))

    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '0', '0')]
    # The position is bare by the bot's own write, still guarded: a stop
    # someone else adds is an edit.
    bare = __test_helper_view(seq=12)
    __test_helper_push(plugin, bare)
    assert plugin.quarantines == []
    added = __test_helper_view(sl='95000', seq=13)
    __test_helper_push(plugin, added)
    __test_helper_push(plugin, added)
    assert __test_helper_kinds(plugin) == [QuarantineKind.EXTERNAL_INTERVENTION]


def __test_34040_answer_is_a_landed_write__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "34040", [
        __test_helper_position(), BybitAPIError("not modified", ret_code=34040)])
    __test_helper_entry(plugin)

    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    (audit,) = __test_helper_audits(plugin, NATIVE_FAILSAFE_PUT_EVENT)
    assert audit['sent'] is True
    # The venue carries the merge: the same snapshot again sends nothing.
    plugin.responses = [__test_helper_position(sl='90000', seq=11)]
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, generation=2))
    assert len(__test_helper_bodies(plugin)) == 1
    view = __test_helper_view(sl='90000', seq=12)
    __test_helper_push(plugin, view)
    __test_helper_push(plugin, view)
    assert plugin.quarantines == []


# === Coexistence with the other writers of the trading stop ================

def __test_helper_trail_envelope(*, bar_ts_ms=1_752_600_000_000,
                                 offset: float = 50.0) -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Trail-X', from_entry='Long', symbol='BTCUSDT.P', side='sell',
            qty=0.02, tp_price=110000.0, sl_price=None,
            trail_price=105000.0, trail_offset=offset,
        ),
        run_tag='t3st', bar_ts_ms=bar_ts_ms, coid_max_len=36,
    )


def __test_helper_trail_cancel() -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=CancelIntent(pine_id='Trail-X', from_entry='Long', symbol='BTCUSDT.P'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )


def __test_one_way_trailing_attach_and_failsafe_keep_each_other__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "one-way-trail", [
        __test_helper_position(size='0.04'), {}, {},
        __test_helper_position(size='0.04', tp='110000', trail='5', seq=11), {}])
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')

    # The fail-safe of the second entry's partial bracket goes on first.
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0, ref='entry-2'))
    # The first entry's trailing exit attaches. Its trailing stop stops the
    # whole position, so it takes the stop field: the fail-safe level moving
    # changes nothing on the venue, and the trailing stop is not reset.
    asyncio.run(plugin.execute_exit(__test_helper_trail_envelope()))
    __test_helper_publish(plugin, __test_helper_snapshot(84000.0, ref='entry-2', generation=2))
    assert __test_helper_levels(plugin) == [
        ('0', '85000', '0'),
        ('110000', '0', '5'),
    ]
    assert [audit['sent'] for audit in __test_helper_audits(plugin, NATIVE_FAILSAFE_PUT_EVENT)] \
        == [True, False]

    # Cancelling the trailing exit clears its levels and leaves the fail-safe stop.
    asyncio.run(plugin.execute_cancel(__test_helper_trail_cancel()))
    assert __test_helper_levels(plugin)[-1] == ('0', '84000', '0')
    assert plugin.quarantines == []


def __test_one_way_clear_leaving_failsafe_levels_homes_them_on_the_entry_row__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "one-way-home", [
        __test_helper_position(size='0.04'), {}, {}, {}])
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0, ref='entry-2'))
    asyncio.run(plugin.execute_exit(__test_helper_trail_envelope()))
    asyncio.run(plugin.execute_cancel(__test_helper_trail_cancel()))
    assert __test_helper_levels(plugin)[-1] == ('0', '85000', '0')

    # The fail-safe stop the clear left lives on an entry row of the run,
    # not on the exit's released ownership row: a restart guards it.
    homes = [row for row in plugin.store_ctx.iter_live_orders()
             if ((row.extras or {}).get(POSITION_PROTECTION_LEVELS_EXTRA) or {}).get('key')
             == 'trading-stop:0']
    assert [row.client_order_id for row in homes] in (['entry-1'], ['entry-2'])
    fresh = __test_helper_restarted(plugin)
    moved = __test_helper_view(size='0.04', sl='80000', seq=20)
    __test_helper_push(fresh, moved)
    __test_helper_push(fresh, moved)
    assert __test_helper_kinds(fresh) == [QuarantineKind.EXTERNAL_INTERVENTION]


def __test_clear_on_retire_under_an_owner_stop_sends_nothing__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "clear-owner", [
        __test_helper_position(size='0.04'), {}, {},
        __test_helper_position(size='0.04', tp='110000', trail='5', seq=11), {}])
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0, ref='entry-2'))
    asyncio.run(plugin.execute_exit(__test_helper_trail_envelope()))

    # The trailing exit keeps the stop field: the fail-safe clearing leaves
    # the venue as it is, and the trailing stop is not reset.
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-2', generation=2))
    assert len(__test_helper_bodies(plugin)) == 2
    # With the fail-safe gone, the exit's cancel leaves the position bare.
    asyncio.run(plugin.execute_cancel(__test_helper_trail_cancel()))
    assert __test_helper_levels(plugin)[-1] == ('0', '0', '0')


def __test_helper_hedge_emulator(plugin, qty: float = 0.02) -> OneWayEmulator:
    leg = PositionLeg(leg_id='1', symbol='BTCUSDT', side='buy', qty=qty,
                      entry_price=100000.0, open_time=1752600000.0)

    async def fetch_raw_positions(_symbol: str) -> list[PositionLeg]:
        return [leg]

    plugin.fetch_raw_positions = fetch_raw_positions
    return OneWayEmulator(plugin.store_ctx, mintick=0.1)


def __test_helper_hedge_exit(pine_id: str, *, tp=None, sl=None, trail=None,
                             qty: float = 0.02) -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=ExitIntent(pine_id=pine_id, from_entry='Long', symbol='BTCUSDT',
                          side='sell', qty=qty, tp_price=tp, sl_price=sl,
                          trail_price=105000.0 if trail is not None else None,
                          trail_offset=trail),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )


def __test_helper_hedge_cancel(pine_id: str) -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=CancelIntent(pine_id=pine_id, from_entry='Long', symbol='BTCUSDT'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )


def __test_hedge_leg_brackets_and_failsafe_keep_each_other__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "hedge-shared", [
        {}, __test_helper_position(idx=1, size='0.04', tp='110000'), {}, {}, {}, {},
        __test_helper_position(idx=1, size='0.04', sl='85000', seq=11), {}],
        mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    emulator = __test_helper_hedge_emulator(plugin, qty=0.04)

    asyncio.run(emulator.run_exit_bracket(
        __test_helper_hedge_exit('TP', tp=110000.0, qty=0.04), plugin))
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0, ref='entry-2'))
    # An SL exit of the leg: its stop stops the whole leg, the TP stays.
    asyncio.run(emulator.run_exit_bracket(
        __test_helper_hedge_exit('SL', sl=90000.0, qty=0.04), plugin))
    # Retiring the SL exit hands the stop field back to the fail-safe.
    asyncio.run(emulator.run_exit_bracket_clear(__test_helper_hedge_cancel('SL'), plugin))
    asyncio.run(emulator.run_exit_bracket_clear(__test_helper_hedge_cancel('TP'), plugin))
    # The guarded levels of the fail-safe stop the retirements left live on
    # an entry row, not on a released ownership row.
    homes = [row.client_order_id for row in plugin.store_ctx.iter_live_orders()
             if ((row.extras or {}).get(POSITION_PROTECTION_LEVELS_EXTRA) or {}).get('key')
             == 'trading-stop:1']
    assert homes in (['entry-1'], ['entry-2'])
    # The fail-safe retiring leaves the leg bare.
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-2', generation=2))

    assert __test_helper_levels(plugin) == [
        ('110000', '0', '0'),
        ('110000', '85000', '0'),
        ('110000', '90000', '0'),
        ('110000', '85000', '0'),
        ('0', '85000', '0'),
        ('0', '0', '0'),
    ]
    assert plugin.quarantines == []


def __test_hedge_bracket_readback_compares_the_merged_stop__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "hedge-readback", [
        __test_helper_position(idx=1), {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    plugin.responses = [{'list': [__test_helper_view(idx=1, tp='110000', sl='85000')]}]

    # An unresolved TP-only amend: the leg showing its TP beside the
    # fail-safe stop holds exactly what the amend sent.
    assert asyncio.run(plugin.bracket_matches(
        'BTCUSDT', '1', side='sell', tp_price=110000.0, sl_price=None,
        trail_offset=None, qty=0.02)) is True


def __test_bodies_without_partial_brackets_equal_the_previous_plugin_version__(tmp_path):
    # The expected bodies were recorded by running this same lifecycle
    # against the plugin's previous version (``git show HEAD:...``): a bot
    # without partial brackets sends byte-identical trading-stop requests,
    # unrounded fractional-tick trailing distances included.
    netting = __test_helper_plugin(tmp_path, "regress-netting", [{}, {}, {}])
    __test_helper_entry(netting)
    asyncio.run(netting.execute_exit(__test_helper_trail_envelope(offset=50.5)))
    asyncio.run(netting.execute_cancel(__test_helper_trail_cancel()))
    # A distance with more digits than a float carries goes out as computed.
    asyncio.run(netting.execute_exit(__test_helper_trail_envelope(
        bar_ts_ms=1_752_600_120_000, offset=33.333333333333336)))
    assert __test_helper_bodies(netting) == [
        {'category': 'linear', 'symbol': 'BTCUSDT', 'positionIdx': 0, 'tpslMode': 'Full',
         'takeProfit': '110000', 'stopLoss': '0', 'trailingStop': '5.05'},
        {'category': 'linear', 'symbol': 'BTCUSDT', 'positionIdx': 0, 'tpslMode': 'Full',
         'takeProfit': '0', 'stopLoss': '0', 'trailingStop': '0'},
        {'category': 'linear', 'symbol': 'BTCUSDT', 'positionIdx': 0, 'tpslMode': 'Full',
         'takeProfit': '110000', 'stopLoss': '0', 'trailingStop': '3.3333333333333336'},
    ]

    hedge = __test_helper_plugin(tmp_path, "regress-hedge", [{}] * 6, mode=POSITION_MODE_HEDGE)
    __test_helper_entry(hedge)
    emulator = __test_helper_hedge_emulator(hedge)
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('TP', tp=110000.55), hedge))
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('SL', sl=90000.04), hedge))
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('TR', trail=50.5), hedge))
    for pine_id in ('TR', 'SL', 'TP'):
        asyncio.run(emulator.run_exit_bracket_clear(__test_helper_hedge_cancel(pine_id), hedge))
    assert [(body['positionIdx'], body['tpslMode'], body['takeProfit'], body['stopLoss'],
             body['trailingStop']) for body in __test_helper_bodies(hedge)] == [
        (1, 'Full', '110000.6', '0', '0'),
        (1, 'Full', '110000.6', '90000', '0'),
        (1, 'Full', '110000.6', '90000', '5.1'),
        (1, 'Full', '110000.6', '90000', '0'),
        (1, 'Full', '110000.6', '0', '0'),
        (1, 'Full', '0', '0', '0'),
    ]


# === Several parents on one position =======================================

def __test_several_parents_merge_to_the_worst_stop_and_the_cover_is_logged_once__(
        tmp_path, caplog):
    caplog.set_level(logging.INFO, logger='pynecore_bybit.failsafe')
    plugin = __test_helper_plugin(tmp_path, "multi", [
        __test_helper_position(), {},
        __test_helper_position(sl='90000', seq=11),
        __test_helper_position(sl='90000', seq=12),
        __test_helper_position(sl='90000', seq=13), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')

    def covers() -> list[str]:
        return [record.getMessage() for record in caplog.records
                if 'carries stop' in record.getMessage()]

    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    # A tighter stop of the second parent: the position keeps the looser one.
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2', generation=2))
    assert __test_helper_levels(plugin) == [('0', '90000', '0')]
    (cover,) = covers()
    assert "'entry-2'" in cover and '92000' in cover and '90000' in cover

    # The second parent loosens below the first: the first is now covered
    # by the other's level, logged once.
    __test_helper_publish(plugin, __test_helper_snapshot(89000.0, ref='entry-2', generation=3))
    assert __test_helper_levels(plugin)[-1] == ('0', '89000', '0')
    assert len(covers()) == 2 and "'entry-1'" in covers()[-1]

    # Each parent is reported its own component: both confirm.
    assert sorted(__test_helper_feed(plugin, [__test_helper_view(sl='89000')])) == [
        ('entry-1', 90000.0, None, None), ('entry-2', 89000.0, None, None)]


def __test_one_way_flip_drops_the_other_sides_layers__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "flip", [
        __test_helper_position(), {},
        __test_helper_position(side='Sell'), {}])
    __test_helper_entry(plugin, 'entry-L', pine_id='Long')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-L'))

    # The reversal closes the long and opens a short.
    plugin.store_ctx.close_order('entry-L')
    __test_helper_entry(plugin, 'entry-S', side='sell', pine_id='Short')
    __test_helper_publish(plugin, __test_helper_snapshot(110000.0, ref='entry-S', side='short'))

    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '110000', '0')]
    assert __test_helper_feed(plugin, [__test_helper_view(side='Sell', sl='110000')]) == [
        ('entry-S', 110000.0, None, None)]


def __test_failed_journal_write_rolls_the_layers_back_including_a_flip__(tmp_path, monkeypatch):
    plugin = __test_helper_plugin(tmp_path, "rollback", [
        __test_helper_position(), {}, __test_helper_position(side='Sell')])
    __test_helper_entry(plugin, 'entry-L', pine_id='Long')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-L'))
    plugin.store_ctx.close_order('entry-L')
    __test_helper_entry(plugin, 'entry-S', side='sell', pine_id='Short')

    def broken(*_args, **_kwargs):
        raise RuntimeError("journal write failed")

    monkeypatch.setattr(plugin, '_open_failsafe_stop_record', broken)
    with pytest.raises(RuntimeError):
        __test_helper_publish(plugin, __test_helper_snapshot(110000.0, ref='entry-S',
                                                             side='short'))
    layers = plugin._trading_stop_layers_map()[0]
    assert (layers.side, layers.failsafes, layers.refs) == ('buy', {'entry-L': (
        90000.0, None, None)}, ['entry-L'])
    assert len(__test_helper_bodies(plugin)) == 1


# === The legacy layers: a run whose trading stops predate them =============

def __test_legacy_run_keeps_the_exits_levels_as_they_were_sent__(tmp_path):
    netting = __test_helper_plugin(tmp_path, "legacy-netting", [{}])
    __test_helper_entry(netting, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(netting, 'entry-2', qty=0.01, pine_id='Long2')
    asyncio.run(netting.execute_exit(__test_helper_trail_envelope(offset=50.5)))
    hedge = __test_helper_plugin(tmp_path, "legacy-hedge", [{}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(hedge, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(hedge, 'entry-2', qty=0.01, pine_id='Long2')
    emulator = __test_helper_hedge_emulator(hedge)
    asyncio.run(emulator.run_exit_bracket(
        __test_helper_hedge_exit('TR', tp=110000.0, trail=50.5), hedge))

    for plugin, idx in ((netting, 0), (hedge, 1)):
        (attach,) = __test_helper_bodies(plugin)
        # The previous plugin version journalled no layers.
        plugin.store_ctx.replace_keyed_events(TRADING_STOP_LAYERS_EVENT, {},
                                              removed=['0', '1', 'journalled'])
        fresh = __test_helper_restarted(plugin, [
            __test_helper_position(idx=idx), {}])
        __test_helper_publish(fresh, __test_helper_snapshot(85000.0, ref='entry-2'))
        # The exit's take-profit and trailing distance go out exactly as its
        # writer sent them (netting: the offset times the tick, unrounded;
        # hedge leg: on the tick grid), and its trailing keeps the stop field.
        (body,) = __test_helper_bodies(fresh)
        assert body == attach


# === Guard pairing and external edits ======================================

def __test_failsafe_write_is_announced_to_the_guard__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "guard", [__test_helper_position(seq=5), {}])
    __test_helper_entry(plugin)
    # The run's position is guarded bare: a stop nobody announced would be an edit.
    __test_helper_push(plugin, __test_helper_view(seq=5))
    assert plugin._protection_guard().known('trading-stop:0')

    stopped = __test_helper_view(sl='90000', seq=6)

    def during(_body) -> None:
        # The venue pushes the new stop while the write is in flight.
        assert plugin._protection_writes['trading-stop:0'][0] == 1
        __test_helper_push(plugin, stopped)
        __test_helper_push(plugin, stopped)

    plugin.during['/v5/position/trading-stop'] = during
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    del plugin.during['/v5/position/trading-stop']
    assert plugin._protection_writes['trading-stop:0'][0] == 0
    __test_helper_push(plugin, stopped)
    __test_helper_push(plugin, stopped)
    assert plugin.quarantines == []

    moved = __test_helper_view(sl='88000', seq=7)
    __test_helper_push(plugin, moved)
    __test_helper_push(plugin, moved)
    assert __test_helper_kinds(plugin) == [QuarantineKind.EXTERNAL_INTERVENTION]
    _, context, _ = plugin.quarantines[0]
    assert context['protection_key'] == 'trading-stop:0'


def __test_moved_failsafe_stop_is_an_external_edit_for_the_manager_too__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "edit", [__test_helper_position(), {}])
    __test_helper_entry(plugin)
    manager = NativeFailsafeManager()
    manager.register_parent(parent_entry_dispatch_ref='entry-1', symbol='BTCUSDT.P',
                            parent_side='long', mintick=0.1, minmove=1.0, pricescale=10)
    manager.recompute_worst_sl(parent_entry_dispatch_ref='entry-1',
                               active_sl_levels=[90000.0], now_ms=1_000.0)
    (snapshot,) = manager.pending_dispatch()
    manager.mark_dispatch_in_flight('entry-1', now_ms=1_000.0)
    __test_helper_publish(plugin, snapshot)
    manager.record_put_success('entry-1', generation=snapshot.generation, now_ms=1_000.0)

    (carried,) = __test_helper_feed(plugin, [__test_helper_view(sl='90000')])
    assert carried == ('entry-1', 90000.0, None, None)
    assert manager.on_native_bracket_observed(
        'entry-1', stop_level=carried[1], profit_level=carried[2],
        trailing_stop=carried[3], now_ms=2_000.0) is FailsafeObservation.CONFIRMED

    (moved,) = __test_helper_feed(plugin, [__test_helper_view(sl='88000')])
    assert moved == ('entry-1', 88000.0, None, None)
    assert manager.on_native_bracket_observed(
        'entry-1', stop_level=moved[1], profit_level=moved[2],
        trailing_stop=moved[3], now_ms=3_000.0) is FailsafeObservation.EXTERNAL_EDIT
    state = manager.get_state('entry-1')
    assert state is not None and state.owner is FailsafeOwner.UNKNOWN


def __test_owner_refusal_drops_its_own_write_record_after_an_interleaved_failsafe_write__(
        tmp_path):
    refusal = BybitAPIError("TakeProfit set for Buy position should higher than base_price",
                            ret_code=10001)
    plugin = __test_helper_plugin(tmp_path, "interleave", [
        __test_helper_position(idx=1), {}, refusal,
        __test_helper_position(idx=1, sl='85000', seq=11), {}],
        mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    actuator = plugin.publish_native_failsafe_sl
    assert actuator is not None

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        moves: list = []

        def interleaved(_body) -> None:
            # The fail-safe moves while the exit's write is in flight: it
            # goes out once the exit's answer is in.
            del plugin.during['/v5/position/trading-stop']
            moves.append(asyncio.run_coroutine_threadsafe(
                actuator(__test_helper_snapshot(86000.0, generation=2)), loop))

        plugin.during['/v5/position/trading-stop'] = interleaved
        with pytest.raises(Exception):
            await plugin.amend_bracket('BTCUSDT', '1', side='sell', tp_price=110000.0,
                                       sl_price=None, trail_offset=None, qty=0.02,
                                       coid='tp-attach')
        await asyncio.wrap_future(moves[0])

    asyncio.run(scenario())
    assert __test_helper_levels(plugin) == [('0', '85000', '0'), ('110000', '85000', '0'),
                                            ('0', '86000', '0')]
    # The refused write never stood: a venue showing its levels is not the
    # bot's, and the fail-safe is reported as the venue shows it.
    assert __test_helper_feed(plugin, [__test_helper_view(idx=1, tp='110000', sl='85000')]) \
        == [('entry-1', 85000.0, 110000.0, None)]
    assert __test_helper_feed(plugin, [__test_helper_view(idx=1, sl='86000')]) == [
        ('entry-1', 86000.0, None, None)]


# === The observation feed after a restart ==================================

def __test_restart_replayed_parent_is_confirmed_without_a_resend__(tmp_path):
    first = __test_helper_plugin(tmp_path, "restart", [
        {}, __test_helper_position(idx=1, tp='110000'), {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(first)
    emulator = __test_helper_hedge_emulator(first)
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('TP', tp=110000.0), first))
    __test_helper_publish(first, __test_helper_snapshot(90000.0))

    # The restarted engine replays the parent's legs: DEGRADING until the
    # venue is seen carrying the stop, the previous process's level on record.
    fresh = __test_helper_restarted(first, [
        __test_helper_position(idx=1, tp='110000', sl='90000', seq=20)])
    manager = NativeFailsafeManager()
    manager.register_parent(parent_entry_dispatch_ref='entry-1', symbol='BTCUSDT.P',
                            parent_side='long', mintick=0.1, minmove=1.0, pricescale=10,
                            pending_confirmation=True, now_ms=0.0)
    manager.seed_restart_levels('entry-1', [(90000.0, None, None)], now_ms=0.0)
    manager.recompute_worst_sl(parent_entry_dispatch_ref='entry-1',
                               active_sl_levels=[90000.0], now_ms=0.0)
    state = manager.get_state('entry-1')
    assert state is not None and state.health is FailsafeHealth.DEGRADING

    def feed(now_ms: float) -> None:
        for ref, stop, profit, trailing in __test_helper_feed(
                fresh, [__test_helper_view(idx=1, tp='110000', sl='90000')]):
            manager.on_native_bracket_observed(ref, stop_level=stop, profit_level=profit,
                                               trailing_stop=trailing, now_ms=now_ms)

    # The position read before the write shows the merge the journal
    # records: the venue carries it, so nothing is re-sent.
    (snapshot,) = manager.pending_dispatch()
    manager.mark_dispatch_in_flight('entry-1', now_ms=1_000.0)
    __test_helper_publish(fresh, snapshot)
    manager.record_put_success('entry-1', generation=snapshot.generation, now_ms=1_000.0)
    assert __test_helper_bodies(fresh) == []
    assert __test_helper_audits(fresh, NATIVE_FAILSAFE_PUT_EVENT)[-1]['sent'] is False
    # The venue shows the exit's TP beside the stop: only the fail-safe
    # component is reported, so the TP is no edit of the fail-safe.
    feed(5_000.0)
    assert state.health is FailsafeHealth.HEALTHY
    assert state.owner is FailsafeOwner.ENGINE_FAILSAFE

    # Past the stale window nothing degrades, and entries are not blocked.
    feed(40_000.0)
    manager.tick_stale_window(now_ms=60_000.0)
    assert state.health is FailsafeHealth.HEALTHY
    assert not manager.block_new_entry(symbol='BTCUSDT.P', pine_id='Long2',
                                       bar_ts_ms=1_752_600_000_000)


def __test_feed_before_the_first_write_after_a_restart_reads_the_journal__(tmp_path):
    first = __test_helper_plugin(tmp_path, "restart-early", [__test_helper_position(), {}])
    __test_helper_entry(first)
    __test_helper_publish(first, __test_helper_snapshot(90000.0))

    fresh = __test_helper_restarted(first)
    assert __test_helper_feed(fresh, [__test_helper_view(sl='90000')]) == [
        ('entry-1', 90000.0, None, None)]


def __test_feed_skips_flat_flipped_and_stale_views__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "feed-skip", [__test_helper_position(), {}])
    __test_helper_entry(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    assert __test_helper_feed(plugin, [__test_helper_view(size='0', side='')]) == []
    assert __test_helper_feed(plugin, [__test_helper_view(side='Sell')]) == []
    seen: list = []
    plugin.native_failsafe_observed_sink = lambda ref, **levels: seen.append(ref)
    # A snapshot read that started before the write settled.
    plugin._feed_native_failsafe_observations(
        [__test_helper_view(sl='90000')], plugin._market, read_started_at=0.0)
    assert seen == []


# === The real engine path ==================================================

@pytest.fixture
def __test_helper_script():
    previous = lib._script
    lib._script = SimpleNamespace(initial_capital=1_000_000.0)
    try:
        yield
    finally:
        lib._script = previous


def __test_helper_engine(
        plugin, legs: tuple[tuple[str, str, str, float], ...] = (
            ('entry-1', 'leg-sl', 'Long', 90000.0),),
) -> OrderSyncEngine:
    """The engine, wired to the plugin the way the script runner wires it.

    ``legs``: ``(parent ref, leg coid, parent Pine id, stop level)`` of the
    replayed stop-loss legs.
    """
    engine = OrderSyncEngine(broker=plugin, position=BrokerPosition(), symbol='BTCUSDT.P',
                             run_tag=plugin.store_ctx.run_tag, mintick=0.1,
                             store_ctx=plugin.store_ctx)
    publish = plugin.publish_native_failsafe_sl
    assert publish is not None

    def dispatcher(snapshot) -> None:
        engine._run_async(publish(snapshot))

    engine.set_native_bracket_dispatcher(dispatcher)
    plugin.native_failsafe_observed_sink = engine.enqueue_native_bracket_observed
    plugin.native_failsafe_withheld_sink = engine.set_native_failsafe_withheld
    partial = engine._partial_bracket_engine
    for parent, coid, from_entry, level in legs:
        leg = PartialBracketLeg(
            coid=coid, symbol='BTCUSDT.P', pine_id='SL-part', from_entry=from_entry,
            leg_kind=LEG_KIND_SL_PARTIAL, leg_state=LEG_STATE_ARMED, side='sell', qty=0.01,
            intent_key=f'SL-part{INTENT_KEY_SEP}{from_entry}',
            parent_pine_entry_id=from_entry, parent_entry_dispatch_ref=parent,
            intent_partial_qty=0.01, trigger_level=level,
        )
        partial._legs[leg.key] = leg
        partial._legs_by_parent.setdefault(('BTCUSDT.P', from_entry), set()).add(leg.key)
    engine._current_bar_ts_ms = 1_752_600_000_000
    engine._rehydrate_native_failsafe_from_replayed_legs()
    return engine


@pytest.mark.usefixtures('__test_helper_script')
def __test_engine_restart_confirms_the_failsafe_and_quarantines_a_moved_one__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "engine", [__test_helper_position(), {}])
    __test_helper_entry(plugin)
    engine = __test_helper_engine(plugin)
    state = engine._native_failsafe_manager.get_state('entry-1')
    assert state is not None and state.health is FailsafeHealth.DEGRADING

    engine.drive_native_failsafe(now_ms=1_000.0)
    assert __test_helper_levels(plugin) == [('0', '90000', '0')]
    plugin._feed_native_failsafe_observations([__test_helper_view(sl='90000', seq=11)],
                                              plugin._market, read_started_at=None)
    engine.drive_native_failsafe(now_ms=2_000.0)
    assert state.health is FailsafeHealth.HEALTHY
    assert not engine.quarantined

    # A second restart: the venue already carries the stop, nothing is sent.
    fresh = __test_helper_restarted(plugin, [__test_helper_position(sl='90000', seq=12)])
    engine = __test_helper_engine(fresh)
    state = engine._native_failsafe_manager.get_state('entry-1')
    assert state is not None and state.health is FailsafeHealth.DEGRADING
    engine.drive_native_failsafe(now_ms=3_000.0)
    fresh._feed_native_failsafe_observations([__test_helper_view(sl='90000', seq=13)],
                                             fresh._market, read_started_at=None)
    engine.drive_native_failsafe(now_ms=4_000.0)
    assert __test_helper_bodies(fresh) == []
    assert state.health is FailsafeHealth.HEALTHY

    # Someone moves the stop: the engine judges it an external edit.
    fresh._feed_native_failsafe_observations([__test_helper_view(sl='88000', seq=14)],
                                             fresh._market, read_started_at=None)
    engine.drive_native_failsafe(now_ms=5_000.0)
    assert engine.quarantined


# === Position gone, foreign exposure and unknown outcomes ==================

def __test_write_for_a_position_without_a_run_share_is_refused__(tmp_path):
    # The venue position is flat, or holds nothing of this run.
    for name, view in (("gone-flat", __test_helper_view(size='0', side='')),
                       ("gone-share", __test_helper_view())):
        plugin = __test_helper_plugin(tmp_path, name, [{'list': [view]}])
        __test_helper_entry(plugin)
        plugin.store_ctx.close_order('entry-1')

        with pytest.raises(BybitError, match="position 0 is gone"):
            __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
        assert __test_helper_bodies(plugin) == []


def __test_fifo_netted_parent_row_keeps_its_failsafe__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fifo", [
        __test_helper_position(), {}, __test_helper_position(size='0.01', sl='90000'), {}])
    # P (older) carries the partial bracket; A (newer) is closed by its own
    # exit, and the reducing fill nets P's row away first.
    __test_helper_entry(plugin, 'entry-P', qty=0.01, pine_id='P')
    __test_helper_entry(plugin, 'entry-A', qty=0.01, pine_id='A')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-P'))
    plugin._reduce_entry_ownership('sell', 0.01)
    assert plugin.store_ctx.get_order('entry-P').closed_ts_ms is not None

    __test_helper_publish(plugin, __test_helper_snapshot(91000.0, ref='entry-P', generation=2))
    assert __test_helper_levels(plugin)[-1] == ('0', '91000', '0')
    assert ('entry-P', 91000.0, None, None) in __test_helper_feed(
        plugin, [__test_helper_view(size='0.01', sl='91000')])


def __test_position_with_foreign_exposure_gets_no_whole_position_stop__(tmp_path):
    for mode, idx in ((POSITION_MODE_ONE_WAY, 0), (POSITION_MODE_HEDGE, 1)):
        plugin = __test_helper_plugin(tmp_path, f"foreign-{mode}", [
            __test_helper_position(idx=idx, size='0.05')], mode=mode)
        __test_helper_entry(plugin)

        with pytest.raises(BybitError, match=r"also holds 0\.03 the run does not own"):
            __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
        assert __test_helper_bodies(plugin) == []

        # Foreign exposure joining after the stop was written: a new level is
        # refused, the clear of the parent's component still goes out.
        plugin.responses = [
            __test_helper_position(idx=idx), {},
            __test_helper_position(idx=idx, size='0.05', sl='90000', seq=11),
            __test_helper_position(idx=idx, size='0.05', sl='90000', seq=12), {}]
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0, generation=2))
        with pytest.raises(BybitError, match="the run does not own"):
            __test_helper_publish(plugin, __test_helper_snapshot(91000.0, generation=3))
        __test_helper_publish(plugin, __test_helper_snapshot(None, generation=4))
        assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '0', '0')]


def __test_write_on_a_flat_venue_position_raises_and_forgets_the_stop__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "gone-venue", [
        __test_helper_position(),
        BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001)])
    __test_helper_entry(plugin)

    with pytest.raises(BybitError, match="flat on the venue"):
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    assert not plugin._protection_guard().known('trading-stop:0')
    assert 0 not in plugin._trading_stop_layers_map()


def __test_unknown_outcome_raises_disposition_unknown_and_stays_acceptable__(tmp_path):
    for failure in (BybitAPIError("server timeout", ret_code=10016),
                    BybitConnectionError("HTTP 503")):
        plugin = __test_helper_plugin(tmp_path, f"unknown-{type(failure).__name__}", [
            __test_helper_position(seq=5), failure])
        __test_helper_entry(plugin)
        __test_helper_push(plugin, __test_helper_view(seq=5))

        with pytest.raises(OrderDispositionUnknownError) as raised:
            __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
        assert raised.value.client_order_id == 'entry-1'
        # The write may have landed: the venue showing it is no edit.
        landed = __test_helper_view(sl='90000', seq=6)
        __test_helper_push(plugin, landed)
        __test_helper_push(plugin, landed)
        assert plugin.quarantines == []


def __test_refused_write_leaves_the_component_as_it_was__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "refused", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
        BybitAPIError("StopLoss set for Buy position should lower than base_price",
                      ret_code=10001)])
    __test_helper_entry(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    with pytest.raises(Exception):
        __test_helper_publish(plugin, __test_helper_snapshot(99000.0, generation=2))
    assert plugin._trading_stop_layers_map()[0].failsafes['entry-1'] == (90000.0, None, None)
    assert __test_helper_feed(plugin, [__test_helper_view(sl='90000')]) == [
        ('entry-1', 90000.0, None, None)]


@pytest.mark.parametrize('refusal', [
    BybitAPIError("StopLoss set for Buy position should lower than base_price",
                  ret_code=10001),
    VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
], ids=['answered-reject', 'quarantine-refused'])
def __test_refused_first_write_never_stood__(tmp_path, refusal):
    plugin = __test_helper_plugin(tmp_path, f"refused-first-{type(refusal).__name__}", [
        __test_helper_position(seq=5), refusal])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin)
    __test_helper_push(plugin, __test_helper_view(seq=5))

    with pytest.raises(Exception) as raised:
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    if isinstance(refusal, VenueWritesQuarantinedError):
        assert raised.value is refusal
    assert plugin._trading_stop_layers_map()[0].failsafes == {}
    # The guard took the refusal: the venue staying bare is no edit, and a
    # stop the venue shows anyway is.
    __test_helper_push(plugin, __test_helper_view(seq=6))
    assert plugin.quarantines == []
    # No fail-safe stop ever stood: a fired stop is not booked as the parent's.
    events = __test_helper_executions(plugin, __test_helper_fire())
    assert [e for e in events if e.leg_type is LegType.STOP_LOSS] == []
    assert __test_helper_audits(plugin, 'native_failsafe_fill_attributed') == []


@pytest.mark.parametrize(('position_went', 'sent'), [(False, 2), (True, 1)],
                         ids=['position-stays', 'position-went'])
def __test_failsafe_write_is_re_signed_after_an_expired_timestamp_only_for_its_position__(
        tmp_path, position_went, sent):
    """A fail-safe write answered ``10002`` is signed anew only while its position stands.

    The venue processed nothing of the ``10002`` answer. When the run saw the
    position go while the write was out (a reducing fill retires it without
    the trading-stop lock), the next position may open on the same index
    before the retry leaves: a re-signed write would arm the old stop on it.
    The refusal is then the answer; on the position the write addressed the
    retry goes out.
    """
    plugin = __test_helper_plugin(tmp_path, f"expired-{position_went}", [
        __test_helper_position(),
        BybitAPIError("invalid request timestamp", ret_code=10002), {}])
    __test_helper_entry(plugin)
    gates: list[bool] = []

    def answered_late(_body: dict) -> None:
        if gates:
            return
        if position_went:
            plugin._forget_protection(trading_stop_key(0))
        gate = rest_module._TIMESTAMP_RETRY_GATE.get()
        assert gate is not None
        gates.append(gate())

    plugin.during['/v5/position/trading-stop'] = answered_late
    if position_went:
        with pytest.raises(Exception):
            __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    else:
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    assert gates == [not position_went]
    assert len(__test_helper_bodies(plugin)) == sent


# === A fail-safe stop firing ===============================================

def __test_fired_failsafe_stop_is_booked_as_the_parent_stop_loss__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fired", [__test_helper_position(seq=50), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin)
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    events = __test_helper_executions(plugin, __test_helper_fire())
    assert [(e.leg_type, e.pine_id, e.from_entry, e.fill_qty) for e in events] == [
        (LegType.STOP_LOSS, 'SL-part', 'Long', pytest.approx(0.02))]
    __test_helper_push(plugin, __test_helper_view(size='0', side='', seq=100))
    assert plugin.quarantines == []
    assert len(__test_helper_audits(plugin, 'native_failsafe_fill_attributed')) == 1


def __test_fired_failsafe_stop_beside_a_tp_only_exit_is_the_failsafe__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fired-tp-owner", [
        {}, __test_helper_position(idx=1, tp='110000'), {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    emulator = __test_helper_hedge_emulator(plugin)
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('TP', tp=110000.0), plugin))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-2'))

    events = __test_helper_executions(plugin, __test_helper_fire('fs-2'))
    assert [(e.leg_type, e.pine_id, e.from_entry) for e in events] == [
        (LegType.STOP_LOSS, 'Long2', 'Long2')]


def __test_fired_stop_of_an_owner_stop_loss_stays_the_owners__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fired-sl-owner", [
        {}, __test_helper_position(idx=1, sl='92000'), {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    emulator = __test_helper_hedge_emulator(plugin)
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('SL', sl=92000.0), plugin))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-2'))

    events = __test_helper_executions(plugin, __test_helper_fire('fs-3'))
    assert [(e.leg_type, e.pine_id, e.from_entry) for e in events] == [
        (LegType.STOP_LOSS, 'SL', 'Long')]


# === A component that outlived its parent's stop legs ======================

def __test_component_without_a_live_stop_leg_is_removed_by_the_reconcile_pass__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "orphan", [
        __test_helper_position(size='0.04'), {}, __test_helper_position(size='0.04'), {}])
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    # entry-2's last stop leg retired, and the process died before the clear.
    __test_helper_publish(plugin, __test_helper_snapshot(89000.0, ref='entry-2'))
    assert __test_helper_levels(plugin)[-1] == ('0', '89000', '0')

    fresh = __test_helper_restarted(plugin, [{}])
    asyncio.run(fresh._retire_orphan_failsafe_components(
        fresh._market, [__test_helper_view(size="0.04")]))
    assert __test_helper_levels(fresh) == [('0', '90000', '0')]
    (audit,) = __test_helper_audits(fresh, NATIVE_FAILSAFE_ORPHAN_EVENT)
    assert audit['component'] == [89000.0, None, None]
    # A second pass finds nothing to remove.
    asyncio.run(fresh._retire_orphan_failsafe_components(
        fresh._market, [__test_helper_view(size="0.04")]))
    assert len(__test_helper_bodies(fresh)) == 1


def __test_orphan_removal_of_unknown_outcome_is_sent_again_by_the_next_pass__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "orphan-unknown", [
        __test_helper_position(size='0.04'), {}, __test_helper_position(size='0.04'), {}])
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(89000.0, ref='entry-2'))

    fresh = __test_helper_restarted(plugin, [BybitConnectionError("HTTP 503"), {}])
    rows = [__test_helper_view(size='0.04')]
    asyncio.run(fresh._retire_orphan_failsafe_components(fresh._market, rows))
    # The removal may never have reached the venue: the component stays
    # clearing, out of every merge, until the venue carries the removal.
    layers = fresh._trading_stop_layers_map()[0]
    assert layers.clearing == {'entry-2': (89000.0, None, None)}
    assert 'entry-2' not in layers.failsafes
    asyncio.run(fresh._retire_orphan_failsafe_components(fresh._market, rows))
    assert __test_helper_levels(fresh) == [('0', '90000', '0'), ('0', '90000', '0')]
    assert 'entry-2' not in layers.failsafes and layers.clearing == {}
    asyncio.run(fresh._retire_orphan_failsafe_components(fresh._market, rows))
    assert len(__test_helper_bodies(fresh)) == 2


def __test_orphan_removal_on_a_shared_position_takes_every_failsafe_stop_off__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "orphan-shared", [
        __test_helper_position(size='0.04'), {}, __test_helper_position(size='0.04'), {}])
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(89000.0, ref='entry-2'))

    # Foreign exposure joined the position: the merge without the orphan
    # would put entry-1's tighter stop over it.
    fresh = __test_helper_restarted(plugin, [{}])
    asyncio.run(fresh._retire_orphan_failsafe_components(
        fresh._market, [__test_helper_view(size='0.06')]))
    assert __test_helper_levels(fresh) == [('0', '0', '0')]
    assert fresh._trading_stop_layers_map()[0].failsafes == {}


# === Foreign exposure under several parents ================================

def __test_clear_on_a_shared_position_takes_every_failsafe_stop_off__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "shared-clear", [
        __test_helper_position(), {},
        __test_helper_position(sl='90000', seq=11),
        __test_helper_position(size='0.05', sl='90000', seq=12), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))

    # Foreign exposure joined; clearing entry-1 must not leave entry-2's
    # tighter stop on the whole position.
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-1', generation=2))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '0', '0')]
    assert plugin._trading_stop_layers_map()[0].failsafes == {}
    # entry-2's stop is off by the plugin's own rule, not by an edit: the
    # feed reports nothing for it, only entry-1's confirmed clear.
    assert __test_helper_feed(plugin, [__test_helper_view(size='0.05', seq=13)]) == [
        ('entry-1', None, None, None)]
    plugin.responses = [__test_helper_position(size='0.05', seq=14)]
    with pytest.raises(BybitError, match="the run does not own"):
        __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2',
                                                             generation=2))


# === Fire attribution and feed ordering ====================================

def __test_fired_stop_of_several_parents_is_the_one_the_venue_carried__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fired-multi", [
        __test_helper_position(seq=50), {}, __test_helper_position(sl='90000', seq=51)])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1', coid='leg-1', pine_id='SL-1', level=90000.0)
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-2', pine_id='SL-2',
                           from_entry='Long2', level=92000.0)
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    # The newer, tighter stop is masked by the looser one already standing.
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    assert __test_helper_levels(plugin) == [('0', '90000', '0')]

    events = __test_helper_executions(plugin, __test_helper_fire())
    assert [(e.leg_type, e.pine_id, e.from_entry) for e in events] == [
        (LegType.STOP_LOSS, 'SL-1', 'Long')]


def __test_fired_stop_beside_a_tp_only_exit_without_a_failsafe_is_external__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fired-tp-only", [{}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin, 'entry-1', qty=0.02, pine_id='Long')
    emulator = __test_helper_hedge_emulator(plugin)
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('TP', tp=110000.0), plugin))

    events = __test_helper_executions(plugin, __test_helper_fire('fs-4'))
    assert [e for e in events if e.leg_type is LegType.STOP_LOSS] == []
    assert __test_helper_audits(plugin, 'venue_bracket_fill_attributed') == []


def __test_feed_skips_a_snapshot_row_older_than_a_view_already_seen__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "feed-superseded", [
        __test_helper_position(seq=5), {}])
    __test_helper_entry(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    __test_helper_push(plugin, __test_helper_view(sl='90000', seq=12))

    # A REST row read before the push, delivered after it, shows the stop gone.
    assert __test_helper_feed(plugin, [__test_helper_view(seq=11)]) == []
    assert __test_helper_feed(plugin, [__test_helper_view(sl='90000', seq=12)]) == [
        ('entry-1', 90000.0, None, None)]


# === The orphan removal beside the exits' writes ===========================

def __test_helper_hedge_orphan(tmp_path, name: str) -> _FailsafeFake:
    """A hedge leg carrying entry-1's fail-safe and entry-2's orphaned one."""
    plugin = __test_helper_plugin(tmp_path, name, [
        __test_helper_position(idx=1, size='0.04'), {},
        __test_helper_position(idx=1, size='0.04', sl='90000', seq=11), {}],
        mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(89000.0, ref='entry-2'))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '89000', '0')]
    return plugin


def __test_helper_tp_amend(plugin):
    return plugin.amend_bracket('BTCUSDT', '1', side='sell', tp_price=110000.0,
                                sl_price=None, trail_offset=None, qty=0.04,
                                coid='tp-attach')


class _ObservedLock(asyncio.Lock):
    """A lock that signals when an acquirer finds it held."""

    def __init__(self) -> None:
        super().__init__()
        self.contended = threading.Event()

    async def acquire(self) -> bool:
        if self.locked():
            self.contended.set()
        return await super().acquire()


def __test_exit_write_waits_for_an_orphan_removal_in_flight__(tmp_path):
    plugin = __test_helper_hedge_orphan(tmp_path, "orphan-then-exit")
    plugin.responses = [{}, {}]
    rows = [__test_helper_view(idx=1, size='0.04')]
    lock = _ObservedLock()
    plugin._trading_stop_locks_instance = {1: lock}
    in_flight_at_exit: list[int] = []
    waited: list[bool] = []

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        exits: list = []

        def exit_write(_body) -> None:
            del plugin.during['/v5/position/trading-stop']
            in_flight_at_exit.append(plugin._protection_writes['trading-stop:1'][0])

        def orphan_write(_body) -> None:
            # The exit's write is dispatched while the removal is in flight,
            # and the removal is answered once the exit waits for it.
            plugin.during['/v5/position/trading-stop'] = exit_write
            exits.append(asyncio.run_coroutine_threadsafe(__test_helper_tp_amend(plugin), loop))
            waited.append(lock.contended.wait(timeout=10.0))

        plugin.during['/v5/position/trading-stop'] = orphan_write
        await plugin._retire_orphan_failsafe_components(plugin._market, rows)
        await asyncio.wrap_future(exits[0])

    asyncio.run(scenario())
    # The exit merged after the removal settled: only its own write was in
    # flight, and it went out last, without the orphaned component.
    assert waited == [True]
    assert in_flight_at_exit == [1]
    assert __test_helper_levels(plugin)[2:] == [('0', '90000', '0'), ('110000', '90000', '0')]


def __test_orphan_removal_waits_out_an_exit_write_in_flight__(tmp_path):
    plugin = __test_helper_hedge_orphan(tmp_path, "exit-then-orphan")
    plugin.responses = [{}]
    rows = [__test_helper_view(idx=1, size='0.04')]

    def exit_write(_body) -> None:
        del plugin.during['/v5/position/trading-stop']
        asyncio.run(plugin._retire_orphan_failsafe_components(plugin._market, rows))

    plugin.during['/v5/position/trading-stop'] = exit_write
    asyncio.run(__test_helper_tp_amend(plugin))
    # The removal sent nothing while the exit's write was in flight ...
    assert __test_helper_levels(plugin)[2:] == [('110000', '89000', '0')]
    assert 'entry-2' in plugin._trading_stop_layers_map()[1].failsafes

    # ... and the next pass removes the component.
    plugin.responses = [{}]
    asyncio.run(plugin._retire_orphan_failsafe_components(plugin._market, rows))
    assert __test_helper_levels(plugin)[2:] == [('110000', '89000', '0'),
                                                ('110000', '90000', '0')]


# === Writes of the fail-safe and the exits overlapping =====================

def __test_failsafe_update_waits_out_an_exit_write_in_flight__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "exit-then-failsafe", [
        __test_helper_position(idx=1), {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    plugin.responses = [{}, __test_helper_position(idx=1, tp='110000', sl='90000', seq=11), {}]
    actuator = plugin.publish_native_failsafe_sl
    assert actuator is not None
    waiting = threading.Event()
    idle = plugin._await_protection_idle

    async def observed_idle(key: str) -> None:
        waiting.set()
        await idle(key)

    plugin._await_protection_idle = observed_idle
    reads_during_exit: list[int] = []

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        moves: list = []

        def exit_write(_body) -> None:
            # The fail-safe moves while the exit's write is in flight (a
            # re-drive after the dispatch bridge timed out).
            del plugin.during['/v5/position/trading-stop']
            moves.append(asyncio.run_coroutine_threadsafe(
                actuator(__test_helper_snapshot(88000.0, generation=2)), loop))
            assert waiting.wait(timeout=10.0)
            reads_during_exit.append(sum(1 for endpoint, _, _ in plugin.calls
                                         if endpoint == '/v5/position/list'))

        plugin.during['/v5/position/trading-stop'] = exit_write
        await plugin.amend_bracket('BTCUSDT', '1', side='sell', tp_price=110000.0,
                                   sl_price=None, trail_offset=None, qty=0.02,
                                   coid='tp-attach')
        await asyncio.wrap_future(moves[0])

    asyncio.run(scenario())
    # The fail-safe write neither read nor merged before the exit's answer:
    # it went out last, the new stop beside the exit's take-profit.
    assert reads_during_exit == [1]
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('110000', '90000', '0'),
                                            ('110000', '88000', '0')]


# === A removal cut short by a crash ========================================

def __test_helper_two_parents(tmp_path, name: str) -> _FailsafeFake:
    """entry-1 with a live stop leg and entry-2 without one, both carrying a fail-safe."""
    plugin = __test_helper_plugin(tmp_path, name, [
        __test_helper_position(size='0.04'), {},
        __test_helper_position(size='0.04', sl='90000', seq=11), {}])
    __test_helper_entry(plugin, 'entry-1', pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(89000.0, ref='entry-2'))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '89000', '0')]
    return plugin


def __test_orphan_removal_cut_short_by_a_crash_is_sent_by_the_restarted_process__(tmp_path):
    plugin = __test_helper_two_parents(tmp_path, "orphan-crash")
    fresh = __test_helper_restarted(plugin, [{}])
    rows = [__test_helper_view(size='0.04')]
    restarted: list[_FailsafeFake] = []

    def crash(_body) -> None:
        # The process dies with the removal in flight; the next one opens
        # the journal as it was then.
        del fresh.during['/v5/position/trading-stop']
        again = __test_helper_restarted(fresh, [{}])
        asyncio.run(again._retire_orphan_failsafe_components(again._market, rows))
        restarted.append(again)

    fresh.during['/v5/position/trading-stop'] = crash
    asyncio.run(fresh._retire_orphan_failsafe_components(fresh._market, rows))
    (again,) = restarted
    assert __test_helper_levels(again) == [('0', '90000', '0')]


def __test_clear_cut_short_by_a_crash_is_sent_by_the_restarted_process__(tmp_path):
    plugin = __test_helper_two_parents(tmp_path, "clear-crash")
    plugin.responses = [__test_helper_position(size='0.04', sl='89000', seq=12), {}]
    rows = [__test_helper_view(size='0.04', sl='89000', seq=12)]
    restarted: list[_FailsafeFake] = []

    def crash(_body) -> None:
        del plugin.during['/v5/position/trading-stop']
        again = __test_helper_restarted(plugin, [{}])
        asyncio.run(again._retire_orphan_failsafe_components(again._market, rows))
        restarted.append(again)

    plugin.during['/v5/position/trading-stop'] = crash
    # entry-2's last stop leg retired: the engine clears its component.
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-2', generation=2))
    (again,) = restarted
    assert __test_helper_levels(again) == [('0', '90000', '0')]
    # The process that lived on saw its clear land: nothing is left clearing.
    assert plugin._trading_stop_layers_map()[0].clearing == {}


# === The exposure a removal goes by ========================================

def __test_orphan_removal_waits_for_a_current_view_of_the_exposure__(tmp_path):
    plugin = __test_helper_two_parents(tmp_path, "orphan-stale-rows")
    # A push already showed foreign exposure joining the position; the
    # reconcile snapshot read before it shows the run's share only.
    plugin._record_position_views([__test_helper_view(size='0.06', sl='89000', seq=13)])
    plugin.responses = [{}]
    asyncio.run(plugin._retire_orphan_failsafe_components(
        plugin._market, [__test_helper_view(size='0.04', sl='89000', seq=12)]))
    assert len(__test_helper_bodies(plugin)) == 2
    assert 'entry-2' in plugin._trading_stop_layers_map()[0].failsafes
    # A current view of the shared position takes every fail-safe stop off.
    asyncio.run(plugin._retire_orphan_failsafe_components(
        plugin._market, [__test_helper_view(size='0.06', sl='89000', seq=13)]))
    assert __test_helper_levels(plugin)[2:] == [('0', '0', '0')]


def __test_failsafe_write_refuses_a_position_read_older_than_a_view_seen__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "write-stale-read", [
        __test_helper_position(seq=12)])
    __test_helper_entry(plugin)
    plugin._record_position_views([__test_helper_view(size='0.05', seq=13)])
    with pytest.raises(BybitError, match="older than a view"):
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    assert __test_helper_bodies(plugin) == []


# === A delayed fire, ranked by the levels that stood =======================

def __test_delayed_fire_is_ranked_by_the_levels_standing_when_it_executed__(
        tmp_path, monkeypatch):
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, "fired-delayed", [
        __test_helper_position(seq=50), {}, __test_helper_position(sl='90000', seq=51),
        __test_helper_position(sl='90000', seq=52), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1', coid='leg-1', pine_id='SL-1', level=90000.0)
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-2', pine_id='SL-2',
                           from_entry='Long2', level=92000.0)
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    clock[0] = base_ms + 1_000
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    # Long after the fire, entry-2's stop loosens past entry-1's.
    clock[0] = base_ms + 300_000
    __test_helper_publish(plugin, __test_helper_snapshot(88000.0, ref='entry-2',
                                                         generation=2))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '88000', '0')]

    fire = __test_helper_fire()
    fire['execTime'] = str(base_ms + 100_000)
    events = __test_helper_executions(plugin, fire)
    assert [(e.leg_type, e.pine_id, e.from_entry) for e in events] == [
        (LegType.STOP_LOSS, 'SL-1', 'Long')]


# === The fired field names the exit ========================================

def __test_static_stop_fire_beside_a_trailing_only_exit_is_external__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fired-trail-only", [{}, {}],
                                  mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin, 'entry-1', qty=0.02, pine_id='Long')
    emulator = __test_helper_hedge_emulator(plugin)
    asyncio.run(emulator.run_exit_bracket(__test_helper_hedge_exit('TR', trail=50.0), plugin))
    assert [body['stopLoss'] for body in __test_helper_bodies(plugin)] == ['0']

    # The trailing exit sent no static stop: a fired stop-loss is not its own.
    events = __test_helper_executions(plugin, __test_helper_fire('fs-5'))
    assert [e for e in events if e.leg_type is LegType.STOP_LOSS] == []
    assert __test_helper_audits(plugin, 'venue_bracket_fill_attributed') == []
    # A fired trailing stop is.
    events = __test_helper_executions(plugin, __test_helper_fire('fs-6',
                                                                 stop_type='TrailingStop'))
    assert [(e.leg_type, e.pine_id) for e in events] == [(LegType.TRAILING_STOP, 'TR')]


# === A stop the shared position cannot carry ===============================

@pytest.mark.usefixtures('__test_helper_script')
@pytest.mark.parametrize('while_shared', ['quiet', 'refused-and-healed'])
def __test_shared_clear_suspends_the_other_parent_until_the_position_is_exclusive__(
        tmp_path, while_shared):
    plugin = __test_helper_plugin(tmp_path, f"suspended-{while_shared}", [
        __test_helper_position(seq=5), {}, __test_helper_position(sl='90000', seq=6), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1')
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-sl2', from_entry='Long2',
                           level=92000.0)
    engine = __test_helper_engine(plugin, (('entry-1', 'leg-sl', 'Long', 90000.0),
                                           ('entry-2', 'leg-sl2', 'Long2', 92000.0)))
    manager = engine._native_failsafe_manager
    state = manager.get_state('entry-2')
    assert state is not None
    now = time.time() * 1000

    def feed(*rows: dict) -> None:
        plugin._feed_native_failsafe_observations(list(rows), plugin._market,
                                                  read_started_at=None)

    engine.drive_native_failsafe(now_ms=now)
    feed(__test_helper_view(sl='90000', seq=7))
    engine.drive_native_failsafe(now_ms=now + 1_000)
    assert state.health is FailsafeHealth.HEALTHY

    # Foreign exposure joins; entry-1's last stop leg ends: its clear takes
    # entry-2's stop off the shared position too.
    manager.recompute_worst_sl(parent_entry_dispatch_ref='entry-1', active_sl_levels=[],
                               now_ms=now + 2_000)
    plugin.responses = [__test_helper_position(size='0.05', sl='90000', seq=8), {}]
    engine.drive_native_failsafe(now_ms=now + 2_000)
    assert __test_helper_levels(plugin)[-1] == ('0', '0', '0')
    assert plugin._trading_stop_layers_map()[0].suspended == {
        'entry-2': (92000.0, None, None)}
    shared = __test_helper_view(size='0.05', seq=9)
    feed(shared)
    engine.drive_native_failsafe(now_ms=now + 3_000)
    wanted = 92000.0
    if while_shared == 'refused-and-healed':
        # entry-2 moves its stop while the position is shared: every write
        # is refused, the parent degrades and the bot's own re-arm keeps
        # being refused, its absence never judged an edit.
        wanted = 93000.0
        manager.recompute_worst_sl(parent_entry_dispatch_ref='entry-2',
                                   active_sl_levels=[wanted], now_ms=now + 4_000)
        plugin.responses = [__test_helper_position(size='0.05', seq=10)] * 40
        for step in range(5, 200, 5):
            engine.drive_native_failsafe(now_ms=now + step * 1_000)
            feed(__test_helper_view(size='0.05', seq=10))
        assert state.health in (FailsafeHealth.DEGRADED, FailsafeHealth.DEGRADING)
        assert plugin._trading_stop_layers_map()[0].suspended == {
            'entry-2': (wanted, None, None)}
    assert state.owner is FailsafeOwner.ENGINE_FAILSAFE
    assert not engine.quarantined and plugin.quarantines == []
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '0', '0')]

    # The foreign exposure leaves: the reconcile pass writes the suspended
    # stop again, and the venue carrying it confirms the parent.
    plugin.responses = [__test_helper_position(seq=50), {}]
    asyncio.run(plugin._rearm_suspended_failsafe_components(
        plugin._market, [__test_helper_view(seq=50)]))
    assert __test_helper_levels(plugin)[-1] == ('0', f'{wanted:g}', '0')
    assert plugin._trading_stop_layers_map()[0].suspended == {}
    plugin.responses = [__test_helper_position(sl=f'{wanted:g}', seq=52)] * 4
    for step in range(300, 1000, 100):
        feed(__test_helper_view(sl=f'{wanted:g}', seq=51))
        engine.drive_native_failsafe(now_ms=now + step * 1_000)
    assert state.health is FailsafeHealth.HEALTHY
    assert state.owner is FailsafeOwner.ENGINE_FAILSAFE
    assert not engine.quarantined and plugin.quarantines == []
    # The bot's own re-arm found the stop in place: nothing more was sent.
    assert __test_helper_levels(plugin) == [
        ('0', '90000', '0'), ('0', '0', '0'), ('0', f'{wanted:g}', '0')]


def __test_suspended_stop_of_a_parent_without_stop_legs_is_dropped__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "suspended-orphan", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
        __test_helper_position(size='0.05', sl='90000', seq=12), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-1', generation=2))
    assert plugin._trading_stop_layers_map()[0].suspended == {
        'entry-2': (92000.0, None, None)}

    # entry-2's stop legs ended meanwhile: nothing is written again.
    fresh = __test_helper_restarted(plugin)
    asyncio.run(fresh._rearm_suspended_failsafe_components(
        fresh._market, [__test_helper_view(seq=20)]))
    assert __test_helper_bodies(fresh) == []
    assert fresh._trading_stop_layers_map()[0].suspended == {}


def __test_suspended_stop_is_not_written_while_the_position_stays_shared__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "suspended-shared", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
        __test_helper_position(size='0.05', sl='90000', seq=12), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-sl2', from_entry='Long2',
                           level=92000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-1', generation=2))

    # A restarted process keeps the suspension; a shared or a stale view of
    # the position writes nothing.
    fresh = __test_helper_restarted(plugin)
    __test_helper_push(fresh, __test_helper_view(size='0.05', seq=30))
    for rows in ([__test_helper_view(size='0.05', seq=31)], [__test_helper_view(seq=29)], []):
        asyncio.run(fresh._rearm_suspended_failsafe_components(fresh._market, rows))
    assert __test_helper_bodies(fresh) == []
    assert fresh._trading_stop_layers_map()[0].suspended == {
        'entry-2': (92000.0, None, None)}
    # A stop someone puts on the shared position is still judged by the guard.
    for seq in (32, 33):
        __test_helper_push(fresh, __test_helper_view(size='0.05', sl='88000', seq=seq))
    assert __test_helper_kinds(fresh) == [QuarantineKind.EXTERNAL_INTERVENTION]


@pytest.mark.usefixtures('__test_helper_script')
def __test_refused_update_on_a_shared_position_degrades_without_an_external_edit__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "suspended-refused", [
        __test_helper_position(seq=5), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin)
    engine = __test_helper_engine(plugin)
    state = engine._native_failsafe_manager.get_state('entry-1')
    assert state is not None
    now = time.time() * 1000

    def feed(*rows: dict) -> None:
        plugin._feed_native_failsafe_observations(list(rows), plugin._market,
                                                  read_started_at=None)

    engine.drive_native_failsafe(now_ms=now)
    feed(__test_helper_view(sl='90000', seq=6))
    engine.drive_native_failsafe(now_ms=now + 1_000)
    assert state.health is FailsafeHealth.HEALTHY

    # Foreign exposure joined, then the stop moves: every write is refused,
    # the self-heal re-arms keep being refused, while the venue still shows
    # the bot's own older stop.
    engine._native_failsafe_manager.recompute_worst_sl(
        parent_entry_dispatch_ref='entry-1', active_sl_levels=[91000.0], now_ms=now + 2_000)
    plugin.responses = [__test_helper_position(size='0.05', sl='90000', seq=7)] * 60
    for step in range(3, 300, 5):
        engine.drive_native_failsafe(now_ms=now + step * 1_000)
        feed(__test_helper_view(size='0.05', sl='90000', seq=7))
    assert state.health is FailsafeHealth.DEGRADED
    assert state.owner is FailsafeOwner.ENGINE_FAILSAFE
    assert not engine.quarantined and plugin.quarantines == []

    # The position is the run's alone again: the refused level is written.
    plugin.responses = [__test_helper_position(sl='90000', seq=60), {}]
    asyncio.run(plugin._rearm_suspended_failsafe_components(
        plugin._market, [__test_helper_view(sl='90000', seq=60)]))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '91000', '0')]
    plugin.responses = [__test_helper_position(sl='91000', seq=62)] * 4
    for step in range(300, 1000, 100):
        feed(__test_helper_view(sl='91000', seq=61))
        engine.drive_native_failsafe(now_ms=now + step * 1_000)
    assert state.health is FailsafeHealth.HEALTHY
    assert state.owner is FailsafeOwner.ENGINE_FAILSAFE
    assert not engine.quarantined and plugin.quarantines == []


@pytest.mark.parametrize('rearm_answer', ['lost', 'server-timeout', 'refused', 'shared-again'])
def __test_rearm_is_one_merged_write_kept_suspended_until_it_is_answered__(
        tmp_path, rearm_answer):
    plugin = __test_helper_plugin(tmp_path, f"rearm-{rearm_answer}", [
        __test_helper_position(size='0.03'), {},
        __test_helper_position(size='0.03', sl='90000', seq=11),
        __test_helper_position(size='0.03', sl='90000', seq=12), {},
        __test_helper_position(size='0.05', sl='89000', seq=13), {}])
    for coid, pine_id in (('entry-1', 'Long'), ('entry-2', 'Long2'), ('entry-3', 'Long3')):
        __test_helper_entry(plugin, coid, qty=0.01, pine_id=pine_id)
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-2', from_entry='Long2', level=92000.0)
    __test_helper_stop_leg(plugin, 'entry-3', coid='leg-3', from_entry='Long3', level=89000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    __test_helper_publish(plugin, __test_helper_snapshot(89000.0, ref='entry-3'))
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-1', generation=2))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '89000', '0'),
                                            ('0', '0', '0')]
    suspended = {'entry-2': (92000.0, None, None), 'entry-3': (89000.0, None, None)}
    assert plugin._trading_stop_layers_map()[0].suspended == suspended

    exclusive = [__test_helper_view(size='0.02', seq=20)]
    first = {
        'lost': [__test_helper_position(size='0.02', seq=21), BybitConnectionError("HTTP 503")],
        'server-timeout': [__test_helper_position(size='0.02', seq=21),
                           BybitAPIError("server timeout", ret_code=10016)],
        'refused': [__test_helper_position(size='0.02', seq=21),
                    BybitAPIError("StopLoss set for Buy position should lower than base_price",
                                  ret_code=10001)],
        'shared-again': [__test_helper_position(size='0.05', seq=21)],
    }[rearm_answer]
    plugin.responses = first
    asyncio.run(plugin._rearm_suspended_failsafe_components(plugin._market, exclusive))
    # Both parents stay suspended, so a bare venue is reported for neither
    # (entry-1's report confirms its clear).
    assert plugin._trading_stop_layers_map()[0].suspended == suspended
    assert __test_helper_feed(plugin, [__test_helper_view(size='0.02', seq=22)]) == [
        ('entry-1', None, None, None)]

    plugin.responses = [__test_helper_position(size='0.02', seq=23), {}]
    asyncio.run(plugin._rearm_suspended_failsafe_components(
        plugin._market, [__test_helper_view(size='0.02', seq=23)]))
    # Every attempt carried both stops in one merged write: never entry-2's
    # 92000 alone, which would be a tighter stop on the whole position.
    rearms = __test_helper_levels(plugin)[3:]
    assert rearms and set(rearms) == {('0', '89000', '0')}
    assert plugin._trading_stop_layers_map()[0].suspended == {}
    assert sorted(__test_helper_feed(plugin, [__test_helper_view(size='0.02', sl='89000',
                                                                 seq=24)])) == [
        ('entry-1', None, None, None), ('entry-2', 92000.0, None, None),
        ('entry-3', 89000.0, None, None)]


@pytest.mark.usefixtures('__test_helper_script')
def __test_foreign_exposure_joining_an_armed_stop_takes_it_off__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "foreign-joins", [__test_helper_position(seq=5), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin)
    engine = __test_helper_engine(plugin)
    state = engine._native_failsafe_manager.get_state('entry-1')
    assert state is not None
    now = time.time() * 1000

    def feed(*rows: dict) -> None:
        plugin._feed_native_failsafe_observations(list(rows), plugin._market,
                                                  read_started_at=None)

    engine.drive_native_failsafe(now_ms=now)
    feed(__test_helper_view(sl='90000', seq=6))
    engine.drive_native_failsafe(now_ms=now + 1_000)
    assert state.health is FailsafeHealth.HEALTHY

    # Foreign exposure joins; no parent is cleared or amended. The Full stop
    # would close that exposure too: the reconcile pass takes it off.
    shared = [__test_helper_view(size='0.05', sl='90000', seq=7)]
    plugin.responses = [{}]
    feed(*shared)
    asyncio.run(plugin._retire_orphan_failsafe_components(plugin._market, shared))
    asyncio.run(plugin._rearm_suspended_failsafe_components(plugin._market, shared))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '0', '0')]
    assert plugin._trading_stop_layers_map()[0].suspended == {
        'entry-1': (90000.0, None, None)}
    feed(__test_helper_view(size='0.05', seq=8))
    engine.drive_native_failsafe(now_ms=now + 2_000)
    assert state.owner is FailsafeOwner.ENGINE_FAILSAFE
    assert not engine.quarantined and plugin.quarantines == []

    # The foreign exposure leaves: the stop comes back and confirms.
    plugin.responses = [__test_helper_position(seq=10), {}]
    rows = [__test_helper_view(seq=9)]
    asyncio.run(plugin._retire_orphan_failsafe_components(plugin._market, rows))
    asyncio.run(plugin._rearm_suspended_failsafe_components(plugin._market, rows))
    assert __test_helper_levels(plugin)[-1] == ('0', '90000', '0')
    feed(__test_helper_view(sl='90000', seq=11))
    engine.drive_native_failsafe(now_ms=now + 3_000)
    assert state.health is FailsafeHealth.HEALTHY
    assert state.owner is FailsafeOwner.ENGINE_FAILSAFE
    assert not engine.quarantined and plugin.quarantines == []


@pytest.mark.parametrize('amendment', ['landed', 'lost', 'refused', 'in-flight',
                                       'lost-then-seen'])
def __test_fire_is_ranked_by_the_stop_the_venue_is_known_to_carry__(
        tmp_path, monkeypatch, amendment):
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, f"fired-{amendment}", [
        __test_helper_position(seq=50), {}, __test_helper_position(sl='90000', seq=51)])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1', coid='leg-1', pine_id='SL-1', level=90000.0)
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-2', pine_id='SL-2',
                           from_entry='Long2', level=92000.0)
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    clock[0] = base_ms + 1_000
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))

    # entry-2 loosens past entry-1: the venue's stop becomes 88000 once the
    # write lands, and stays entry-1's 90000 until then.
    clock[0] = base_ms + 300_000
    answer = {
        'landed': {}, 'in-flight': {}, 'lost': BybitConnectionError("HTTP 503"),
        'lost-then-seen': BybitConnectionError("HTTP 503"),
        'refused': BybitAPIError("StopLoss set for Buy position should lower than "
                                 "base_price", ret_code=10001),
    }[amendment]
    plugin.responses = [__test_helper_position(sl='90000', seq=52), answer]
    during: list = []
    if amendment == 'in-flight':
        def fire_in_flight(_body) -> None:
            fire = __test_helper_fire('fs-in-flight')
            fire['execTime'] = str(base_ms + 300_500)
            during.extend(__test_helper_executions(plugin, fire))
        plugin.during['/v5/position/trading-stop'] = fire_in_flight
    try:
        __test_helper_publish(plugin, __test_helper_snapshot(88000.0, ref='entry-2',
                                                             generation=2))
    except Exception as raised:
        assert amendment in ('lost', 'refused', 'lost-then-seen'), raised
    if amendment == 'in-flight':
        assert [(e.leg_type, e.pine_id) for e in during] == [(LegType.STOP_LOSS, 'SL-1')]
        return
    clock[0] = base_ms + 350_000
    if amendment == 'lost-then-seen':
        __test_helper_feed(plugin, [__test_helper_view(sl='88000', seq=53)])

    fire = __test_helper_fire()
    fire['execTime'] = str(base_ms + 400_000)
    events = __test_helper_executions(plugin, fire)
    expected = 'SL-2' if amendment in ('landed', 'lost-then-seen') else 'SL-1'
    assert [(e.leg_type, e.pine_id) for e in events] == [(LegType.STOP_LOSS, expected)]


@pytest.mark.parametrize('attributed', ['in-flight', 'after-the-answer'])
@pytest.mark.parametrize(('price', 'expected'), [('88010', 'SL-2'), ('89990', 'SL-1')])
def __test_fire_between_a_request_and_its_answer_is_ranked_by_its_price__(
        tmp_path, monkeypatch, attributed, price, expected):
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, f"fired-window-{attributed}-{price}", [
        __test_helper_position(seq=50), {}, __test_helper_position(sl='90000', seq=51)])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1', coid='leg-1', pine_id='SL-1', level=90000.0)
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-2', pine_id='SL-2',
                           from_entry='Long2', level=92000.0)
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    clock[0] = base_ms + 1_000
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))

    # entry-2 loosens past entry-1 (the venue's stop goes from 90000 to
    # 88000), and the stop fires between the request and its answer: the
    # venue may have carried either, and the fill price tells which.
    clock[0] = base_ms + 300_000
    plugin.responses = [__test_helper_position(sl='90000', seq=52), {}]
    fire = __test_helper_fire('fs-window')
    fire['execTime'] = str(base_ms + 300_500)
    fire['execPrice'] = price
    events: list = []

    def in_request(_body) -> None:
        clock[0] = base_ms + 301_000
        if attributed == 'in-flight':
            events.extend(__test_helper_executions(plugin, fire))

    plugin.during['/v5/position/trading-stop'] = in_request
    __test_helper_publish(plugin, __test_helper_snapshot(88000.0, ref='entry-2',
                                                         generation=2))
    if attributed == 'after-the-answer':
        clock[0] = base_ms + 302_000
        events.extend(__test_helper_executions(plugin, fire))
    assert [(e.leg_type, e.pine_id) for e in events] == [(LegType.STOP_LOSS, expected)]


def __test_trailing_fire_beside_a_static_failsafe_stop_is_external__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "fired-trail-static", [
        __test_helper_position(seq=50), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin)
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    # The fail-safe put no trailing distance on the venue: a fired trailing
    # stop is not its own.
    events = __test_helper_executions(plugin, __test_helper_fire('fs-7',
                                                                 stop_type='TrailingStop'))
    assert [e for e in events if e.leg_type in (LegType.STOP_LOSS, LegType.TRAILING_STOP)] == []
    assert __test_helper_audits(plugin, 'native_failsafe_fill_attributed') == []


@pytest.mark.parametrize('arm', ['landed', 'lost'])
@pytest.mark.parametrize('clear', ['landed', '34040', 'lost', 'refused'])
@pytest.mark.parametrize('executed', ['before-the-arm', 'within-the-bound-before-the-arm',
                                      'within-the-bound-after-the-arm', 'while-armed',
                                      'within-the-bound-before-the-clear',
                                      'within-the-clock-bound', 'past-the-clock-bound'])
def __test_fire_beyond_the_venue_clock_bound_of_a_stop_is_external__(
        tmp_path, monkeypatch, arm, clear, executed):
    """A fire is the fail-safe's only when every clock offset puts it in the known stand.

    The venue clock trails the local one by at most the trail bound and
    leads it by at most the lead bound, on both sides of the stand: the arm
    left at its send time, and a clear the venue confirmed took the stop off
    before its answer; a clear never confirmed leaves the stop possibly
    standing. A fire that only some offsets put inside the stand may as well
    be a stop someone set right after the clear (or one that stood right
    before the arm): it claims nothing and is judged as ambiguous. An arm
    whose write was lost on the way leaves its stop only possibly standing:
    a fire inside its stand may be a stop someone else set, so it is
    ambiguous too. A fire no offset puts inside is external.
    """
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    arm_answer = {'landed': {}, 'lost': BybitConnectionError("HTTP 503")}[arm]
    plugin = __test_helper_plugin(tmp_path, f"fired-bound-{arm}-{clear}-{executed}", [
        __test_helper_position(seq=50), arm_answer])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    try:
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    except Exception as raised:
        assert arm == 'lost', raised

    clock[0] = base_ms + 300_000
    plugin.responses = [__test_helper_position(sl='90000' if arm == 'landed' else '0', seq=51), {
        'landed': {}, '34040': BybitAPIError("not modified", ret_code=34040),
        'lost': BybitConnectionError("HTTP 503"),
        'refused': BybitAPIError("params error", ret_code=10001),
    }[clear]]

    def answered(_body) -> None:
        clock[0] = base_ms + 301_000

    plugin.during['/v5/position/trading-stop'] = answered
    try:
        __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))
    except Exception as raised:
        assert clear in ('lost', 'refused'), raised
    fire = __test_helper_fire('fs-bound')
    fire['execTime'] = str({
        'before-the-arm': base_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1_000,
        'within-the-bound-before-the-arm': base_ms - VENUE_CLOCK_TRAIL_MAX_MS // 2,
        'within-the-bound-after-the-arm': base_ms + VENUE_CLOCK_LEAD_MAX_MS // 2,
        'while-armed': base_ms + 150_000,
        'within-the-bound-before-the-clear': base_ms + 301_000 - VENUE_CLOCK_TRAIL_MAX_MS // 2,
        'within-the-clock-bound': base_ms + 301_000 + VENUE_CLOCK_LEAD_MAX_MS - 1_000,
        'past-the-clock-bound': base_ms + 301_000 + VENUE_CLOCK_LEAD_MAX_MS + 5_000,
    }[executed])
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))
    events = __test_helper_executions(plugin, fire)
    confirmed = clear in ('landed', '34040')
    standing = 'owned' if arm == 'landed' else 'ambiguous'
    verdict = {
        'before-the-arm': 'external',
        'within-the-bound-before-the-arm': 'ambiguous',
        'within-the-bound-after-the-arm': 'ambiguous',
        'while-armed': standing,
        'within-the-bound-before-the-clear': 'ambiguous' if confirmed else standing,
        'within-the-clock-bound': 'ambiguous' if confirmed else standing,
        'past-the-clock-bound': 'external' if confirmed else standing,
    }[executed]
    assert [(e.leg_type, e.pine_id) for e in events
            if e.leg_type in (LegType.STOP_LOSS, LegType.TRAILING_STOP)] == (
        [(LegType.STOP_LOSS, 'SL-1')] if verdict == 'owned' else [])
    assert entered == {'owned': [], 'ambiguous': [True], 'external': [False]}[verdict]


@pytest.mark.parametrize('bound', [None, 650])
@pytest.mark.parametrize('executed', ['after-the-arm', 'after-the-clear'])
def __test_fire_seconds_from_a_stand_boundary_is_decided_on_a_proven_clock__(
        tmp_path, monkeypatch, executed, bound):
    """A fire five seconds after the arm's send or nine after the clear's answer, by the clock bound.

    By the wide bounds the fire may have happened at a local time up to the
    lead bound before its ``execTime``: both fires reach across a boundary
    of the stand and are ambiguous. With the clock proven within 650 ms
    (``bound``), the fire after the arm lies inside the stand whole and is
    the fail-safe's, the one after the clear outside it and external.
    """
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, f"fired-proven-{executed}-{bound}", [
        __test_helper_position(seq=50), {}])
    plugin._process_started_ms = base_ms - 60_000
    plugin.venue_clock_bound_ms = None if bound is None else lambda _from_ms, _to_ms: bound
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    clock[0] = base_ms + 300_000
    plugin.responses = [__test_helper_position(sl='90000', seq=51), {}]

    def answered(_body) -> None:
        clock[0] = base_ms + 301_000

    plugin.during['/v5/position/trading-stop'] = answered
    __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))
    fire = __test_helper_fire('fs-proven')
    fire['execTime'] = str({'after-the-arm': base_ms + 5_000,
                            'after-the-clear': base_ms + 310_000}[executed])
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))

    events = __test_helper_executions(plugin, fire)

    verdict = 'ambiguous' if bound is None else {
        'after-the-arm': 'owned', 'after-the-clear': 'external'}[executed]
    assert [(e.leg_type, e.pine_id) for e in events
            if e.leg_type in (LegType.STOP_LOSS, LegType.TRAILING_STOP)] == (
        [(LegType.STOP_LOSS, 'SL-1')] if verdict == 'owned' else [])
    assert entered == {'owned': [], 'ambiguous': [True], 'external': [False]}[verdict]


def __test_helper_armed_and_cleared(tmp_path, monkeypatch, name: str, *, arm_rtt_ms: int,
                                    bound: int | None) -> tuple[_FailsafeFake, int]:
    """A fail-safe stop armed at ``base`` (answered ``arm_rtt_ms`` later) and cleared at ``base + 300 s``.

    The clear is answered one second after it left. ``bound`` stands in for
    the core's clock hook (``None``: unwired). Returns ``(plugin, base)``.
    """
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, name, [__test_helper_position(seq=50), {}])
    plugin._process_started_ms = base_ms - 60_000
    plugin.venue_clock_bound_ms = None if bound is None else lambda _from_ms, _to_ms: bound
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    plugin.during['/v5/position/trading-stop'] = (
        lambda _body: clock.__setitem__(0, base_ms + arm_rtt_ms))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    clock[0] = base_ms + 300_000
    plugin.responses = [__test_helper_position(sl='90000', seq=51), {}]
    plugin.during['/v5/position/trading-stop'] = (
        lambda _body: clock.__setitem__(0, base_ms + 301_000))
    __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))
    return plugin, base_ms


@pytest.mark.parametrize('bound', [None, 650])
@pytest.mark.parametrize('edge', ['arm', 'clear'])
def __test_fire_reaching_into_a_stand_write_is_ambiguous__(tmp_path, monkeypatch, edge, bound):
    """The fail-safe stop surely stood only from the arm's answer to the clear's send.

    The venue may take a write at any moment between its send and its
    answer. A fire whose local range reaches into the arm (sent at ``base``,
    answered two seconds later) may predate its taking; one reaching into
    the clear (sent at ``base + 300 s``, answered a second later) may follow
    it: either may be another stop's, so the fire is ambiguous, with and
    without the clock bound.
    """
    plugin, base_ms = __test_helper_armed_and_cleared(
        tmp_path, monkeypatch, f"fired-edge-{edge}-{bound}", arm_rtt_ms=2_000, bound=bound)
    lead_ms = VENUE_CLOCK_LEAD_MAX_MS if bound is None else bound
    trail_ms = VENUE_CLOCK_TRAIL_MAX_MS if bound is None else bound
    fire = __test_helper_fire('fs-edge')
    fire['execTime'] = str({'arm': base_ms + lead_ms + 500,
                            'clear': base_ms + 300_000 - trail_ms + 500}[edge])
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))

    events = __test_helper_executions(plugin, fire)

    assert [e for e in events if e.leg_type in (LegType.STOP_LOSS, LegType.TRAILING_STOP)] == []
    assert entered == [True]


@pytest.mark.parametrize('bound', [None, 650])
def __test_fire_inside_the_sure_stand_is_the_failsafes__(tmp_path, monkeypatch, bound):
    """A fire whose whole local range lies between the arm's answer and the clear's send is the fail-safe's."""
    plugin, base_ms = __test_helper_armed_and_cleared(
        tmp_path, monkeypatch, f"fired-sure-{bound}", arm_rtt_ms=2_000, bound=bound)
    lead_ms = VENUE_CLOCK_LEAD_MAX_MS if bound is None else bound
    trail_ms = VENUE_CLOCK_TRAIL_MAX_MS if bound is None else bound
    for exec_ms in (base_ms + 2_000 + lead_ms, base_ms + 300_000 - trail_ms - 1):
        fire = __test_helper_fire(f"fs-sure-{exec_ms}")
        fire['execTime'] = str(exec_ms)
        assert plugin._failsafe_stop_label_within(
            fire, 'sell', plugin._venue_clock_bounds(exec_ms)) == (('SL-1', 'Long'), False)


@pytest.mark.parametrize('bound', [None, 650])
@pytest.mark.parametrize('late_ms', [0, 1])
def __test_fire_that_took_the_position_flat_is_the_failsafes_even_after_its_view__(
        tmp_path, monkeypatch, bound, late_ms):
    """The view of the flat position may arrive before the fire's execution: the stand held up to the fire.

    Measured live (bybit-inverse, 2026-12-14): the fail-safe stop fired at
    ``execTime`` T, the push of the flat position (``updatedTime`` T: a fill
    stamps it with its ``execTime``) arrived 255 ms after T on the local
    clock and tore the stand down, and the execution came 150 ms later. The
    stand's local end lay inside the fire's clock range, so the fire read
    as ambiguous. On the venue clock the stand held until the position went
    flat at T, and the fire executed then: it is the fail-safe's. A fire
    stamped after that moment executed on a flat position, which carries no
    stop: the flat view's moment is a boundary for it as before.
    """
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    monkeypatch.setattr('pynecore_bybit.protection.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, f"fired-flat-first-{bound}-{late_ms}", [
        __test_helper_position(seq=50), {}])
    plugin._process_started_ms = base_ms - 60_000
    plugin.venue_clock_bound_ms = None if bound is None else lambda _from_ms, _to_ms: bound
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    fired_ms = base_ms + 300_000
    clock[0] = fired_ms + 255
    flat = __test_helper_view(size='0', side='', sl='0', seq=100)
    flat['updatedTime'] = str(fired_ms)
    __test_helper_push(plugin, flat)
    assert __test_helper_stand_until(plugin, 'entry-1') == [fired_ms + 255]
    clock[0] = fired_ms + 405
    fire = __test_helper_fire('fs-flat-first')
    fire['execTime'] = str(fired_ms + late_ms)
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))

    events = __test_helper_executions(plugin, fire)

    owned = [(e.leg_type, e.pine_id) for e in events
             if e.leg_type in (LegType.STOP_LOSS, LegType.TRAILING_STOP)]
    if late_ms:
        assert owned == [] and entered == [True]
    else:
        assert owned == [(LegType.STOP_LOSS, 'SL-1')] and entered == []


@pytest.mark.parametrize('arm_rtt_ms', [0, 2_000])
def __test_a_proven_clock_never_changes_a_definite_failsafe_label__(
        tmp_path, monkeypatch, arm_rtt_ms):
    """With the clock bound, the label of a fire the wide bounds decide stays the same.

    The bound may only decide a fire the wide bounds leave ambiguous.
    """
    plugin, base_ms = __test_helper_armed_and_cleared(
        tmp_path, monkeypatch, f"fired-grid-{arm_rtt_ms}", arm_rtt_ms=arm_rtt_ms, bound=None)
    deltas = (-12_000, -10_001, -10_000, -1_001, -1_000, -651, -650, -1, 0, 1, 649, 650, 651,
              999, 1_000, 1_001, 2_000, 9_999, 10_000, 10_001, 12_000)
    decided = 0
    for anchor in (0, arm_rtt_ms, 300_000, 301_000):
        for delta in deltas:
            fire = __test_helper_fire('fs-grid')
            fire['execTime'] = str(base_ms + anchor + delta)
            wide = plugin._failsafe_stop_label_at(fire, 'sell')
            narrow = plugin._failsafe_stop_label_within(fire, 'sell', VenueClockBounds(650, 650))
            if not wide[1]:
                decided += 1
                assert narrow == wide, (anchor, delta, wide, narrow)
    assert decided


def __test_a_lost_clear_keeps_a_stand_record_that_closed_while_it_was_out__(
        tmp_path, monkeypatch):
    """A clear of unknown outcome undoes only its own mark, never what was journalled meanwhile.

    The fail-safe stop lands; its clear goes out, and while it is out the
    position is gone (the teardown closes the stand record half a second
    later). The clear then fails on the transport: its outcome is unknown,
    and it is judged as not taken, but the record stays closed where the
    teardown closed it. A fire two seconds after the clear's send may be the
    fail-safe's or another stop's; one an hour later is no fail-safe's.
    """
    base_ms = int(time.time() * 1000) - 900_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, "lost-clear-closed", [
        __test_helper_position(seq=50), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    plugin.during['/v5/position/trading-stop'] = lambda _body: clock.__setitem__(0, base_ms + 300)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    clock[0] = base_ms + 300_000
    plugin.responses = [__test_helper_position(sl='90000', seq=51),
                        BybitConnectionError("HTTP 503")]

    def position_gone_meanwhile(_body) -> None:
        clock[0] = base_ms + 300_500
        plugin._drop_trading_stop_layers(0)
        clock[0] = base_ms + 301_000

    plugin.during['/v5/position/trading-stop'] = position_gone_meanwhile
    with pytest.raises(OrderDispositionUnknownError):
        __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))

    assert __test_helper_stand_until(plugin, 'entry-1') == [base_ms + 300_500]
    labels = []
    for rel in (302_000, 3_600_000):
        fire = __test_helper_fire(f"fs-lost-{rel}")
        fire['execTime'] = str(base_ms + rel)
        labels.append(plugin._failsafe_stop_label_at(fire, 'sell'))
    assert labels == [(None, True), (None, False)]


@pytest.mark.parametrize('bound', [None, 650])
@pytest.mark.parametrize('settled', ['retry-landed', 'retry-34040', 'rearm-landed', 'restart'])
def __test_a_settled_lost_clear_leaves_its_window_ambiguous__(
        tmp_path, monkeypatch, settled, bound):
    """A stop fired after a clear of unknown outcome is no fail-safe's once a later write ends the stand.

    The fail-safe stop lands at ``base``; its clear leaves at ``base + 300 s``
    and its answer is lost, so the venue may have taken the stop off right
    then, and a stop someone set afterwards may have fired at
    ``base + 350 s``. A later write settles the stand at ``base + 400 s``:
    the retried clear lands or is answered "not modified", or the parent's
    stop is armed again (``rearm-landed``), also after a restart
    (``restart``). The fire, delivered after that, may be the fail-safe's
    or another stop's: it is ambiguous. One past the later write's answer is
    external after a clear, and the fail-safe's after the re-arm.
    """
    base_ms = int(time.time() * 1000) - 900_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, f"settled-lost-clear-{settled}-{bound}", [
        __test_helper_position(seq=50), {}])
    plugin._process_started_ms = base_ms - 60_000
    plugin.venue_clock_bound_ms = None if bound is None else lambda _from_ms, _to_ms: bound
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    plugin.during['/v5/position/trading-stop'] = lambda _body: clock.__setitem__(0, base_ms + 300)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    clock[0] = base_ms + 300_000
    plugin.responses = [__test_helper_position(sl='90000', seq=51),
                        BybitConnectionError("HTTP 503")]
    plugin.during['/v5/position/trading-stop'] = (
        lambda _body: clock.__setitem__(0, base_ms + 301_000))
    with pytest.raises(OrderDispositionUnknownError):
        __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))

    if settled == 'restart':
        plugin = __test_helper_restarted(plugin)
        plugin._process_started_ms = base_ms + 350_000
        plugin.venue_clock_bound_ms = None if bound is None else lambda _f, _t: bound
    clock[0] = base_ms + 400_000
    plugin.responses = [__test_helper_position(sl='0', seq=52), {
        'retry-34040': BybitAPIError("not modified", ret_code=34040)}.get(settled, {})]
    plugin.during['/v5/position/trading-stop'] = (
        lambda _body: clock.__setitem__(0, base_ms + 401_000))
    rearmed = settled in ('rearm-landed', 'restart')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0 if rearmed else None,
                                                         generation=3))

    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))
    fired = []
    for rel in (350_000, 460_000):
        fire = __test_helper_fire(f"fs-settled-{rel}")
        fire['execTime'] = str(base_ms + rel)
        fired.append([(e.leg_type, e.pine_id) for e in __test_helper_executions(plugin, fire)
                      if e.leg_type in (LegType.STOP_LOSS, LegType.TRAILING_STOP)])
    assert fired == [[], [(LegType.STOP_LOSS, 'SL-1')] if rearmed else []]
    assert entered == ([True] if rearmed else [True, False])


def __test_helper_armed_then_rearming(tmp_path, monkeypatch, name: str, during=None):
    """A fail-safe stop armed at ``base`` (landed), then a tighter one refused at ``base + 300 s``.

    ``during(plugin, clock, base)`` runs while the refused write is out. Returns
    ``(plugin, base)``.
    """
    base_ms = int(time.time() * 1000) - 900_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, name, [__test_helper_position(seq=50), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    plugin.during['/v5/position/trading-stop'] = lambda _body: clock.__setitem__(0, base_ms + 300)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    clock[0] = base_ms + 300_000
    plugin.responses = [__test_helper_position(sl='90000', seq=51),
                        BybitAPIError("params error", ret_code=10001)]

    def request(_body) -> None:
        if during is not None:
            during(plugin, clock, base_ms)
        clock[0] = base_ms + 301_000

    plugin.during['/v5/position/trading-stop'] = request
    with pytest.raises(ExchangeOrderRejectedError):
        __test_helper_publish(plugin, __test_helper_snapshot(91000.0, generation=2))
    return plugin, base_ms


def __test_a_refused_arm_leaves_nothing_of_itself_in_the_stand_record__(tmp_path, monkeypatch):
    """The stand record after a refused arm is the one before it: the open interval of the landed stop only."""
    plugin, base_ms = __test_helper_armed_then_rearming(tmp_path, monkeypatch, "refused-arm")

    record = plugin._failsafe_stop_records()['0:entry-1']
    assert record['intervals'] == [[base_ms, None, 90000.0, None, 'SL-1', True]]
    assert __test_helper_stand_until(plugin, 'entry-1') == [None]


def __test_a_refused_first_arm_leaves_no_stand_record__(tmp_path, monkeypatch):
    """A first arm the venue refused leaves no stand record behind."""
    plugin = __test_helper_plugin(tmp_path, "refused-first-arm", [
        __test_helper_position(seq=50), BybitAPIError("params error", ret_code=10001)])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    with pytest.raises(ExchangeOrderRejectedError):
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    assert plugin._failsafe_stop_records() == {}


def __test_a_refused_arm_keeps_a_stand_record_that_closed_while_it_was_out__(
        tmp_path, monkeypatch):
    """A refused arm undoes only the interval it opened, never what was journalled meanwhile.

    The landed stop's record is closed by the teardown of the position half
    a second into the refused write's request: it stays closed there, and
    the refused write's interval is gone. A fire an hour later is no
    fail-safe's.
    """

    def position_gone_meanwhile(gone: _FailsafeFake, clock: list[int], base_ms: int) -> None:
        clock[0] = base_ms + 300_500
        gone._drop_trading_stop_layers(0)

    plugin, base_ms = __test_helper_armed_then_rearming(
        tmp_path, monkeypatch, "refused-arm-closed", during=position_gone_meanwhile)

    record = plugin._failsafe_stop_records()['0:entry-1']
    assert [item[:2] for item in record['intervals']] == [[base_ms, base_ms + 300_500]]
    fire = __test_helper_fire('fs-refused-closed')
    fire['execTime'] = str(base_ms + 3_600_000)
    assert plugin._failsafe_stop_label_at(fire, 'sell') == (None, False)


def __test_helper_frozen_clock_plugin(tmp_path, monkeypatch, name: str, responses: list):
    """A fail-safe fake whose wall clock stands still: every write of it leaves in the same millisecond."""
    base_ms = int(time.time() * 1000) - 900_000
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: base_ms / 1000)
    plugin = __test_helper_plugin(tmp_path, name, responses)
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, pine_id='SL-1')
    __test_helper_push(plugin, __test_helper_view(seq=50))
    return plugin, base_ms


def __test_stand_intervals_of_one_millisecond_keep_their_own_times__(tmp_path, monkeypatch):
    """Two intervals of the same levels whose writes left in the same millisecond keep apart.

    The stop lands, the position is gone (the teardown closes the
    interval) and the same stop is armed again and lands, all in one
    millisecond: each interval keeps its own landing time.
    """
    plugin, base_ms = __test_helper_frozen_clock_plugin(tmp_path, monkeypatch, "same-ms", [
        __test_helper_position(seq=50), {}])
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    plugin._drop_trading_stop_layers(0)
    plugin.responses = [__test_helper_position(seq=51), {}]
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, generation=2))

    intervals = failsafe_module._stand_intervals(plugin._failsafe_stop_records()['0:entry-1'])
    assert len(intervals) == 2
    assert len({(item[0], item[2], item[3]) for item in intervals}) == 2
    assert [item[6] for item in intervals] == [base_ms, base_ms]


def __test_a_refused_arm_removes_only_the_interval_it_opened__(tmp_path, monkeypatch):
    """A refused arm takes out its own interval only, not a pending one of the same levels and millisecond.

    An arm of unknown outcome leaves a pending interval; the position is
    gone (the teardown closes it); the same stop is armed again in the same
    millisecond and refused: the earlier, closed pending interval stays.
    """
    plugin, base_ms = __test_helper_frozen_clock_plugin(tmp_path, monkeypatch, "refused-same-ms", [
        __test_helper_position(seq=50), BybitConnectionError("HTTP 503")])
    with pytest.raises(OrderDispositionUnknownError):
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))
    plugin._drop_trading_stop_layers(0)
    before = plugin._failsafe_stop_records()['0:entry-1']['intervals']
    assert before == [[base_ms, base_ms, 90000.0, None, 'SL-1', False]]
    plugin.responses = [__test_helper_position(seq=51),
                        BybitAPIError("params error", ret_code=10001)]
    with pytest.raises(ExchangeOrderRejectedError):
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0, generation=2))

    assert plugin._failsafe_stop_records()['0:entry-1']['intervals'] == before


def __test_stand_records_keep_the_six_field_intervals__(tmp_path, monkeypatch):
    """The journalled stand intervals keep their six fields, so a reader of that form loses nothing.

    The landing and leaving times live beside them in the record; this
    version reads them back: a fire reaching into the arm's request is
    ambiguous, one after its answer the fail-safe's.
    """
    plugin, base_ms = __test_helper_armed_and_cleared(
        tmp_path, monkeypatch, "six-field", arm_rtt_ms=2_000, bound=None)

    records = plugin._failsafe_stop_records()
    assert records and all(len(item) == 6 for record in records.values()
                           for item in record['intervals'])
    labels = []
    for exec_ms in (base_ms + VENUE_CLOCK_LEAD_MAX_MS + 500,
                    base_ms + 2_000 + VENUE_CLOCK_LEAD_MAX_MS):
        fire = __test_helper_fire(f"fs-six-{exec_ms}")
        fire['execTime'] = str(exec_ms)
        labels.append(plugin._failsafe_stop_label_at(fire, 'sell'))
    assert labels == [(None, True), (('SL-1', 'Long'), False)]


# === Suspended stops: every writer, every outcome ==========================

#: Parent ref, Pine entry id, stop leg exit id and fail-safe level of the
#: parents whose stops a shared position took off.
__test_helper_SUSPENDED = (('entry-1', 'Long', 'SL-1', 90000.0),
                           ('entry-2', 'Long2', 'SL-2', 92000.0),
                           ('entry-3', 'Long3', 'SL-3', 89000.0))

#: The answers of a trading-stop request.
__test_helper_ANSWERS = {
    'landed': {},
    '34040': BybitAPIError("not modified", ret_code=34040),
    'refused': BybitAPIError("StopLoss set for Buy position should lower than base_price",
                             ret_code=10001),
    'unknown': BybitAPIError("server timeout", ret_code=10016),
    'lost': BybitConnectionError("HTTP 503"),
    'interrupted': {},
}

#: The position views a write may meet after the foreign exposure left.
__test_helper_POSITIONS = {
    'exclusive': {'size': '0.04'},
    'shared': {'size': '0.06'},
    'gone': {'size': '0', 'side': ''},
    'flipped': {'side': 'Sell'},
}


def __test_helper_suspended_parents(tmp_path, name: str) -> _FailsafeFake:
    """Three armed parents a shared position took off, and a fourth without a component.

    The merge of the three is entry-3's 89000; entry-2's 92000 alone would be
    a tighter stop on the whole position.
    """
    plugin = __test_helper_plugin(tmp_path, name, [
        __test_helper_position(size='0.04'), {},
        __test_helper_position(size='0.04', sl='90000', seq=11),
        __test_helper_position(size='0.04', sl='90000', seq=12), {}, {}])
    for ref, pine_id, exit_id, level in (*__test_helper_SUSPENDED,
                                         ('entry-4', 'Long4', 'SL-4', 93000.0)):
        __test_helper_entry(plugin, ref, qty=0.01, pine_id=pine_id)
        __test_helper_stop_leg(plugin, ref, coid=f'leg-{ref}', pine_id=exit_id,
                               from_entry=pine_id, level=level)
    for ref, _pine_id, _exit_id, level in __test_helper_SUSPENDED:
        __test_helper_publish(plugin, __test_helper_snapshot(level, ref=ref))
    shared = [__test_helper_view(size='0.06', sl='89000', seq=13)]
    asyncio.run(plugin._retire_orphan_failsafe_components(plugin._market, shared))
    assert __test_helper_levels(plugin) == [('0', '90000', '0'), ('0', '89000', '0'),
                                            ('0', '0', '0')]
    assert plugin._trading_stop_layers_map()[0].suspended == {
        ref: (level, None, None) for ref, _pine_id, _exit_id, level in __test_helper_SUSPENDED}
    return plugin


def __test_helper_reconcile_pass(plugin: _FailsafeFake, rows: list[dict]) -> list[tuple]:
    """The fail-safe steps of one reconcile pass; return what the feed reported."""
    reports = __test_helper_feed(plugin, rows)
    asyncio.run(plugin._retire_orphan_failsafe_components(plugin._market, rows))
    asyncio.run(plugin._rearm_suspended_failsafe_components(plugin._market, rows))
    return reports


@pytest.mark.parametrize('history', ['suspended', 'lost-rearm', 'lost-rearm-retired'])
@pytest.mark.parametrize(('writer', 'position', 'answer'), [
    *((writer, 'exclusive', answer)
      for writer in ('rearm', 'suspended-parent', 'other-parent', 'clear')
      for answer in __test_helper_ANSWERS),
    *((writer, position, None)
      for writer in ('rearm', 'suspended-parent', 'other-parent', 'clear')
      for position in ('shared', 'gone', 'flipped')),
])
def __test_every_write_after_a_suspension_carries_every_suspended_stop__(
        tmp_path, writer, position, answer, history):
    """One rule for every writer: a write of a position the run holds alone
    carries every suspended stop in one merge, and a stop stays suspended,
    unreported by the feed, until the venue is known to carry that merge. A
    parent without a live stop leg is in no merge, whichever copy of its
    stop the layers hold.

    Every writer (the reconcile pass's re-arm, the engine's write of a
    suspended parent, of another parent, and a clear) meets every answer on
    a position the run holds alone, or a position that is shared, gone or
    flipped; the next reconcile pass then runs in a restarted process. The
    write follows the suspension itself, or a re-arm whose answer was lost
    (every stop is then both suspended and possibly on the venue), after
    which entry-3's last stop leg may end.
    """
    plugin = __test_helper_suspended_parents(
        tmp_path, f"every-{writer}-{position}-{answer}-{history}")
    if history != 'suspended':
        plugin.responses = [__test_helper_position(size='0.04', seq=15),
                            BybitConnectionError("HTTP 503")]
        asyncio.run(plugin._rearm_suspended_failsafe_components(
            plugin._market, [__test_helper_view(size='0.04', seq=15)]))
        assert __test_helper_levels(plugin)[3:] == [('0', '89000', '0')]
    retired = history == 'lost-rearm-retired'
    if retired:
        update_engine_trigger_partial_leg_state(
            plugin.store_ctx, coid='leg-entry-3', new_leg_state=LEG_STATE_CASCADED_CANCEL,
            close_row=True)
    view = {**__test_helper_POSITIONS[position], 'seq': 20}
    exclusive = position == 'exclusive'
    # A clear on the shared position takes off the stop a lost re-arm may
    # have put there.
    clears_shared = writer == 'clear' and position == 'shared' and history != 'suspended'
    plugin.responses = [__test_helper_position(**view)]
    if exclusive:
        plugin.responses.append(__test_helper_ANSWERS[answer])
    elif clears_shared:
        plugin.responses.append({})
    # With entry-3 out, the merge is entry-1's 90000, or entry-2's 92000
    # once entry-1's clear took effect.
    cleared = writer == 'clear' and answer != 'refused' and position in ('exclusive', 'shared')
    written_level = '92000' if retired and writer == 'clear' else '90000' if retired else '89000'
    level = '92000' if retired and cleared else '90000' if retired else '89000'
    merge = ('0', level, '0')
    always_suspended = {'entry-2'} if retired else {'entry-2', 'entry-3'}
    landed = exclusive and answer in ('landed', '34040')
    checked: list[str] = []
    start = len(__test_helper_bodies(plugin))

    def next_pass() -> None:
        # The next reconcile pass, in a restarted process, on a position
        # the run holds alone.
        fresh = __test_helper_restarted(plugin, [__test_helper_position(size='0.04', seq=31),
                                                 {}])
        suspended = set(fresh._trading_stop_layers_map()[0].suspended)
        rows = [__test_helper_view(size='0.04', sl=level if landed else '0', seq=30)]
        reports = __test_helper_reconcile_pass(fresh, rows)
        if landed:
            assert suspended == set()
            assert __test_helper_bodies(fresh) == []
        else:
            assert suspended >= always_suspended
            assert {report[0] for report in reports} & suspended == set()
            assert __test_helper_levels(fresh) == [merge]
        assert fresh._trading_stop_layers_map()[0].suspended == {}
        assert fresh._trading_stop_layers_map()[0].clearing == {}
        carried = {report[0]: report[1] for report in __test_helper_feed(
            fresh, [__test_helper_view(size='0.04', sl=level, seq=32)])}
        assert carried['entry-3'] == (None if retired else 89000.0)
        assert carried['entry-2'] in (92000.0, 92500.0)
        checked.append(writer)

    failures: list[BaseException] = []
    if answer == 'interrupted':
        def crash(_body) -> None:
            # The process dies with the write in flight; a failed check is
            # kept, so the writer's error handling cannot hide it.
            del plugin.during['/v5/position/trading-stop']
            try:
                next_pass()
            except BaseException as failure:  # noqa: BLE001 - re-raised below
                failures.append(failure)
        plugin.during['/v5/position/trading-stop'] = crash

    if writer == 'rearm':
        asyncio.run(plugin._rearm_suspended_failsafe_components(
            plugin._market, [__test_helper_view(**view)]))
    else:
        snapshot = {
            'suspended-parent': __test_helper_snapshot(92500.0, ref='entry-2', generation=2),
            'other-parent': __test_helper_snapshot(93000.0, ref='entry-4'),
            'clear': __test_helper_snapshot(None, ref='entry-1', generation=2),
        }[writer]
        try:
            __test_helper_publish(plugin, snapshot)
        except (BybitError, OrderDispositionUnknownError, ExchangeOrderRejectedError):
            pass
    if failures:
        raise failures[0]
    written = __test_helper_levels(plugin)[start:]
    if exclusive:
        assert written == [('0', written_level, '0')]
    elif clears_shared:
        assert written == [('0', '0', '0')]
    else:
        assert written == []
    if answer != 'interrupted':
        next_pass()
    assert checked == [writer]


# === The entry gate while a stop is withheld =================================

def __test_helper_withheld_entry(engine: OrderSyncEngine, pine_id: str = 'Long9') -> None:
    """Dispatch a new market entry on the chart symbol through the engine."""
    engine._dispatch_new(EntryIntent(pine_id=pine_id, symbol='BTCUSDT.P', side='buy', qty=0.01,
                                     order_type=OrderType.MARKET))


def __test_helper_engine_pass(plugin: _FailsafeFake, rows: list[dict]) -> None:
    """The fail-safe steps of one reconcile pass, the feed reporting to the wired engine."""
    plugin._feed_native_failsafe_observations(rows, plugin._market, read_started_at=None)
    asyncio.run(plugin._retire_orphan_failsafe_components(plugin._market, rows))
    asyncio.run(plugin._rearm_suspended_failsafe_components(plugin._market, rows))


@pytest.mark.usefixtures('__test_helper_script')
def __test_reconcile_take_off_blocks_entries_until_the_rearm_lands__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "withheld-take-off",
                                  [__test_helper_position(seq=5), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin)
    engine = __test_helper_engine(plugin)
    manager = engine._native_failsafe_manager
    state = manager.get_state('entry-1')
    assert state is not None
    now = time.time() * 1000

    def feed(*rows: dict) -> None:
        plugin._feed_native_failsafe_observations(list(rows), plugin._market,
                                                  read_started_at=None)

    engine.drive_native_failsafe(now_ms=now)
    feed(__test_helper_view(sl='90000', seq=6))
    engine.drive_native_failsafe(now_ms=now + 1_000)
    assert state.health is FailsafeHealth.HEALTHY and not state.withheld

    # Foreign exposure joins and the reconcile pass takes the stop off; the
    # engine dispatches nothing for the parent, so its health stays healthy,
    # and still the next entry is dropped before any venue call.
    shared = [__test_helper_view(size='0.05', sl='90000', seq=7)]
    plugin.responses = [{}]
    __test_helper_engine_pass(plugin, shared)
    assert __test_helper_levels(plugin)[-1] == ('0', '0', '0')
    calls = len(plugin.calls)
    with pytest.raises(OrderSkippedByPlugin) as skipped:
        __test_helper_withheld_entry(engine)
    assert skipped.value.reason == 'native_failsafe_withheld_entry'
    assert len(plugin.calls) == calls
    engine.drive_native_failsafe(now_ms=now + 2_000)
    assert state.withheld and state.health is FailsafeHealth.HEALTHY
    assert manager.entry_block_cause('BTCUSDT.P') == ENTRY_BLOCK_WITHHELD
    assert not engine.quarantined and plugin.quarantines == []

    # The position holds only the run's exposure again: the re-arm lands and
    # lifts the parent; the gate opens without anyone's step.
    plugin.responses = [__test_helper_position(seq=10), {}]
    __test_helper_engine_pass(plugin, [__test_helper_view(seq=9)])
    assert __test_helper_levels(plugin)[-1] == ('0', '90000', '0')
    engine.drive_native_failsafe(now_ms=now + 3_000)
    assert not state.withheld
    feed(__test_helper_view(sl='90000', seq=11))
    engine.drive_native_failsafe(now_ms=now + 4_000)
    assert state.health is FailsafeHealth.HEALTHY
    assert manager.entry_block_cause('BTCUSDT.P') is None
    assert not engine.quarantined and plugin.quarantines == []


@pytest.mark.usefixtures('__test_helper_script')
def __test_shared_clear_of_another_parent_withholds_the_healthy_one__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "withheld-clear", [
        __test_helper_position(seq=5), {}, __test_helper_position(sl='90000', seq=6), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-1')
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-sl2', from_entry='Long2',
                           level=92000.0)
    engine = __test_helper_engine(plugin, (('entry-1', 'leg-sl', 'Long', 90000.0),
                                           ('entry-2', 'leg-sl2', 'Long2', 92000.0)))
    manager = engine._native_failsafe_manager
    other = manager.get_state('entry-2')
    assert other is not None
    now = time.time() * 1000
    engine.drive_native_failsafe(now_ms=now)
    plugin._feed_native_failsafe_observations([__test_helper_view(sl='90000', seq=7)],
                                              plugin._market, read_started_at=None)
    engine.drive_native_failsafe(now_ms=now + 1_000)
    assert other.health is FailsafeHealth.HEALTHY

    # entry-1's clear on the shared position takes entry-2's stop off too:
    # the engine sent nothing for entry-2, which the plugin now withholds.
    manager.recompute_worst_sl(parent_entry_dispatch_ref='entry-1', active_sl_levels=[],
                               now_ms=now + 2_000)
    plugin.responses = [__test_helper_position(size='0.05', sl='90000', seq=8), {}]
    engine.drive_native_failsafe(now_ms=now + 2_000)
    assert __test_helper_levels(plugin)[-1] == ('0', '0', '0')
    with pytest.raises(OrderSkippedByPlugin) as skipped:
        __test_helper_withheld_entry(engine)
    assert skipped.value.reason == 'native_failsafe_withheld_entry'
    assert other.withheld and other.health is FailsafeHealth.HEALTHY
    assert not engine.quarantined and plugin.quarantines == []


@pytest.mark.usefixtures('__test_helper_script')
def __test_restart_during_a_suspension_publishes_it_again_from_the_journal__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "withheld-restart", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
        __test_helper_position(size='0.05', sl='90000', seq=12), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-sl2', from_entry='Long2',
                           level=92000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-1', generation=2))

    # The restarted process: the engine knows nothing of the suspension, the
    # replayed parent is degrading; its first reconcile pass tells the engine.
    fresh = __test_helper_restarted(plugin)
    engine = __test_helper_engine(fresh, (('entry-2', 'leg-sl2', 'Long2', 92000.0),))
    manager = engine._native_failsafe_manager
    state = manager.get_state('entry-2')
    assert state is not None and not state.withheld
    __test_helper_engine_pass(fresh, [__test_helper_view(size='0.05', seq=30)])
    with pytest.raises(OrderSkippedByPlugin):
        __test_helper_withheld_entry(engine)
    assert state.withheld
    assert not engine.quarantined and fresh.quarantines == []

    # Exclusive again: the re-arm lands, the parent is lifted and confirmed.
    now = time.time() * 1000
    fresh.responses = [__test_helper_position(seq=41), {}]
    __test_helper_engine_pass(fresh, [__test_helper_view(seq=40)])
    assert __test_helper_levels(fresh)[-1] == ('0', '92000', '0')
    fresh.responses = [__test_helper_position(sl='92000', seq=43)] * 4
    engine.drive_native_failsafe(now_ms=now)
    assert not state.withheld
    fresh._feed_native_failsafe_observations([__test_helper_view(sl='92000', seq=44)],
                                             fresh._market, read_started_at=None)
    engine.drive_native_failsafe(now_ms=now + 1_000)
    assert state.health is FailsafeHealth.HEALTHY
    assert manager.entry_block_cause('BTCUSDT.P') is None
    assert not engine.quarantined and fresh.quarantines == []


def __test_withheld_set_reaches_the_engine_only_once_its_journal_write_commits__(tmp_path):
    plugin = __test_helper_plugin(tmp_path, "withheld-commit", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
        __test_helper_position(size='0.05', sl='90000', seq=12), {}])
    published: list[frozenset[str]] = []
    plugin.native_failsafe_withheld_sink = published.append
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-sl2', from_entry='Long2',
                           level=92000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-1', generation=2))
    assert published[-1] == {'entry-2'}

    # A span that journals the end of the suspension and then rolls back
    # leaves the engine's set as the journal holds it.
    layers = plugin._trading_stop_layers_map()[0]
    count = len(published)
    with pytest.raises(RuntimeError):
        with plugin._journal_transaction():
            layers.suspended.clear()
            plugin._persist_trading_stop_layers(0)
            raise RuntimeError("rolled back")
    assert len(published) == count
    assert plugin._failsafe_withheld_journal() == {0: frozenset({'entry-2'})}

    # The layers kept the removal in memory: the next pass puts the suspension
    # back from the journal, and the parent stays withheld.
    plugin._settle_failsafe_withheld()
    assert published[-1] == {'entry-2'}
    assert layers.suspended.keys() == {'entry-2'}
    assert __test_helper_restarted(plugin)._trading_stop_layers_map()[0].suspended.keys() == {
        'entry-2'}

    # A suspension a rolled-back span added is journalled by the next pass.
    with pytest.raises(RuntimeError):
        with plugin._journal_transaction():
            layers.suspended['entry-3'] = layers.suspended['entry-2']
            plugin._persist_trading_stop_layers(0)
            raise RuntimeError("rolled back")
    assert published[-1] == {'entry-2'}
    plugin._settle_failsafe_withheld()
    assert published[-1] == {'entry-2', 'entry-3'}
    assert __test_helper_restarted(plugin)._trading_stop_layers_map()[0].suspended.keys() == {
        'entry-2', 'entry-3'}


def __test_exit_write_after_a_rolled_back_landing_keeps_the_suspension__(
        tmp_path, monkeypatch):
    plugin = __test_helper_plugin(tmp_path, "withheld-landing-rollback", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
        __test_helper_position(size='0.05', sl='90000', seq=12), {},
        __test_helper_position(seq=13), {}])
    published: list[frozenset[str]] = []
    plugin.native_failsafe_withheld_sink = published.append
    __test_helper_entry(plugin, 'entry-1', qty=0.01, pine_id='Long')
    __test_helper_entry(plugin, 'entry-2', qty=0.01, pine_id='Long2')
    __test_helper_stop_leg(plugin, 'entry-2', coid='leg-sl2', from_entry='Long2',
                           level=92000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2'))
    __test_helper_publish(plugin, __test_helper_snapshot(None, ref='entry-1', generation=2))
    assert published[-1] == {'entry-2'}

    # The position is the run's alone again: entry-2's own write carries its
    # stop and lands, but the journal span that ends the suspension rolls back.
    persist = plugin._persist_trading_stop_layers
    layers = plugin._trading_stop_layers_map()[0]

    def broken(idx: int) -> None:
        if not layers.suspended:
            raise RuntimeError("journal write failed")
        persist(idx)

    monkeypatch.setattr(plugin, '_persist_trading_stop_layers', broken)
    with pytest.raises(RuntimeError):
        __test_helper_publish(plugin, __test_helper_snapshot(92000.0, ref='entry-2',
                                                             generation=2))
    monkeypatch.setattr(plugin, '_persist_trading_stop_layers', persist)
    assert __test_helper_levels(plugin)[-1] == ('0', '92000', '0')
    assert layers.suspended.keys() == {'entry-2'}

    # An exit's trading-stop write comes before the next reconcile pass: it
    # journals the layers as the journal held them, and the parent stays
    # withheld until the venue is seen carrying the merge.
    plugin._owner_trading_stop(0, plugin._market, (110000.0, None, None), protects='buy',
                               row_coid=None)
    assert published[-1] == {'entry-2'}
    assert __test_helper_restarted(plugin)._trading_stop_layers_map()[0].suspended.keys() == {
        'entry-2'}
    __test_helper_feed(plugin, [__test_helper_view(tp='110000', sl='92000', seq=20)])
    assert published[-1] == frozenset()
    assert not __test_helper_restarted(plugin)._trading_stop_layers_map()[0].suspended


def __test_helper_stand_open(plugin: _FailsafeFake, ref: str) -> bool:
    """Whether the journal holds an open stand interval of ``ref`` on position ``0``."""
    record = __test_helper_restarted(plugin)._failsafe_stop_records().get(f"0:{ref}") or {}
    return any(item[1] is None for item in record.get('intervals') or ())


def __test_helper_stand_until(plugin: _FailsafeFake, ref: str) -> list[int | None]:
    """The ``until`` of every journalled stand interval of ``ref`` on position ``0``."""
    record = __test_helper_restarted(plugin)._failsafe_stop_records().get(f"0:{ref}") or {}
    return [item[1] for item in record.get('intervals') or ()]


def __test_failed_position_teardown_is_retried_until_it_commits__(tmp_path, monkeypatch):
    base_ms = int(time.time() * 1000) - 600_000
    clock = [base_ms]
    monkeypatch.setattr('pynecore_bybit.failsafe.epoch_time', lambda: clock[0] / 1000)
    plugin = __test_helper_plugin(tmp_path, "teardown-retry", [
        __test_helper_position(), {}, __test_helper_position(seq=11), {}])
    __test_helper_entry(plugin, 'entry-1', qty=0.02, pine_id='Long')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    assert __test_helper_stand_open(plugin, 'entry-1')

    # The teardown's journal write fails: the layers left memory, the stand
    # record and the journalled layers stay until the next pass retries,
    # which ends the stand at the time of the drop.
    close = plugin._close_failsafe_stop_record

    def broken(*_: object, **__: object) -> None:
        raise RuntimeError("journal write failed")

    clock[0] = base_ms + 1_000
    monkeypatch.setattr(plugin, '_close_failsafe_stop_record', broken)
    with pytest.raises(RuntimeError):
        plugin._drop_trading_stop_layers(0)
    monkeypatch.setattr(plugin, '_close_failsafe_stop_record', close)
    assert 0 not in plugin._trading_stop_layers_map()
    assert __test_helper_stand_open(plugin, 'entry-1')
    assert 0 in __test_helper_restarted(plugin)._trading_stop_layers_map()
    clock[0] = base_ms + 5_000
    plugin._settle_failsafe_withheld()
    assert __test_helper_stand_until(plugin, 'entry-1') == [base_ms + 1_000]
    assert 0 not in __test_helper_restarted(plugin)._trading_stop_layers_map()
    assert plugin._trading_stop_teardowns() == {}

    # A teardown inside a span that rolls back is retried the same way.
    __test_helper_publish(plugin, __test_helper_snapshot(91000.0, ref='entry-1',
                                                         generation=2))
    assert __test_helper_stand_open(plugin, 'entry-1')
    with pytest.raises(RuntimeError):
        with plugin._journal_transaction():
            plugin._drop_trading_stop_layers(0)
            raise RuntimeError("rolled back")
    assert __test_helper_stand_open(plugin, 'entry-1')
    plugin._settle_failsafe_withheld()
    assert not __test_helper_stand_open(plugin, 'entry-1')
    assert 0 not in __test_helper_restarted(plugin)._trading_stop_layers_map()
    assert plugin._trading_stop_teardowns() == {}


def __test_teardown_retires_the_journalled_layers_a_failed_replacement_left__(
        tmp_path, monkeypatch):
    plugin = __test_helper_plugin(tmp_path, "teardown-replacement", [
        __test_helper_position(), {}, __test_helper_position(seq=11), {}])
    published: list[frozenset[str]] = []
    plugin.native_failsafe_withheld_sink = published.append
    __test_helper_entry(plugin, 'entry-1', qty=0.02, pine_id='Long')
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0, ref='entry-1'))
    layers = plugin._trading_stop_layers_map()[0]
    layers.suspended['entry-1'] = layers.failsafes['entry-1']
    plugin._persist_trading_stop_layers(0)
    assert published[-1] == {'entry-1'}

    # The teardown fails, then an exit's write creates layers of a new
    # position whose own journalling fails too: the exit's request never
    # leaves, its layers are discarded, and the journal still holds the
    # retired layers with their suspension.
    close = plugin._close_failsafe_stop_record
    persist = plugin._persist_trading_stop_layers

    def broken(*_: object, **__: object) -> None:
        raise RuntimeError("journal write failed")

    monkeypatch.setattr(plugin, '_close_failsafe_stop_record', broken)
    with pytest.raises(RuntimeError):
        plugin._drop_trading_stop_layers(0)
    monkeypatch.setattr(plugin, '_close_failsafe_stop_record', close)
    monkeypatch.setattr(plugin, '_persist_trading_stop_layers', broken)
    with pytest.raises(RuntimeError):
        plugin._owner_trading_stop(0, plugin._market, (110000.0, None, None),
                                   protects='buy', row_coid=None)
    monkeypatch.setattr(plugin, '_persist_trading_stop_layers', persist)
    assert 0 not in plugin._trading_stop_layers_map()
    assert 'entry-1' in __test_helper_restarted(plugin)._trading_stop_layers_map()[0].suspended

    # The retry retires the journalled layers: neither the retired suspension
    # nor the aborted exit's take-profit reaches the new position.
    plugin._settle_failsafe_withheld()
    assert 0 not in plugin._trading_stop_layers_map()
    assert 0 not in __test_helper_restarted(plugin)._trading_stop_layers_map()
    assert not __test_helper_stand_open(plugin, 'entry-1')
    assert published[-1] == frozenset()
    assert plugin._trading_stop_teardowns() == {}
    __test_helper_publish(plugin, __test_helper_snapshot(91000.0, ref='entry-1',
                                                         generation=2))
    assert __test_helper_levels(plugin)[-1] == ('0', '91000', '0')
    assert __test_helper_restarted(plugin)._trading_stop_layers_map()[0].owner == (
        None, None, None)


# === Trading-stop handovers beside the fail-safe stop ======================

def __test_helper_pin_clocks(monkeypatch, start_ms: int = 1_752_600_000_000) -> list[int]:
    """Date the journal rows and the plugin's own wall-clock reads from one fixture clock.

    Every store write takes the next millisecond; the plugin's wall clock
    reads the same instant without advancing it.
    """
    now = [start_ms]

    def store_clock() -> int:
        now[0] += 1
        return now[0]

    def wall_clock() -> float:
        return (now[0] + 0.5) / 1000

    monkeypatch.setattr(storage_module, '_now_ms', store_clock)
    for module in (events_module, execution_module, failsafe_module, protection_module,
                   positions_module):
        monkeypatch.setattr(module, 'epoch_time', wall_clock)
    return now


def __test_helper_stop_trail_envelope(*, bar_ts_ms: int = 1_752_600_000_000,
                                      sl_price: float | None = 88000.0) -> DispatchEnvelope:
    """The trailing exit ``Trail-X`` of entry ``Long``, with a stop-loss by default."""
    return DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Trail-X', from_entry='Long', symbol='BTCUSDT.P', side='sell',
            qty=0.02, tp_price=None, sl_price=sl_price,
            trail_price=105000.0, trail_offset=50.0,
        ),
        run_tag='t3st', bar_ts_ms=bar_ts_ms, coid_max_len=36,
    )


def __test_helper_stop_fire(exec_id: str, exec_ms: int, *, price: str = '88000') -> dict:
    """A fired position stop-loss of the long one-way position at ``exec_ms``."""
    return {
        'symbol': 'BTCUSDT', 'category': 'linear', 'execType': 'Trade',
        'execId': exec_id, 'orderId': f'venue-{exec_id}', 'orderLinkId': '',
        'side': 'Sell', 'execQty': '0.02', 'execPrice': price, 'execFee': '0',
        'execTime': str(exec_ms), 'closedSize': '0.02',
        'stopOrderType': 'StopLoss', 'createType': 'CreateByStopLoss', 'seq': '100',
    }


def __test_helper_verdicts(plugin, monkeypatch) -> list[bool]:
    """Collect the ``ambiguous`` flag of every execution judged as no own order's."""
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))
    return entered


def __test_helper_handover(plugin, coid: str) -> dict:
    """The journalled handover of the ownership row ``coid`` (its newest lifetime in the run)."""
    row = plugin.store_ctx.get_order_for_run_id(coid)
    assert row is not None
    return plugin.store_ctx.keyed_events_for_run_id(
        BRACKET_HANDOVERS_EVENT)[bracket_lifetime_key(row)]


def __test_helper_attach_answered(plugin, row) -> int:
    """When the venue answered the newest journalled write of ownership ``row``'s bracket."""
    key = bracket_lifetime_key(row)
    leg = str((row.extras or {}).get('bracket_own_leg_id'))
    writes = [write for write in trading_stop_writes(plugin.store_ctx.keyed_events_for_run_id(
        TRADING_STOP_WRITES_EVENT).get(leg)) if key in write.owners]
    assert writes and writes[-1].answered_ms is not None
    return writes[-1].answered_ms


def __test_helper_modify_behind_a_failsafe_write(plugin, monkeypatch, *, cancel: bool) -> str:
    """Run a modify dropping ``Trail-X``'s stop-loss behind a fail-safe write in flight.

    The fail-safe write holds the position's lock with its request in flight,
    merged while the owner layer still held the old stop; the modify releases
    the old row, journals its handover and waits for the lock. ``cancel``
    ends the modify there, as a crash would; otherwise its replacement write
    stays of unknown outcome. Returns the old row's client order id.
    """
    old = __test_helper_stop_trail_envelope()
    asyncio.run(plugin.execute_exit(old))
    old_coid = next(row.client_order_id for row in iter_active_bracket_ownerships(
        plugin.store_ctx))
    actuator = plugin.publish_native_failsafe_sl
    assert actuator is not None
    held = threading.Event()
    release = threading.Event()

    def hold(_body) -> None:
        del plugin.during['/v5/position/trading-stop']
        held.set()
        release.wait()

    plugin.during['/v5/position/trading-stop'] = hold
    open_handovers = plugin._open_bracket_handovers

    async def scenario() -> None:
        opened = asyncio.Event()

        def opening(*args, **kwargs):
            saved = open_handovers(*args, **kwargs)
            opened.set()
            return saved

        monkeypatch.setattr(plugin, '_open_bracket_handovers', opening)
        write = asyncio.create_task(actuator(__test_helper_snapshot(85000.0, profit=120000.0)))
        await asyncio.to_thread(held.wait)
        modify = asyncio.create_task(plugin.modify_exit(old, __test_helper_stop_trail_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=None)))
        await opened.wait()
        if cancel:
            modify.cancel()
        release.set()
        await write
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await modify
        else:
            with pytest.raises(BracketAttachAfterFillRejectedError):
                await modify

    asyncio.run(scenario())
    return old_coid


def __test_failsafe_write_merged_before_a_modify_does_not_settle_its_handover__(
        tmp_path, monkeypatch):
    """A fail-safe write carrying the old exit's levels leaves the old stop's handover pending.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The write was merged while the owner layer still held the old stop and
    lands after the modify released the old row: the venue then carries the
    old stop-loss again. With the replacement of unknown outcome, a later
    stop-loss fire may be the old stop's: ambiguous, neither external nor the
    fail-safe stop's.
    """
    plugin = __test_helper_plugin(tmp_path, "handover-failsafe-in-flight", [
        {},                                             # the exit's attach
        __test_helper_position(sl='88000', trail='5'),  # the fail-safe write's read
        {},                                             # the fail-safe write
        BybitAPIError("Server Timeout", ret_code=10000),  # the replacement
        BybitConnectionError("network down"),           # its readback
        BybitConnectionError("network down"),           # its bounded retry
    ])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)

    old_coid = __test_helper_modify_behind_a_failsafe_write(plugin, monkeypatch, cancel=False)

    assert __test_helper_levels(plugin)[1] == ('120000', '88000', '5')
    assert __test_helper_handover(plugin, old_coid)['until_ms'] is None
    entered = __test_helper_verdicts(plugin, monkeypatch)
    fire = __test_helper_stop_fire(
        'old-sl', int(time.time() * 1000) + VENUE_CLOCK_LEAD_MAX_MS + 1_000)
    assert __test_helper_executions(plugin, fire) == []
    assert entered == [True]


def __test_restarted_failsafe_write_of_the_old_owner_levels_does_not_settle_the_handover__(
        tmp_path, monkeypatch):
    """A fail-safe write after a crash, merged with the old exit's journalled levels, settles nothing.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The process ended while the modify waited for the fail-safe write: the
    journalled owner layer still holds the old stop. The restarted process's
    next fail-safe write sends that stop again, so the old stop's handover
    stays pending.
    """
    plugin = __test_helper_plugin(tmp_path, "handover-crash-in-await", [
        {},
        __test_helper_position(sl='88000', trail='5'),
        {},
    ])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    old_coid = __test_helper_modify_behind_a_failsafe_write(plugin, monkeypatch, cancel=True)
    assert __test_helper_handover(plugin, old_coid)['until_ms'] is None

    fresh = __test_helper_restarted(plugin, [
        __test_helper_position(tp='120000', sl='88000', trail='5', seq=11), {}])
    __test_helper_publish(fresh, __test_helper_snapshot(85000.0, profit=121000.0,
                                                        generation=2))

    assert __test_helper_levels(fresh) == [('121000', '88000', '5')]
    assert __test_helper_handover(fresh, old_coid)['until_ms'] is None


def __test_older_write_of_the_old_stop_landing_after_a_modify_does_not_settle_its_handover__(
        tmp_path):
    """A re-driven attach of the old stop landing after the modify leaves its handover pending.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The old exit's attach was re-driven (a dispatch bridge timeout) and its
    write is still in flight when the modify releases the old row; the
    replacement's write stays of unknown outcome. The re-driven write lands
    last: the venue carries the old stop, whose handover must not end.
    """
    plugin = __test_helper_plugin(tmp_path, "handover-redrive", [
        {},                                             # the exit's attach
        BybitAPIError("Server Timeout", ret_code=10000),  # the replacement
        BybitConnectionError("network down"),           # its readback
        BybitConnectionError("network down"),           # its bounded retry
        {},                                             # the re-driven attach
    ])
    __test_helper_entry(plugin)
    old = __test_helper_stop_trail_envelope()
    asyncio.run(plugin.execute_exit(old))
    old_coid = next(row.client_order_id for row in iter_active_bracket_ownerships(
        plugin.store_ctx))
    held = threading.Event()
    release = threading.Event()

    def hold(_body) -> None:
        del plugin.during['/v5/position/trading-stop']
        held.set()
        release.wait()

    plugin.during['/v5/position/trading-stop'] = hold

    async def scenario() -> None:
        redrive = asyncio.create_task(plugin.execute_exit(old))
        await asyncio.to_thread(held.wait)
        with pytest.raises(BracketAttachAfterFillRejectedError):
            await plugin.modify_exit(old, __test_helper_stop_trail_envelope(
                bar_ts_ms=1_752_600_060_000, sl_price=None))
        release.set()
        await redrive

    asyncio.run(scenario())

    # The attach, its re-drive (answered last), the replacement and its retry.
    assert __test_helper_levels(plugin) == [('0', '88000', '5'), ('0', '88000', '5'),
                                            ('0', '0', '5'), ('0', '0', '5')]
    assert __test_helper_handover(plugin, old_coid)['until_ms'] is None


def __test_failsafe_fire_after_a_clear_left_it_on_the_position_is_not_the_cancelled_exits__(
        tmp_path, monkeypatch):
    """A stop-loss fire once the venue may have taken an exit's clear is not booked to that exit.

    The exit's stop-loss won the stop field over a parent's fail-safe stop;
    its cancel clears it, leaving the fail-safe stop on the position. The
    venue may take the clear any time from its send on, so a stop-loss fire
    from then until the release may be the fail-safe stop's: ambiguous, not
    the cancelled exit's.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = __test_helper_plugin(tmp_path, "clear-leaves-failsafe", [
        __test_helper_position(), {},   # the fail-safe write
        {},                             # the exit's attach
        {},                             # the cancel's clear
    ])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    asyncio.run(plugin.execute_exit(__test_helper_stop_trail_envelope()))
    coid = next(row.client_order_id for row in iter_active_bracket_ownerships(
        plugin.store_ctx))
    now[0] += 60_000
    asyncio.run(plugin.execute_cancel(__test_helper_trail_cancel()))
    assert __test_helper_levels(plugin)[-1] == ('0', '85000', '0')
    released = plugin.store_ctx.get_order(coid)
    assert released is not None and released.closed_ts_ms is not None
    now[0] += 600_000
    entered = __test_helper_verdicts(plugin, monkeypatch)

    events = __test_helper_executions(
        plugin, __test_helper_stop_fire('fs-after-clear', released.closed_ts_ms, price='85000'))

    assert [event.pine_id for event in events] == []
    assert entered == [True]


def __test_helper_attached_beside_a_failsafe(tmp_path, monkeypatch, name: str, *,
                                             failsafe_gone: bool = False):
    """The exit ``Trail-X`` attached its stop-loss on a position carrying a fail-safe stop.

    The parent's fail-safe stop (85000) stood on the one-way position first;
    with ``failsafe_gone`` it was taken off long before the attach. Returns
    ``(plugin, row, clock)``.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    responses = [__test_helper_position(), {}]
    if failsafe_gone:
        responses += [__test_helper_position(sl='85000', seq=11), {}]
    plugin = __test_helper_plugin(tmp_path, name, [*responses, {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    if failsafe_gone:
        __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))
    now[0] += 600_000
    asyncio.run(plugin.execute_exit(__test_helper_stop_trail_envelope()))
    row = next(iter(iter_active_bracket_ownerships(plugin.store_ctx)))
    return plugin, row, now


@pytest.mark.parametrize(('case', 'verdict'), [
    ('in_band', 'ambiguous'),
    ('after_band', 'owned'),
    ('failsafe_gone', 'owned'),
])
def __test_stop_fire_in_the_attach_band_beside_a_failsafe_stop__(
        tmp_path, monkeypatch, case, verdict):
    """A stop-loss fire before the venue surely took an exit's attach may be the fail-safe stop's.

    Until the venue takes the attach (at the latest its answer plus the venue
    clock bound) the position carries the fail-safe stop it carried before:
    a stop-loss fire then is the fail-safe's or the exit's, ambiguous. After
    that it is the exit's, whose stop-loss wins the field. A fail-safe stop
    the journal shows taken off long before the attach cannot have fired: the
    fire is the exit's own.
    """
    plugin, row, now = __test_helper_attached_beside_a_failsafe(
        tmp_path, monkeypatch, f"attach-band-failsafe-{case}",
        failsafe_gone=case == 'failsafe_gone')
    answered = __test_helper_attach_answered(plugin, row)
    exec_ms = (answered + VENUE_CLOCK_LEAD_MAX_MS + 1 if case == 'after_band'
               else bracket_stood_since_ms(row) + 1)
    now[0] += 600_000
    entered = __test_helper_verdicts(plugin, monkeypatch)

    events = __test_helper_executions(plugin, __test_helper_stop_fire('fire', exec_ms))

    owned = verdict == 'owned'
    assert [event.pine_id for event in events] == (['Trail-X'] if owned else [])
    assert entered == ([] if owned else [True])


@pytest.mark.parametrize(('case', 'verdict'), [
    ('in_band', 'ambiguous'),
    ('after_band', 'owned'),
])
def __test_hedge_stop_fire_in_the_amend_band_beside_a_failsafe_stop__(
        tmp_path, monkeypatch, case, verdict):
    """A hedge leg's bracket amend records its answer and holds the same band as the netting attach."""
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = __test_helper_plugin(tmp_path, f"hedge-band-{case}", [
        __test_helper_position(idx=1), {}, {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    now[0] += 600_000
    create_bracket_ownership_row(
        plugin.store_ctx, coid='attach-h:1', symbol='BTCUSDT.P', side='sell', qty=0.02,
        intent_key=f'H-X{INTENT_KEY_SEP}Long', pine_entry_id='H-X', from_entry='Long',
        leg_id='1', attach_coid='attach-h', tp_price=None, sl_price=88000.0,
        trail_price=None, trail_offset=None)
    asyncio.run(plugin.amend_bracket('BTCUSDT', '1', side='sell', tp_price=None,
                                     sl_price=88000.0, trail_offset=None, qty=0.02,
                                     coid='attach-h'))
    row = plugin.store_ctx.get_order('attach-h:1')
    assert row is not None
    answered = __test_helper_attach_answered(plugin, row)
    exec_ms = (answered + VENUE_CLOCK_LEAD_MAX_MS + 1 if case == 'after_band'
               else bracket_stood_since_ms(row) + 1)
    now[0] += 600_000
    entered = __test_helper_verdicts(plugin, monkeypatch)

    events = __test_helper_executions(plugin, __test_helper_stop_fire('fire', exec_ms))

    owned = verdict == 'owned'
    assert [event.pine_id for event in events] == (['H-X'] if owned else [])
    assert entered == ([] if owned else [True])


def __test_restart_adoption_keeps_no_fire_from_the_attach_band_beside_a_failsafe_stop__(
        tmp_path, monkeypatch):
    """The restart adoption judges the attach band as the live attribution does.

    Of two stop-loss fires while the bot was down, the one before the venue
    surely took the exit's attach may be the fail-safe stop's and is left to
    the venue snapshot clamp; the later one is the exit's own.
    """
    plugin, row, now = __test_helper_attached_beside_a_failsafe(
        tmp_path, monkeypatch, "attach-band-adoption")
    answered = __test_helper_attach_answered(plugin, row)
    in_band = __test_helper_stop_fire('in-band', bracket_stood_since_ms(row) + 1)
    after_band = __test_helper_stop_fire('after-band', answered + VENUE_CLOCK_LEAD_MAX_MS + 1)
    now[0] += 600_000
    fresh = __test_helper_restarted(plugin)

    served: list[dict] = []

    async def drain(_market, start_ms: int, end_ms: int) -> tuple[list[dict], bool]:
        window = [fire for fire in (in_band, after_band)
                  if start_ms <= int(fire['execTime']) <= end_ms]
        served.extend(window)
        return window, True

    monkeypatch.setattr(fresh, '_drain_deriv_exec_window', drain)

    assert asyncio.run(fresh._unbooked_venue_stop_executions(
        fresh._market, now[0])) == [after_band]
    assert in_band in served


def __test_hedge_in_place_bracket_modify_keeps_the_band_of_the_first_amend__(
        tmp_path, monkeypatch):
    """A hedge leg's in-place modify does not reopen the band its first amend closed.

    The core re-persists the same ownership row on a modify, replacing its
    extras. The first amend surely stood on the leg long before the modify,
    so a stop-loss fire between the two, processed after the modify, is the
    exit's own whatever fail-safe stop stood on the leg before the first
    amend.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = __test_helper_plugin(tmp_path, "hedge-modify-band", [
        __test_helper_position(idx=1), {}, {}, {}], mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    now[0] += 600_000

    def amend(sl_price: float) -> None:
        create_bracket_ownership_row(
            plugin.store_ctx, coid='attach-h:1', symbol='BTCUSDT.P', side='sell', qty=0.02,
            intent_key=f'H-X{INTENT_KEY_SEP}Long', pine_entry_id='H-X', from_entry='Long',
            leg_id='1', attach_coid='attach-h', tp_price=None, sl_price=sl_price,
            trail_price=None, trail_offset=None)
        asyncio.run(plugin.amend_bracket('BTCUSDT', '1', side='sell', tp_price=None,
                                         sl_price=sl_price, trail_offset=None, qty=0.02,
                                         coid='attach-h'))

    amend(88000.0)
    now[0] += 600_000
    between_ms = now[0]
    now[0] += 600_000
    amend(88500.0)
    now[0] += 600_000
    entered = __test_helper_verdicts(plugin, monkeypatch)

    events = __test_helper_executions(plugin, __test_helper_stop_fire('between', between_ms))

    assert [event.pine_id for event in events] == ['H-X']
    assert entered == []


@pytest.mark.parametrize(('case', 'verdict'), [
    ('in_band', 'ambiguous'),
    ('after_band', 'owned'),
])
def __test_netting_reattach_adding_a_stop_loss_opens_its_own_band__(
        tmp_path, monkeypatch, case, verdict):
    """A re-attach of the same netting row that adds the stop-loss has a band of its own.

    The exit first trailed without a stop-loss, so the position's stop field
    carried the parent's fail-safe stop. Its re-attach adds a stop-loss: a
    stop-loss fire before the venue surely took that re-attach may be the
    fail-safe stop's, ambiguous, though the row's first attach was answered
    long before; once the venue surely took it, the fire is the exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = __test_helper_plugin(tmp_path, f"netting-reattach-adds-sl-{case}", [
        __test_helper_position(), {}, {}, {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    now[0] += 600_000
    asyncio.run(plugin.execute_exit(__test_helper_stop_trail_envelope(sl_price=None)))
    now[0] += 600_000
    reattach_ms = now[0]
    asyncio.run(plugin.execute_exit(__test_helper_stop_trail_envelope()))
    rows = list(iter_active_bracket_ownerships(plugin.store_ctx))
    assert len(rows) == 1 and bracket_stood_since_ms(rows[0]) < reattach_ms - 600_000
    exec_ms = (now[0] + VENUE_CLOCK_LEAD_MAX_MS + 1 if case == 'after_band'
               else reattach_ms + 2)
    now[0] += 600_000
    entered = __test_helper_verdicts(plugin, monkeypatch)

    events = __test_helper_executions(
        plugin, __test_helper_stop_fire('re-attach', exec_ms, price='85000'))

    owned = verdict == 'owned'
    assert [event.pine_id for event in events] == (['Trail-X'] if owned else [])
    assert entered == ([] if owned else [True])


@pytest.mark.parametrize(('case', 'verdict'), [
    ('in_band', 'ambiguous'),
    ('after_band', 'owned'),
])
def __test_take_profit_fire_in_the_attach_band_after_a_failsafe_profit_was_taken_off__(
        tmp_path, monkeypatch, case, verdict):
    """A take-profit fire in an attach's band may be a fail-safe's whose profit is gone since.

    A parent's fail-safe component carried a profit level on the position,
    taken off before the exit's attach. The layers show what the position is
    made of now, not what it carried when a fire delivered late executed:
    a take-profit fire before the venue surely took the attach is ambiguous;
    one after that is the exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = __test_helper_plugin(tmp_path, f"tp-band-{case}", [
        __test_helper_position(), {},
        __test_helper_position(sl='85000', tp='120000', seq=11), {}, {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0, profit=120000.0))
    __test_helper_publish(plugin, __test_helper_snapshot(None, generation=2))
    now[0] += 600_000
    asyncio.run(plugin.execute_exit(DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Trail-X', from_entry='Long', symbol='BTCUSDT.P', side='sell',
            qty=0.02, tp_price=110000.0, sl_price=None,
            trail_price=105000.0, trail_offset=50.0,
        ),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    row = next(iter(iter_active_bracket_ownerships(plugin.store_ctx)))
    exec_ms = (__test_helper_attach_answered(plugin, row) + VENUE_CLOCK_LEAD_MAX_MS + 1
               if case == 'after_band' else bracket_stood_since_ms(row) + 1)
    now[0] += 600_000
    entered = __test_helper_verdicts(plugin, monkeypatch)

    events = __test_helper_executions(plugin, {
        **__test_helper_stop_fire('tp', exec_ms, price='110000'),
        'stopOrderType': 'TakeProfit', 'createType': 'CreateByTakeProfit'})

    owned = verdict == 'owned'
    assert [event.pine_id for event in events] == (['Trail-X'] if owned else [])
    assert entered == ([] if owned else [True])


@pytest.mark.parametrize(('case', 'verdict'), [
    ('just_written', 'ambiguous'),
    ('long_after', 'owned'),
])
def __test_stop_fire_of_a_row_without_journalled_writes_beside_a_failsafe_stop__(
        tmp_path, monkeypatch, case, verdict):
    """A row with no journalled write is in its attach band only as long as any write can take.

    A row written before the journal held its writes says nothing of when
    its attach was answered: right after its writing a stop-loss fire may be
    the fail-safe stop's, ambiguous; once the longest any attach can take to
    be answered (plus the venue clock bound) has passed, the fire is the
    exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = __test_helper_plugin(tmp_path, f"no-writes-{case}", [__test_helper_position(), {}])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin, level=85000.0)
    __test_helper_publish(plugin, __test_helper_snapshot(85000.0))
    now[0] += 600_000
    create_bracket_ownership_row(
        plugin.store_ctx, coid='attach-n:0', symbol='BTCUSDT.P', side='sell', qty=0.02,
        intent_key=f'N-X{INTENT_KEY_SEP}Long', pine_entry_id='N-X', from_entry='Long',
        leg_id='0', attach_coid='attach-n', tp_price=None, sl_price=88000.0,
        trail_price=None, trail_offset=None)
    row = plugin.store_ctx.get_order('attach-n:0')
    assert row is not None
    since = bracket_stood_since_ms(row)
    exec_ms = (since + BRACKET_ATTACH_ANSWER_MAX_MS + VENUE_CLOCK_LEAD_MAX_MS + 1
               if case == 'long_after' else since + 1)
    now[0] = exec_ms + 600_000
    entered = __test_helper_verdicts(plugin, monkeypatch)

    events = __test_helper_executions(plugin, __test_helper_stop_fire('no-writes', exec_ms))

    owned = verdict == 'owned'
    assert [event.pine_id for event in events] == (['N-X'] if owned else [])
    assert entered == ([] if owned else [True])


def __test_late_refusal_of_a_gone_positions_write_leaves_the_new_positions_owner_levels__(
        tmp_path):
    """An exit's write of a position that went flat while it was out is refused after the next position's write.

    The old write asked for a 93,000 stop; the position is gone, the next
    one's exit writes 95,000. The old write's refusal arrives last: it
    belongs to a position that no longer exists, and the new position's
    owner layer keeps 95,000.
    """
    plugin = __test_helper_plugin(tmp_path, "refused-after-flat", [])
    old = plugin._owner_trading_stop(0, plugin._market, (None, 93000.0, None), protects='buy',
                                     row_coid=None)
    plugin._drop_trading_stop_layers(0)
    plugin._owner_trading_stop(0, plugin._market, (None, 95000.0, None), protects='buy',
                               row_coid=None)

    plugin._owner_trading_stop_refused(0, old)

    assert plugin._owner_layer_levels(0) == (None, 95000.0, None)


@pytest.mark.parametrize('refusal', [
    BybitAPIError("TakeProfit set for Buy position should higher than base_price",
                  ret_code=10001),
    BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001),
])
def __test_late_refusal_of_a_gone_positions_write_leaves_the_new_positions_guard__(
        tmp_path, refusal):
    """A gone position's write refused while the next position's first write is out.

    The old write asked for a 93,000 stop; the position went flat and the
    guard forgot its key, then the next position's write of 95,000 left.
    The old write's refusal arrives first: it answers a write of a position
    that no longer exists, so the new write stays in flight, and once it
    lands the guard holds and persists 95,000 for the new position.
    """
    plugin = __test_helper_plugin(tmp_path, "guard-refused-after-flat", [])
    __test_helper_entry(plugin, 'entry-2')
    key = trading_stop_key(0)
    old_levels = trading_stop_levels(None, 93000.0, None)
    new_levels = trading_stop_levels(None, 95000.0, None)
    old = plugin._expect_protection(key, old_levels, row_coid=None, protects='buy')
    plugin._forget_protection(key)
    new = plugin._expect_protection(key, new_levels, row_coid='entry-2', protects='buy')

    plugin._settle_trading_stop_write(key, old_levels, refusal, write=old)

    assert plugin._protection_writes[key][0] == 1
    plugin._settle_trading_stop_write(key, new_levels, None, write=new)
    assert plugin._protection_writes[key][0] == 0
    saved = (plugin.store_ctx.get_order('entry-2').extras or {})[POSITION_PROTECTION_LEVELS_EXTRA]
    assert saved['key'] == key
    assert dict(saved['writes'])[saved['confirmed']] == new_levels.as_list()
    assert saved['unresolved'] == []


@pytest.mark.parametrize('write', ['arm', 'clear'])
def __test_late_zero_position_reject_of_a_gone_positions_failsafe_write_proves_nothing_bare__(
        tmp_path, write):
    """A fail-safe write of a gone position is refused as a zero position after the next one's write landed.

    While the fail-safe write (arming the stop, or clearing it) is out, the
    run sees the position go (a flat view: bare, the guard forgets the key)
    and the next position's stop-loss write lands. The zero-position refusal
    arrives last: it proves the old position gone, nothing of the trading
    stop the venue holds now, so the position's write history still ends
    with the landed write.
    """
    zero = BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001)
    responses = ([__test_helper_position(), zero] if write == 'arm'
                 else [__test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
                       zero])
    plugin = __test_helper_plugin(tmp_path, f"late-zero-failsafe-{write}", responses)
    __test_helper_entry(plugin)
    if write == 'clear':
        __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    def position_went_and_the_next_one_got_a_stop(_body: dict) -> None:
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        plugin._answer_trading_stop_write(
            plugin._open_trading_stop_write(0, (False, True, False), ()))

    plugin.during['/v5/position/trading-stop'] = position_went_and_the_next_one_got_a_stop
    with pytest.raises(BybitError):
        __test_helper_publish(plugin, __test_helper_snapshot(
            90000.0 if write == 'arm' else None, generation=2))

    newest = plugin._trading_stop_write_records()['0']['writes'][-1]
    assert newest[3:6] == [False, True, False]


# === Late answers of writes the position no longer holds ===================

_ZERO_POSITION = "can not set tp/sl/ts for zero position"


def __test_helper_late_answer(answer: str) -> Exception | dict:
    """The answer a write gets after the position moved on: taken, "not modified", or refused."""
    if answer == 'landed':
        return {}
    if answer == 'not_modified':
        return BybitAPIError("not modified", ret_code=34040)
    if answer == 'zero_position':
        return BybitAPIError(_ZERO_POSITION, ret_code=10001)
    return BybitAPIError("StopLoss set for Buy position should lower than base_price",
                         ret_code=10001)


def __test_helper_next_positions_exit_stop(plugin, idx: int, stop: float) -> None:
    """The next position's exit write of ``stop`` lands while a fail-safe write is out.

    Seeded the way an exit's writer records it: the plugin's own exit
    writers wait for the fail-safe write, so only a write the lock does not
    order (a re-drive racing the lock's release) gets here in practice.
    """
    key = trading_stop_key(idx)
    owner = (None, stop, None)
    update = plugin._owner_trading_stop(idx, plugin._market, owner, protects='buy',
                                        row_coid='entry-next')
    levels = trading_stop_levels(*update.merged)
    write = plugin._expect_protection(key, levels, row_coid=update.row_coid, protects='buy')
    assert plugin._settle_protection(key, levels, write=write)
    plugin._trading_stop_landed(idx, update.merged, key, owner)


def __test_helper_assert_next_positions_stop(plugin, idx: int, stop: float) -> None:
    """The next position's layers and guard hold its exit's stop alone, nothing left in flight."""
    key = trading_stop_key(idx)
    layers = plugin._trading_stop_layers_map()[idx]
    assert layers.owner == (None, stop, None)
    assert layers.failsafes == {} and layers.clearing == {}
    assert layers.landed is None or layers.landed[1] == stop
    assert layers.owner_refused == {}
    guarded = plugin._protection_guard()._entries[key].confirmed_levels()
    assert guarded is not None and guarded.stop == stop
    assert plugin._protection_write_ids == {}
    assert plugin._protection_writes[key][0] == 0


@pytest.mark.parametrize('answer', ['landed', 'not_modified', 'refused', 'zero_position'])
def __test_late_answer_of_a_gone_positions_failsafe_write_keeps_the_next_positions_state__(
        tmp_path, answer):
    """A fail-safe move of a gone position is answered after the next position's exit stop landed.

    The fail-safe stop at 90,000 moves to 88,000; while the write is out the
    position goes (a flat view: bare, the guard forgets the key) and the next
    position's exit sets 95,000. The old write's answer arrives last: taken
    or "not modified", the venue took it on either position, so what the
    position carries is not known; refused, the old components do not come
    back into the next position's layers; a zero-position refusal does not
    forget the next position's guard.
    """
    plugin = __test_helper_plugin(tmp_path, f"late-failsafe-{answer}", [
        __test_helper_position(), {}, __test_helper_position(sl='90000', seq=11),
        __test_helper_late_answer(answer)])
    __test_helper_entry(plugin)
    __test_helper_stop_leg(plugin)
    __test_helper_publish(plugin, __test_helper_snapshot(90000.0))

    def position_went_and_the_next_one_got_a_stop(_body: dict) -> None:
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        __test_helper_entry(plugin, 'entry-next', pine_id='Long2')
        __test_helper_next_positions_exit_stop(plugin, 0, 95000.0)

    plugin.during['/v5/position/trading-stop'] = position_went_and_the_next_one_got_a_stop
    if answer in ('refused', 'zero_position'):
        with pytest.raises(Exception):
            __test_helper_publish(plugin, __test_helper_snapshot(88000.0, generation=2))
    else:
        __test_helper_publish(plugin, __test_helper_snapshot(88000.0, generation=2))

    assert __test_helper_levels(plugin)[-1] == ('0', '88000', '0')
    __test_helper_assert_next_positions_stop(plugin, 0, 95000.0)


@pytest.mark.parametrize('answer', ['landed', 'not_modified', 'refused', 'zero_position'])
def __test_late_answer_of_a_gone_positions_orphan_removal_keeps_the_next_positions_state__(
        tmp_path, answer):
    """The reconcile pass's removal of a gone position's orphan is answered after the next position's exit stop landed.

    entry-2's fail-safe outlived its stop legs; the removal (the merge of
    entry-1's 90,000 alone) is out when the position goes and the next
    position's exit sets 95,000. The removal's answer arrives last: it
    changes nothing of the next position's layers or guard, and the
    removed component does not come back as clearing there.
    """
    plugin = __test_helper_two_parents(tmp_path, f"late-orphan-{answer}")
    plugin.responses = [__test_helper_late_answer(answer)]

    def position_went_and_the_next_one_got_a_stop(_body: dict) -> None:
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        __test_helper_entry(plugin, 'entry-next', pine_id='Long3')
        __test_helper_next_positions_exit_stop(plugin, 0, 95000.0)

    plugin.during['/v5/position/trading-stop'] = position_went_and_the_next_one_got_a_stop
    asyncio.run(plugin._retire_orphan_failsafe_components(
        plugin._market, [__test_helper_view(size='0.04')]))

    assert __test_helper_levels(plugin)[-1] == ('0', '90000', '0')
    __test_helper_assert_next_positions_stop(plugin, 0, 95000.0)


async def __test_helper_hedge_amend(plugin, stop: float, coid: str) -> None:
    await plugin.amend_bracket('BTCUSDT', '1', side='sell', tp_price=None, sl_price=stop,
                                trail_offset=None, qty=0.02, coid=coid)


@pytest.mark.parametrize('gone', [True, False], ids=['gone', 'same_position'])
@pytest.mark.parametrize('answer', ['landed', 'not_modified', 'refused', 'zero_position'])
def __test_late_answer_of_an_overtaken_leg_amend_keeps_the_later_stop__(
        tmp_path, monkeypatch, answer, gone):
    """A hedge leg's bracket write is answered after a later write of the leg landed.

    The amend to 90,000 is out when the 95,000 amend of the leg lands, on
    the next position once the first went flat (``gone``), or on the same
    one. The old write's answer arrives last: what the leg carries stays the
    later write's in the layers and the guard, a refusal neither puts the
    old levels back nor stays noted, and a zero-position refusal does not
    forget the guard of the leg the later write found.
    """
    plugin = __test_helper_plugin(tmp_path, f"late-amend-{answer}-{gone}",
                                  mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    stops: list[str] = []

    async def race() -> object:
        landed = asyncio.Event()

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            assert endpoint == '/v5/position/trading-stop'
            stops.append(str((body or {}).get('stopLoss')))
            if len(stops) == 1:
                await landed.wait()
                answered = __test_helper_late_answer(answer)
                if isinstance(answered, Exception):
                    raise answered
                return answered
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def first_amend() -> object:
            try:
                return await __test_helper_hedge_amend(plugin, 90000.0, 'sl-old')
            except Exception as exc:  # noqa: BLE001 - the refusal is the answer under test
                return exc

        first = asyncio.create_task(first_amend())
        while not stops:
            await asyncio.sleep(0)
        if gone:
            plugin._venue_proved_bare(1)
            plugin._forget_protection(trading_stop_key(1))
        await __test_helper_hedge_amend(plugin, 95000.0, 'sl-new')
        return await first

    result = asyncio.run(race())
    assert stops == ['90000', '95000']
    assert (isinstance(result, Exception)) == (answer == 'refused' and not gone)
    __test_helper_assert_next_positions_stop(plugin, 1, 95000.0)


@pytest.mark.parametrize('answer', ['refused', 'expired_timestamp'])
def __test_refusal_of_a_leg_amend_whose_leg_went_is_a_benign_no_op__(
        tmp_path, monkeypatch, answer):
    """A hedge leg's bracket write is refused after the run saw the leg go while it was out.

    The write changed nothing, and the refusal proves nothing of the
    position the venue holds on the leg now: like the zero-position refusal
    of a vanished leg, it is a benign no-op, never a reject the emulator
    answers with a defensive close of the exit's position. An expired
    timestamp is not signed anew for the gone leg, and ends the same way.
    """
    refusal = (BybitAPIError("invalid request timestamp", ret_code=10002)
               if answer == 'expired_timestamp' else __test_helper_late_answer('refused'))
    plugin = __test_helper_plugin(tmp_path, f"gone-leg-amend-{answer}", [refusal, {}],
                                  mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)

    def leg_went(_body: dict) -> None:
        if len(plugin.calls) == 1:
            plugin._venue_proved_bare(1)
            plugin._forget_protection(trading_stop_key(1))

    plugin.during['/v5/position/trading-stop'] = leg_went
    asyncio.run(__test_helper_hedge_amend(plugin, 90000.0, 'sl-gone'))
    assert [body['stopLoss'] for _endpoint, _params, body in plugin.calls] == ['90000']
    # The refused write is taken out of the leg's history; the bare leg stays.
    assert [write.fields for write in trading_stop_writes(
        plugin._trading_stop_write_records().get('1'))] == [(False, False, False)]


@pytest.mark.parametrize('order', ['later_lands_first', 'earlier_refused_first'])
def __test_refusals_of_overtaken_leg_amends_are_not_kept__(tmp_path, monkeypatch, order):
    """Refusals of leg amends a later amend took over leave nothing behind once no write is out.

    Three times over, an amend is out when a later amend of the leg goes
    out; the later one lands and the earlier one is refused, in either
    order. Each refusal is put back only by a refusal of the later write,
    which landed: once neither is out, the layers keep none of them, so a
    position held for long does not accumulate them.
    """
    plugin = __test_helper_plugin(tmp_path, f"refusals-not-kept-{order}",
                                  mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    refusal = BybitAPIError("StopLoss set for Buy position should lower than base_price",
                            ret_code=10001)

    async def pair(earlier: float, later: float) -> None:
        later_out = asyncio.Event()
        earlier_answered = asyncio.Event()
        later_answered = asyncio.Event()
        stops: list[str] = []

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            stops.append(str((body or {}).get('stopLoss')))
            if len(stops) == 1:
                await later_out.wait()
                if order == 'later_lands_first':
                    await later_answered.wait()
                earlier_answered.set()
                raise refusal
            later_out.set()
            if order == 'earlier_refused_first':
                await earlier_answered.wait()
                assert plugin._trading_stop_layers_map()[1].owner_refused
            later_answered.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def earlier_amend() -> None:
            with pytest.raises(Exception):
                await __test_helper_hedge_amend(plugin, earlier, f'sl-{earlier:g}')

        first = asyncio.create_task(earlier_amend())
        while not stops:
            await asyncio.sleep(0)
        await __test_helper_hedge_amend(plugin, later, f'sl-{later:g}')
        await first

    for older, newer in ((90000.0, 91000.0), (92000.0, 93000.0), (94000.0, 95000.0)):
        asyncio.run(pair(older, newer))
        layers = plugin._trading_stop_layers_map()[1]
        assert layers.owner == (None, newer, None)
        assert layers.owner_refused == {}


def __test_refusals_of_overtaken_leg_amends_are_not_kept_while_another_write_stays_out__(
        tmp_path, monkeypatch):
    """Refusals a landed later amend made unreachable go, though another write of the leg is out.

    An amend of the leg stays out throughout. Three times over, an amend is
    out when a later amend goes out; the later one lands, then the earlier
    one is refused. A refusal is put back only by a refusal of a write that
    took the leg over after it, along writes refused in turn; the later write
    landed, so none of these refusals is ever put back, and the layers keep
    none of them even while a write is still out.
    """
    plugin = __test_helper_plugin(tmp_path, "refusals-not-kept-overlap",
                                  mode=POSITION_MODE_HEDGE)
    __test_helper_entry(plugin)
    refusal = BybitAPIError("StopLoss set for Buy position should lower than base_price",
                            ret_code=10001)

    async def run() -> None:
        never = asyncio.Event()
        stops: list[str] = []
        pair_state: dict = {}

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            stop = str((body or {}).get('stopLoss'))
            stops.append(stop)
            if stop == '89000':
                await never.wait()
                return {}
            if not pair_state.get('earlier_sent'):
                pair_state['earlier_sent'] = True
                await pair_state['later_answered'].wait()
                raise refusal
            pair_state['later_answered'].set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)
        hanging = asyncio.create_task(__test_helper_hedge_amend(plugin, 89000.0, 'sl-89000'))
        while not stops:
            await asyncio.sleep(0)

        async def earlier_amend(level: float) -> None:
            with pytest.raises(Exception):
                await __test_helper_hedge_amend(plugin, level, f'sl-{level:g}')

        for older, newer in ((90000.0, 91000.0), (92000.0, 93000.0), (94000.0, 95000.0)):
            pair_state.clear()
            pair_state['later_answered'] = asyncio.Event()
            sent = len(stops)
            first = asyncio.create_task(earlier_amend(older))
            while len(stops) == sent:
                await asyncio.sleep(0)
            await __test_helper_hedge_amend(plugin, newer, f'sl-{newer:g}')
            await first
            layers = plugin._trading_stop_layers_map()[1]
            assert layers.owner == (None, newer, None)
            assert layers.owner_refused == {}
        hanging.cancel()
        with contextlib.suppress(BaseException):
            await hanging

    asyncio.run(run())
