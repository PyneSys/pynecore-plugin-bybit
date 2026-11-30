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
import logging
import threading
import time
from collections.abc import Callable
from types import SimpleNamespace

import pytest

from pynecore import lib
from pynecore.core.broker.exceptions import (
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
    create_engine_trigger_partial_leg_row,
    update_engine_trigger_partial_leg_state,
)
from pynecore.core.broker.sync_engine import OrderSyncEngine

from pynecore_bybit import Bybit, BybitConfig
from pynecore_bybit.exceptions import BybitAPIError, BybitConnectionError, BybitError
from pynecore_bybit.failsafe import (
    NATIVE_FAILSAFE_ORPHAN_EVENT,
    NATIVE_FAILSAFE_PUT_EVENT,
    TRADING_STOP_LAYERS_EVENT,
)
from pynecore_bybit.helpers import VENUE_CLOCK_LEAD_MAX_MS, VENUE_CLOCK_TRAIL_MAX_MS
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
