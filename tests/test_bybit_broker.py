"""
@pyne
"""
import asyncio
import contextlib
import functools
import logging
import sqlite3
import time
import threading
from decimal import Decimal
from time import time as epoch_time
from types import SimpleNamespace

import pytest

from pynecore.core.broker.exceptions import (
    AuthenticationError,
    BracketAttachAfterFillRejectedError,
    ClientOrderIdSpentError,
    ExchangeCapabilityError,
    ExchangeConnectionError,
    ExchangeOrderRejectedError,
    OrderDispositionUnknownError,
    OrderSkippedByPlugin,
    VenueWritesQuarantinedError,
)
from pynecore.core.broker.models import (
    CANCEL_REASON_VENUE_REDUCE_ONLY,
    CancelDispositionOutcome,
    CancelIntent,
    CapabilityLevel,
    CloseIntent,
    DispatchEnvelope,
    EntryIntent,
    ExitIntent,
    LegType,
    OrderType,
    QuarantineKind,
)
from pynecore.core.broker.idempotency import KIND_ENTRY, KIND_EXIT_SL, KIND_EXIT_TP
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.spot_inventory import SpotInventoryManager
from pynecore.core.broker.storage import (
    ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND,
    BrokerStore,
    FillReceipt,
)
from pynecore.core.broker.one_way_emulator import close_leg_attempt_client_order_id
from pynecore.core.broker.protection_guard import (
    POSITION_PROTECTION_LEVELS_EXTRA,
    ProtectionLevels,
)
from pynecore.core.broker.parked_dispatch import (
    ParkedDispatchResolver, ParkedOutcome, ParkedVerdict,
)
from pynecore.core.broker.store_helpers import (
    BRACKET_OWN_STATE_CLEARING,
    BRACKET_OWN_STATE_RELEASED,
    CLOSE_ENDED_PARTIALLY_EVENT,
    CLOSE_ENDED_UNFILLED_EVENT,
    CLOSE_EXECUTED_QTY_KEY,
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    EXTRAS_KEY_BRACKET_OWN_CLEAR_COID,
    EXTRAS_KEY_BRACKET_OWN_LEG_ID,
    EXTRAS_KEY_BRACKET_OWN_SL,
    create_bracket_ownership_row,
    create_close_leg_row,
    mark_rejected,
    update_bracket_ownership_state,
)
from pynecore.core.broker.sync_engine import OrderSyncEngine

import pynecore_bybit.events as events_module
import pynecore_bybit.execution as execution_module
import pynecore_bybit.failsafe as failsafe_module
import pynecore_bybit.plugin as plugin_module
import pynecore_bybit.positions as positions_module
import pynecore_bybit.protection as protection_module
import pynecore_bybit.rest as rest_module
from pynecore_bybit import Bybit, BybitConfig
from pynecore_bybit.exceptions import (
    BybitAPIError, BybitConnectionError, BybitError, traceback_wanted,
)
from pynecore_bybit.helpers import (
    TRADING_STOP_WRITES_EVENT,
    BRACKET_HANDOVERS_EVENT,
    ENTRY_CANCEL_CUM_EXEC_EXTRA,
    ENTRY_REMAINDER_CANCELLED_EXTRA,
    ENTRY_TERMINAL_EVENT_OWED_EXTRA,
    EXECUTION_SINCE_SKEW_MS,
    VENUE_CLOCK_LEAD_MAX_MS,
    VENUE_CLOCK_TRAIL_MAX_MS,
    base_to_contracts,
    bracket_lifetime_key,
    bracket_stood_since_ms,
    bracket_stood_until_ms,
    contracts_to_base,
    format_decimal,
    quantize_qty,
    round_price,
    trading_stop_key,
    trading_stop_levels,
    trading_stop_writes,
    wire_link_id,
    TradingStopWrite,
)
from pynecore_bybit.inventory import spot_port_for
from pynecore_bybit.models import InstrumentInfo
from pynecore_bybit.positions import (
    HEDGE_IDX_BUY,
    POSITION_MODE_HEDGE,
    POSITION_MODE_ONE_WAY,
)
from pynecore_bybit.state import parse_exchange_order


def main():
    """
    Dummy main function to be a valid Pyne script
    """
    pass


def _linear_instrument(**overrides) -> InstrumentInfo:
    """Build a linear BTCUSDT perpetual for broker tests."""
    values = dict(
        category='linear',
        symbol='BTCUSDT',
        base_coin='BTC',
        quote_coin='USDT',
        settle_coin='USDT',
        status='Trading',
        tick_size_str='0.10',
        tick_size=0.1,
        qty_step_str='0.001',
        qty_step=0.001,
        min_order_qty=0.001,
        min_order_amt=0.0,
        min_notional=5.0,
        max_limit_order_qty=1500.0,
        max_market_order_qty=150.0,
        contract_type='LinearPerpetual',
        delivery_time=None,
    )
    values.update(overrides)
    return InstrumentInfo(**values)


def _position_row(**overrides) -> dict:
    """Build one raw ``/v5/position/list`` row (flat one-way default)."""
    values = dict(
        symbol='BTCUSDT', positionIdx=0, size='0', side='',
        avgPrice='', unrealisedPnl='', liqPrice='', leverage='10',
        tradeMode=0, createdTime='',
    )
    values.update(overrides)
    return values


def _instrument(**overrides) -> InstrumentInfo:
    """Build a spot BTCUSDT instrument for broker tests."""
    values = dict(
        category='spot',
        symbol='BTCUSDT',
        base_coin='BTC',
        quote_coin='USDT',
        settle_coin='',
        status='Trading',
        tick_size_str='0.01',
        tick_size=0.01,
        qty_step_str='0.000001',
        qty_step=0.000001,
        min_order_qty=0.0,
        min_order_amt=5.0,
        min_notional=0.0,
        max_limit_order_qty=100.0,
        max_market_order_qty=50.0,
        contract_type='',
        delivery_time=None,
    )
    values.update(overrides)
    return InstrumentInfo(**values)


class _FakeBrokerBybit(Bybit):
    """Bybit with the REST dispatcher replaced by a canned-response fake.

    ``responses`` items are either ``result`` payload dicts (returned in
    order) or exceptions (raised in order). Every request is recorded as
    ``(endpoint, params, body)``.
    """

    def __init__(self, responses=None, **kwargs):
        kwargs.setdefault('config', BybitConfig())
        kwargs.setdefault('symbol', 'BTCUSDT')
        kwargs.setdefault('timeframe', '1')
        super().__init__(**kwargs)
        self.calls = []
        self._responses = list(responses or [])
        self._market = _instrument()

    def __call__(self, endpoint, params=None, *, method='get', body=None, auth=False):
        self.calls.append((endpoint, dict(params or {}), dict(body or {})))
        if not self._responses:
            raise AssertionError(f"Unexpected REST call: {endpoint} {params} {body}")
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def _entry_envelope(**overrides) -> DispatchEnvelope:
    values = dict(
        pine_id='Long', symbol='BTCUSDT', side='buy', qty=0.0015,
        order_type=OrderType.MARKET,
    )
    values.update(overrides)
    return DispatchEnvelope(
        intent=EntryIntent(**values), run_tag='t3st',
        bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )


def __test_private_account_update_fanout_is_non_consuming__():
    plugin = _FakeBrokerBybit()
    observed: list[dict] = []
    unsubscribe = plugin.soak_subscribe_account_updates(observed.append)
    frame = {'topic': 'wallet', 'data': [{'coin': 'USDC'}]}

    plugin._publish_private_account_update(frame)

    assert observed == [frame]
    assert plugin._private_events is None
    unsubscribe()
    plugin._publish_private_account_update(frame)
    assert observed == [frame]


def __test_private_account_update_observer_failure_is_isolated__(caplog):
    plugin = _FakeBrokerBybit()
    observed: list[dict] = []

    def broken(_frame: dict) -> None:
        raise RuntimeError('observer failed')

    plugin.soak_subscribe_account_updates(broken)
    plugin.soak_subscribe_account_updates(observed.append)
    frame = {'topic': 'position', 'data': []}

    plugin._publish_private_account_update(frame)

    assert observed == [frame]
    assert 'private account-update observer failed' in caplog.text


def __test_private_ws_connect_cancellation_closes_local_socket__(monkeypatch):
    async def scenario() -> None:
        started = asyncio.Event()
        closed = asyncio.Event()

        class FakeWebSocket:
            def __init__(self, *_args, **_kwargs):
                pass

            async def open(self, **_kwargs) -> None:
                started.set()
                await asyncio.Future()

            async def subscribe(self, _topics) -> None:
                raise AssertionError("subscribe must not run after cancelled open")

            async def close(self) -> None:
                closed.set()

        monkeypatch.setattr(events_module, 'BybitWebSocket', FakeWebSocket)
        plugin = _FakeBrokerBybit()
        task = asyncio.create_task(plugin._open_private_ws(_linear_instrument()))
        await started.wait()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

        assert closed.is_set()
        assert plugin._private_ws is None

    asyncio.run(scenario())


def __test_bybit_quantize_helpers__():
    """Exact decimal grid helpers: floor qty, snap price, wire format"""
    assert quantize_qty(0.0015678, '0.000001') == Decimal('0.001567')
    assert quantize_qty(0.0009, '0.001') == Decimal('0')
    # Float-noise guard: a reversal close of ``0.03 - 0.01`` lands at
    # ``0.019999999999999997`` (ratio ``1.9999999999999997`` on a ``0.01``
    # grid). It must snap to the whole ``0.02`` step, not floor a full step
    # down to ``0.01`` (which under-closed a reversed ETHUSDT position).
    assert quantize_qty(0.03 - 0.01, '0.01') == Decimal('0.02')
    # A genuine sub-step remainder still floors down.
    assert quantize_qty(0.025, '0.01') == Decimal('0.02')
    assert round_price(102345.678, '0.01') == Decimal('102345.68')
    assert round_price(102345.674, '0.01') == Decimal('102345.67')
    assert format_decimal(Decimal('0.001500')) == '0.0015'
    assert format_decimal(Decimal('0')) == '0'
    assert format_decimal(Decimal('100')) == '100'


def __test_bybit_execute_entry__():
    """Entry dispatch: wire bodies, quantization and loud skips"""
    # MARKET entry: base-unit market order with the explicit marketUnit.
    plugin = _FakeBrokerBybit(responses=[{'orderId': '111', 'orderLinkId': 'x'}])
    orders = asyncio.run(plugin.execute_entry(_entry_envelope()))
    endpoint, _, body = plugin.calls[-1]
    assert endpoint == '/v5/order/create'
    assert body['orderType'] == 'Market'
    assert body['marketUnit'] == 'baseCoin'
    assert body['isLeverage'] == 0
    assert body['qty'] == '0.0015'
    assert body['side'] == 'Buy'
    assert orders[0].id == '111'
    assert orders[0].client_order_id == body['orderLinkId']
    # The dispatch identity is recorded for event reverse-mapping.
    assert plugin._order_identity[body['orderLinkId']] == ('Long', None, LegType.ENTRY)

    # LIMIT entry: price snapped to tick, GTC.
    plugin = _FakeBrokerBybit(responses=[{'orderId': '112'}])
    asyncio.run(plugin.execute_entry(_entry_envelope(
        order_type=OrderType.LIMIT, limit=99999.996,
    )))
    _, _, body = plugin.calls[-1]
    assert body['orderType'] == 'Limit'
    assert body['price'] == '100000'
    assert body['timeInForce'] == 'GTC'

    # STOP entry: conditional market order.
    plugin = _FakeBrokerBybit(responses=[{'orderId': '113'}])
    asyncio.run(plugin.execute_entry(_entry_envelope(
        order_type=OrderType.STOP, stop=120000.0,
    )))
    _, _, body = plugin.calls[-1]
    assert body['orderType'] == 'Market'
    assert body['orderFilter'] == 'StopOrder'
    assert body['triggerPrice'] == '120000'

    # Below the quantity grid -> loud skip, no order sent.
    plugin = _FakeBrokerBybit()
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(qty=0.0000005)))
    assert exc.value.reason == 'below_min_size'
    assert not plugin.calls

    # Above the market-order quantity ceiling -> loud skip.
    plugin = _FakeBrokerBybit()
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(qty=51.0)))
    assert exc.value.reason == 'above_max_size'

    # Below the QUOTE-denominated spot minimum (price known) -> loud skip.
    plugin = _FakeBrokerBybit()
    plugin._last_price = 100000.0
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(qty=0.00004)))
    assert exc.value.reason == 'below_min_notional'


def __test_bybit_stop_limit_rests_as_a_conditional_limit__():
    """A Pine stop-limit order rests behind its stop on either side of the limit.

    A Pine ``strategy.entry(stop=, limit=)`` is one stop-limit order: nothing
    fills before the stop triggers (a pullback to the limit does not open the
    position), then it is a plain limit. On linear / inverse it goes out as a
    conditional Limit on the last trade, whatever side of the market the limit
    is on.
    """
    # BUY, marketable limit above the stop: triggers on a rise.
    plugin = _linear_plugin(responses=[{'orderId': '702'}])
    plugin._last_price = 1933.8
    orders = asyncio.run(plugin.execute_entry(_entry_envelope(
        side='buy', qty=0.01, order_type=OrderType.LIMIT,
        stop=2030.5, limit=2032.4,
    )))
    _, _, body = plugin.calls[-1]
    assert body['orderType'] == 'Limit'
    assert body['price'] == '2032.4'
    assert body['triggerPrice'] == '2030.5'
    assert body['triggerDirection'] == 1  # buy triggers on a rise
    assert body['triggerBy'] == 'LastPrice'
    assert 'orderFilter' not in body
    assert orders[0].id == '702'

    # BUY, limit BELOW the market (a pullback price): still behind the stop.
    plugin = _linear_plugin(responses=[{'orderId': '703'}])
    plugin._last_price = 2100.0
    asyncio.run(plugin.execute_entry(_entry_envelope(
        side='buy', qty=0.01, order_type=OrderType.LIMIT,
        stop=2200.0, limit=2000.0,
    )))
    _, _, body = plugin.calls[-1]
    assert body['price'] == '2000'
    assert body['triggerPrice'] == '2200'
    assert body['triggerDirection'] == 1
    assert body['triggerBy'] == 'LastPrice'

    # SELL stop-limit: triggers on a fall.
    plugin = _linear_plugin(responses=[{'orderId': '704'}])
    plugin._last_price = 2100.0
    asyncio.run(plugin.execute_entry(_entry_envelope(
        side='sell', qty=0.01, order_type=OrderType.LIMIT,
        stop=2000.0, limit=1999.0,
    )))
    _, _, body = plugin.calls[-1]
    assert body['triggerPrice'] == '2000'
    assert body['triggerDirection'] == 2  # sell triggers on a fall
    assert body['triggerBy'] == 'LastPrice'


def __test_bybit_spot_stop_limit_is_left_to_the_engine__():
    """Spot declares the stop-limit SOFTWARE and refuses one sent anyway.

    Measured on the demo (2026-11-23, SOLUSDT): a spot conditional Buy Limit
    whose trigger is below the last price is accepted, its direction taken
    from the price at placement — a stop crossed in flight would arm the
    wrong way round.
    """
    plugin = _FakeBrokerBybit(responses=[{'orderId': '701'}])
    assert plugin.get_capabilities().stop_limit_order is CapabilityLevel.SOFTWARE
    plugin._last_price = 1933.8
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(plugin.execute_entry(_entry_envelope(
            side='buy', qty=0.01, order_type=OrderType.LIMIT,
            stop=2030.5, limit=2032.43,
        )))
    assert not plugin.calls
    linear = _linear_plugin()
    assert linear.get_capabilities().stop_limit_order is CapabilityLevel.NATIVE


@pytest.mark.parametrize("ret_code,side,stop,limit", [
    (110092, 'buy', 2030.5, 2032.4),
    (110093, 'sell', 2000.0, 1999.0),
])
def __test_bybit_crossed_entry_trigger_reject_flags_level_crossed__(ret_code, side, stop, limit):
    """110092 / 110093 on an entry: the trigger was already crossed.

    Measured on the demo (2026-11-23, SOLUSDT linear, ``triggerBy=LastPrice``):
    "expect Rising, but trigger_price <= current" for a buy, "expect Falling,
    but trigger_price >= current" for a sell. The engine then sends the order
    as Pine has it by then (a stop-limit as its plain limit).
    """
    plugin = _linear_plugin(responses=[BybitAPIError("expect Rising", ret_code=ret_code)])
    with pytest.raises(ExchangeOrderRejectedError) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(
            side=side, qty=0.01, order_type=OrderType.LIMIT, stop=stop, limit=limit,
        )))
    assert exc.value.level_crossed


def __test_bybit_other_entry_reject_is_not_level_crossed__():
    """Any other definitive entry reject keeps ``level_crossed`` unset."""
    plugin = _linear_plugin(responses=[BybitAPIError("params error", ret_code=10001)])
    with pytest.raises(ExchangeOrderRejectedError) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(
            side='buy', qty=0.01, order_type=OrderType.LIMIT, stop=2030.5, limit=2032.4,
        )))
    assert not exc.value.level_crossed


def __test_bybit_already_crossed_stop_limit_activates_now__():
    """A stop-limit whose stop the chart's last price already reached is a
    plain limit at once.

    In Pine a stop already passed at placement triggers immediately; a native
    trigger on it would be refused (110092 / 110093).
    """
    # Linear BUY: stop 1939.78 BELOW the market 1941.72 -> already crossed.
    plugin = _linear_plugin(responses=[{'orderId': '751'}])
    plugin._last_price = 1941.72
    orders = asyncio.run(plugin.execute_entry(_entry_envelope(
        side='buy', qty=0.01, order_type=OrderType.LIMIT,
        stop=1939.78, limit=1943.68,
    )))
    _, _, body = plugin.calls[-1]
    assert body['orderType'] == 'Limit'
    assert body['price'] == '1943.7'  # snapped to the 0.10 linear grid
    assert 'triggerPrice' not in body
    assert 'triggerDirection' not in body
    assert orders[0].id == '751'

    # Linear SELL: stop 2100 ABOVE the market 2099 -> already crossed.
    plugin = _linear_plugin(responses=[{'orderId': '752'}])
    plugin._last_price = 2099.0
    asyncio.run(plugin.execute_entry(_entry_envelope(
        side='sell', qty=0.01, order_type=OrderType.LIMIT,
        stop=2100.0, limit=2095.0,
    )))
    _, _, body = plugin.calls[-1]
    assert body['orderType'] == 'Limit'
    assert 'triggerPrice' not in body
    assert 'triggerDirection' not in body


def __test_bybit_both_set_stop_limit_amend_keeps_trigger__():
    """Amending a stop-limit before its trigger keeps the trigger in step with the stop."""
    plugin = _linear_plugin(responses=[{'orderId': '801'}])
    plugin._last_price = 1933.8
    old = _entry_envelope(
        side='buy', qty=0.01, order_type=OrderType.LIMIT,
        stop=2030.5, limit=2032.4,
    )
    new = _entry_envelope(
        side='buy', qty=0.01, order_type=OrderType.LIMIT,
        stop=2070.0, limit=2072.0,
    )
    asyncio.run(plugin.modify_entry(old, new))
    endpoint, _, body = plugin.calls[-1]
    assert endpoint == '/v5/order/amend'
    assert body['price'] == '2072'
    assert body['triggerPrice'] == '2070'


def __test_bybit_amend_to_current_values_is_an_idempotent_success__():
    """``retCode=10001 'order not modified'`` means the goal state holds.

    The engine diffs unrounded engine-domain values, so a tick-rounded /
    anchor-converted leg can legitimately amend onto its live values —
    the venue rejects that with the generic parameter code and this
    specific message (measured live, BTCUSD inverse exit amend; the raw
    reject crashed the run). Any other 10001 stays a real reject.
    """
    from pynecore_bybit.exceptions import BybitAPIError

    # The reject carries no ``orderId``: the leg keeps the one the venue
    # holds for it, or the engine's mapping loses the leg.
    plugin = _linear_plugin(responses=[
        BybitAPIError("Bybit API error on /v5/order/amend: retCode=10001 "
                      "retMsg='order not modified'", ret_code=10001),
        {'list': [{'orderId': '777', 'orderLinkId': 'c-1'}]},
    ])
    result = asyncio.run(plugin._amend_or_none(
        {'category': 'linear', 'symbol': 'ETHUSDT', 'orderLinkId': 'c-1',
         'qty': '0.01'}, coid='c-1'))
    assert result == {'orderId': '777'}
    assert plugin.calls[-1][0] == '/v5/order/realtime'

    # Spot words it differently (bybit-spot cycle 454: an exit qty that
    # rounds to the live one).
    plugin = _linear_plugin(responses=[
        BybitAPIError("Bybit API error on /v5/order/amend: retCode=10001 "
                      "retMsg='The order remains unchanged as the parameters "
                      "entered match the existing ones.'", ret_code=10001),
        {'list': [{'orderId': '778', 'orderLinkId': 'c-3'}]},
    ])
    result = asyncio.run(plugin._amend_or_none(
        {'category': 'spot', 'symbol': 'ETHUSDT', 'orderLinkId': 'c-3',
         'qty': '0.0099975'}, coid='c-3'))
    assert result == {'orderId': '778'}

    plugin = _linear_plugin(responses=[
        BybitAPIError("Bybit API error on /v5/order/amend: retCode=10001 "
                      "retMsg='params error'", ret_code=10001),
    ])
    with pytest.raises(BybitAPIError):
        asyncio.run(plugin._amend_or_none(
            {'category': 'linear', 'symbol': 'ETHUSDT', 'orderLinkId': 'c-2',
             'qty': '0.01'}, coid='c-2'))


def __test_bybit_execute_exit_and_close__():
    """SOFTWARE bracket legs and the market close"""
    plugin = _FakeBrokerBybit(responses=[
        {'orderId': '201'}, {'orderId': '202'},
    ])
    envelope = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP/SL', from_entry='Long', symbol='BTCUSDT', side='sell',
            qty=0.001, tp_price=110000.0, sl_price=90000.0,
        ),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )
    legs = asyncio.run(plugin.execute_exit(envelope))
    assert len(legs) == 2
    _, _, tp_body = plugin.calls[0]
    _, _, sl_body = plugin.calls[1]
    assert tp_body['orderType'] == 'Limit'
    assert tp_body['price'] == '110000'
    assert sl_body['orderFilter'] == 'StopOrder'
    assert sl_body['triggerPrice'] == '90000'
    assert sl_body['orderType'] == 'Market'
    assert {legs[0].client_order_id, legs[1].client_order_id} == \
           {tp_body['orderLinkId'], sl_body['orderLinkId']}
    assert plugin._order_identity[tp_body['orderLinkId']] == \
           ('TP/SL', 'Long', LegType.TAKE_PROFIT)
    assert plugin._order_identity[sl_body['orderLinkId']] == \
           ('TP/SL', 'Long', LegType.STOP_LOSS)

    # Trailing exits are refused loudly (capability is UNSUPPORTED).
    plugin = _FakeBrokerBybit()
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(plugin.execute_exit(DispatchEnvelope(
            intent=ExitIntent(
                pine_id='T', from_entry='Long', symbol='BTCUSDT', side='sell',
                qty=0.001, trail_offset=100.0,
            ),
            run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
        )))

    # Close: reduce-side market order.
    plugin = _FakeBrokerBybit(responses=[{'orderId': '203'}])
    order = asyncio.run(plugin.execute_close(DispatchEnvelope(
        intent=CloseIntent(pine_id='Long', symbol='BTCUSDT', side='sell', qty=0.001),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, body = plugin.calls[-1]
    assert body['orderType'] == 'Market'
    assert body['side'] == 'Sell'
    assert order.reduce_only is True
    assert plugin._order_identity[body['orderLinkId']] == \
           (None, 'Long', LegType.CLOSE)


def __test_bybit_exit_amend_keeps_the_order_id_of_an_unchanged_leg__(tmp_path):
    """A leg the venue reports unchanged keeps its order id in the amend result.

    Replays bybit-inverse cycle 248: the SL moved, the TP already stood at
    its level. The engine maps the bracket by the returned ids, so an
    empty TP id dropped that leg from the mapping.
    """
    from pynecore_bybit.exceptions import BybitAPIError

    plugin = _FakeBrokerBybit(responses=[{'orderId': '201'}, {'orderId': '202'}])
    _attach_store(plugin, tmp_path, "unchanged-leg")
    plugin._broker_started = True

    def _envelope(sl: float) -> DispatchEnvelope:
        return DispatchEnvelope(
            intent=ExitIntent(
                pine_id='TP/SL', from_entry='Long', symbol='BTCUSDT', side='sell',
                qty=0.001, tp_price=110000.0, sl_price=sl,
            ),
            run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
        )

    old = _envelope(90000.0)
    asyncio.run(plugin.execute_exit(old))
    plugin.calls.clear()
    plugin._responses = [
        BybitAPIError("Bybit API error on /v5/order/amend: retCode=10001 "
                      "retMsg='order not modified'", ret_code=10001),
        {'orderId': '202'},
    ]
    legs = asyncio.run(plugin.modify_exit(old, _envelope(91000.0)))

    assert [leg.id for leg in legs] == ['201', '202']
    assert [endpoint for endpoint, _, _ in plugin.calls] == ['/v5/order/amend'] * 2


@pytest.mark.parametrize('status', ['Filled', 'PartiallyFilledCanceled'])
def __test_bybit_exit_amend_over_an_executed_leg_keeps_the_bracket__(tmp_path, status):
    """An amend that finds a leg gone because it executed leaves the bracket as it is.

    Replays bybit-spot cycle 510: a qty amend raced the TP fill. The
    cancel+recreate fallback re-sent the filled leg's pinned id, adopted the
    filled order as the new leg, hit the spent SL id and escalated to a
    defensive close of the residual. The fill is the stream's to book and its
    OCA cascade retires the sibling, so the amend sends nothing more and maps
    the bracket by its existing order ids.
    """
    from pynecore_bybit.exceptions import BybitAPIError

    plugin = _FakeBrokerBybit(responses=[{'orderId': '201'}, {'orderId': '202'}])
    _attach_store(plugin, tmp_path, f"executed-leg-{status}")
    plugin._broker_started = True

    def _envelope(qty: float) -> DispatchEnvelope:
        return DispatchEnvelope(
            intent=ExitIntent(
                pine_id='TP/SL', from_entry='Long', symbol='BTCUSDT', side='sell',
                qty=qty, tp_price=110000.0, sl_price=90000.0,
            ),
            run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
        )

    old = _envelope(0.001)
    asyncio.run(plugin.execute_exit(old))
    tp_coid = old.client_order_id(KIND_EXIT_TP)
    plugin.calls.clear()
    plugin._responses = [
        BybitAPIError("Bybit API error on /v5/order/amend: retCode=110001 "
                      "retMsg='order not exists or too late to replace'",
                      ret_code=110001),
        {'list': []},
        {'list': [{
            'symbol': 'BTCUSDT', 'orderId': '201', 'orderLinkId': tp_coid,
            'orderStatus': status, 'side': 'Sell', 'orderType': 'Limit',
            'qty': '0.001', 'price': '110000', 'cumExecQty': '0.001',
            'leavesQty': '0',
        }]},
    ]
    legs = asyncio.run(plugin.modify_exit(old, _envelope(0.002)))

    assert [leg.id for leg in legs] == ['201', '202']
    assert [endpoint for endpoint, _, _ in plugin.calls] == [
        '/v5/order/amend', '/v5/order/realtime', '/v5/order/history',
    ]
    assert plugin._responses == []


def __test_bybit_exit_amend_over_an_unexecuted_gone_leg_replaces_the_bracket__(tmp_path):
    """A leg gone without any execution is replaced through cancel+recreate."""
    from pynecore_bybit.exceptions import BybitAPIError

    plugin = _FakeBrokerBybit(responses=[{'orderId': '201'}, {'orderId': '202'}])
    _attach_store(plugin, tmp_path, "unexecuted-gone-leg")
    plugin._broker_started = True

    def _envelope(qty: float) -> DispatchEnvelope:
        return DispatchEnvelope(
            intent=ExitIntent(
                pine_id='TP/SL', from_entry='Long', symbol='BTCUSDT', side='sell',
                qty=qty, tp_price=110000.0, sl_price=90000.0,
            ),
            run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
        )

    old = _envelope(0.001)
    asyncio.run(plugin.execute_exit(old))
    tp_coid = old.client_order_id(KIND_EXIT_TP)
    plugin.calls.clear()
    plugin._responses = [
        BybitAPIError("Bybit API error on /v5/order/amend: retCode=110001 "
                      "retMsg='order not exists or too late to replace'",
                      ret_code=110001),
        {'list': []},
        {'list': [{
            'symbol': 'BTCUSDT', 'orderId': '201', 'orderLinkId': tp_coid,
            'orderStatus': 'Cancelled', 'side': 'Sell', 'orderType': 'Limit',
            'qty': '0.001', 'price': '110000', 'cumExecQty': '0', 'leavesQty': '0',
        }]},
        {}, {},
        {'orderId': '301'}, {'orderId': '302'},
    ]
    legs = asyncio.run(plugin.modify_exit(old, _envelope(0.002)))

    assert [leg.id for leg in legs] == ['301', '302']
    assert [endpoint for endpoint, _, _ in plugin.calls][-2:] == ['/v5/order/create'] * 2
    assert plugin._responses == []


def __test_bybit_duplicate_coid_adoption__():
    """A duplicate orderLinkId reject adopts the already-landed order"""
    plugin = _FakeBrokerBybit(responses=[
        BybitAPIError("duplicate", ret_code=170141),
        # realtime lookup by orderLinkId finds the original
        {'list': [{'orderId': '999', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Buy', 'orderType': 'Market',
                   'qty': '0.0015', 'cumExecQty': '0.0015',
                   'orderStatus': 'Filled', 'createdTime': '1752600000000'}]},
    ])
    orders = asyncio.run(plugin.execute_entry(_entry_envelope()))
    assert orders[0].id == '999'
    assert plugin.calls[1][0] == '/v5/order/realtime'


def __test_bybit_duplicate_coid_spent__():
    """A duplicate orderLinkId with a DEAD original raises the spent error.

    Bybit never allows client-id reuse (measured live: a re-create after a
    confirmed cancel is rejected with 170141/110072), so adopting the
    cancelled row would silently report a working order that does not
    exist. The plugin must raise ClientOrderIdSpentError instead — the
    engine re-anchors and re-dispatches under a fresh id.
    """
    # Entry create collides with a CANCELLED original -> spent, not adopted.
    plugin = _FakeBrokerBybit(responses=[
        BybitAPIError("duplicate", ret_code=170141),
        {'list': [{'orderId': '888', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Buy', 'orderType': 'Limit',
                   'qty': '0.0015', 'cumExecQty': '0',
                   'orderStatus': 'Cancelled', 'createdTime': '1752600000000'}]},
    ])
    with pytest.raises(ClientOrderIdSpentError):
        asyncio.run(plugin.execute_entry(_entry_envelope(
            order_type=OrderType.LIMIT, limit=90000.0,
        )))

    # A LIVE original is still adopted (idempotent retry).
    plugin = _FakeBrokerBybit(responses=[
        BybitAPIError("duplicate", ret_code=170141),
        {'list': [{'orderId': '889', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Buy', 'orderType': 'Limit',
                   'qty': '0.0015', 'cumExecQty': '0',
                   'orderStatus': 'New', 'createdTime': '1752600000000'}]},
    ])
    orders = asyncio.run(plugin.execute_entry(_entry_envelope(
        order_type=OrderType.LIMIT, limit=90000.0,
    )))
    assert orders[0].id == '889'


def _attach_store(plugin, tmp_path, name: str) -> None:
    store = BrokerStore(tmp_path / f"{name}.sqlite", plugin_name=plugin.plugin_name)
    identity = RunIdentity(
        strategy_id="dup", symbol=plugin._market.symbol, timeframe="1",
        account_id=f"dup-{name}",
    )
    plugin.store_ctx = store.open_run(identity, script_source="// dup")


def __test_bybit_close_leg_executed_reads_every_send_of_the_close__(tmp_path, monkeypatch):
    """A leg close's executed volume comes from each send's own order.

    The restart replay re-sends only what this reports unexecuted, so it must
    sum every terminal order of the close, count a send that never reached
    the wire (no persist-first row) or was rejected as nothing, settle a send
    found in neither order endpoint from its own executions, and refuse to
    answer while any send is still working or a read failed.
    """
    plugin = _linear_plugin(responses=[{'orderId': '701'}, {'orderId': '702'}])
    _attach_store(plugin, tmp_path, "close-executed")
    first = 't3st-0a1b2c3d-0sgls2iio-c0:1'
    second = close_leg_attempt_client_order_id(first, 1)
    unsent = close_leg_attempt_client_order_id(first, 2)
    create_close_leg_row(
        plugin.store_ctx, coid=first, symbol='BTCUSDT', side='sell', qty=0.004,
        intent_key='Long', pine_entry_id='Long', parent_close_coid='t3st-0a1b2c3d-0sgls2iio-c0',
        leg_id='1', leg_volume=4, leg_pre_volume=10,
    )
    asyncio.run(plugin.close_leg('BTCUSDT', '1', 4, first))
    asyncio.run(plugin.close_leg('BTCUSDT', '1', 3, second))
    # The re-send's own row belongs to the same close.
    assert plugin.store_ctx.get_order(wire_link_id(second)).intent_key == 'Long'
    orders: dict[str, tuple[dict | None, bool]] = {
        wire_link_id(first): ({'orderStatus': 'PartiallyFilledCanceled', 'cumExecQty': '0.001'}, True),
        wire_link_id(second): ({'orderStatus': 'Filled', 'cumExecQty': '0.003'}, True),
        wire_link_id(unsent): (None, True),
    }

    executions: dict[str, tuple[list[dict], bool]] = {wire_link_id(unsent): ([], True)}
    # Every send's row is past the visibility grace, so an empty read settles it.
    aged_now = epoch_time() + execution_module._CLOSE_SEND_VISIBILITY_GRACE_MS / 1000 + 1
    monkeypatch.setattr(execution_module, 'epoch_time', lambda: aged_now)

    async def lookup(_market, link_id):
        return orders[link_id]

    async def order_executions(_market, order_id, _from_ms, until_ms=None, *,
                               order_link_id=None):
        assert order_id == '' and until_ms is None
        return executions[order_link_id]

    monkeypatch.setattr(plugin, '_confirm_lookup', lookup)
    monkeypatch.setattr(plugin, '_order_executions', order_executions)

    def executed() -> int | None:
        return asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [first, second, unsent], 0))

    assert executed() == 4
    orders[wire_link_id(second)] = ({'orderStatus': 'PartiallyFilled', 'cumExecQty': '0.001'}, True)
    assert executed() is None
    # Found in neither endpoint: not working, so its own executions settle it.
    orders[wire_link_id(second)] = (None, True)
    executions[wire_link_id(second)] = ([{'execQty': '0.002'}, {'execQty': '0.001'}], True)
    assert executed() == 4
    executions[wire_link_id(second)] = ([], True)
    assert executed() == 1
    executions[wire_link_id(second)] = ([{'execQty': '0.003'}], False)
    assert executed() is None
    orders[wire_link_id(second)] = (None, False)
    assert executed() is None
    # A refused POST leaves nothing under the id: the venue settles it as 0.
    orders[wire_link_id(second)] = (None, True)
    executions[wire_link_id(second)] = ([], True)
    mark_rejected(plugin.store_ctx, coid=wire_link_id(second))
    assert executed() == 1


@pytest.mark.parametrize('order', [
    {'orderStatus': 'Cancelled'},
    {'orderStatus': 'Cancelled', 'cumExecQty': ''},
    {'orderStatus': 'PartiallyFilledCanceled', 'cumExecQty': '0'},
    {'orderStatus': 'Filled', 'cumExecQty': '0'},
], ids=['missing', 'empty', 'partial_zero', 'filled_zero'])
def __test_bybit_close_leg_executed_never_reads_an_unusable_figure_as_zero__(
        tmp_path, monkeypatch, order):
    """An ended close order without a usable ``cumExecQty`` is not a send that executed nothing.

    A zero would make the restart replay re-send a close that may have
    executed: the answer is ``None`` until the order says what it executed.
    """
    plugin = _linear_plugin(responses=[{'orderId': '701'}])
    _attach_store(plugin, tmp_path, "close-executed-unusable")
    coid = 't3st-0a1b2c3d-0sgls2iio-c0:1'
    create_close_leg_row(
        plugin.store_ctx, coid=coid, symbol='BTCUSDT', side='sell', qty=0.004,
        intent_key='Long', pine_entry_id='Long', parent_close_coid='t3st-0a1b2c3d-0sgls2iio-c0',
        leg_id='1', leg_volume=4, leg_pre_volume=10,
    )
    asyncio.run(plugin.close_leg('BTCUSDT', '1', 4, coid))
    answer: dict = dict(order)

    async def lookup(_market, _link_id):
        return answer, True

    monkeypatch.setattr(plugin, '_confirm_lookup', lookup)
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], 0)) is None
    answer['cumExecQty'] = '0'
    answer['orderStatus'] = 'Cancelled'
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], 0)) == 0


@pytest.mark.parametrize(('order', 'expected'), [
    ({'orderStatus': 'Cancelled'}, (False, None)),
    ({'orderStatus': 'PartiallyFilledCanceled', 'cumExecQty': '0'}, (False, None)),
    ({'orderStatus': 'New'}, (False, None)),
    ({'orderStatus': 'Cancelled', 'cumExecQty': '0'}, (True, Decimal(0))),
    ({'orderStatus': 'New', 'cumExecQty': '0'}, (None, None)),
    ({'orderStatus': 'Cancelled', 'cumExecQty': '0.002'}, (False, Decimal('0.002'))),
], ids=['dead_missing', 'dead_contradictory', 'live_missing', 'dead_zero', 'live_zero',
        'dead_executed'])
def __test_bybit_rollback_readback_reads_a_zero_only_from_the_venue__(order, expected):
    """A rollback leg is re-dispatchable only on a dead order the venue says executed nothing."""
    plugin = _linear_plugin(responses=[{'list': [order]}])
    assert asyncio.run(plugin._rollback_readback('leg')) == expected


def __test_bybit_close_leg_executed_reads_a_send_the_parked_resolver_rejected__(
        tmp_path, monkeypatch):
    """A ``rejected`` row is not proof that the close never executed.

    The parked-dispatch resolver also writes ``rejected`` after three
    absent order lookups of a send whose disposition was unknown. When the
    order then shows up filled at Bybit, its execution must count; read as
    0 from the row state alone, the replay would reduce the leg twice.
    """
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "close-parked")
    coid = 't3st-0a1b2c3d-0sgls2iio-c0:1'
    link_id = wire_link_id(coid)

    async def lost_reply(*_args, **_kwargs):
        raise OrderDispositionUnknownError("reply lost", client_order_id=link_id)

    plugin._order_post = lost_reply
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(plugin.close_leg('BTCUSDT', '1', 4, coid))
    aged_now = epoch_time() + execution_module._CLOSE_SEND_VISIBILITY_GRACE_MS / 1000 + 1
    resolver = ParkedDispatchResolver(venue="Bybit", log=logging.getLogger(__name__),
                                      clock=lambda: aged_now)

    async def absent(_row):
        return ParkedVerdict(ParkedOutcome.ABSENT)

    for _ in range(3):
        asyncio.run(resolver.resolve(plugin.store_ctx, absent))
    row = plugin.store_ctx.get_order_for_run_id(link_id)
    assert row is not None and row.state == 'rejected'

    async def call(endpoint, params, *, auth=False):
        assert params.get('orderLinkId') == link_id
        if endpoint == '/v5/order/history':
            return {'list': [{'orderId': '931', 'orderLinkId': link_id,
                              'orderStatus': 'Filled', 'cumExecQty': '0.004',
                              'createdTime': str(row.created_ts_ms)}]}
        return {'list': [], 'nextPageCursor': ''}

    plugin._call = call
    monkeypatch.setattr(execution_module, 'epoch_time', lambda: aged_now)
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], 0)) == 4



class __test_helper_Crash(BaseException):
    """A process death between two statements: no ``except Exception`` runs."""


def __test_bybit_close_leg_executed_settles_a_send_the_crash_kept_off_the_wire__(
        tmp_path, monkeypatch):
    """A crash between the persist-first row and the POST leaves a real row
    for an order Bybit never received.

    The order is in neither order endpoint and has no execution, so once the
    visibility grace has passed the send executed nothing: the answer must be
    ``0`` (the replay re-sends the close under a new id), never ``None``
    forever, which would stall the replay while the leg has not shrunk.
    """
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "close-crash")
    coid = 't3st-0a1b2c3d-0sgls2iio-c0:1'
    link_id = wire_link_id(coid)

    async def crash(*_args, **_kwargs):
        raise __test_helper_Crash()

    plugin._order_post = crash
    with pytest.raises(__test_helper_Crash):
        asyncio.run(plugin.close_leg('BTCUSDT', '1', 4, coid))
    row = plugin.store_ctx.get_order(link_id)
    assert row is not None and row.closed_ts_ms is None
    reads: list[tuple[str, dict]] = []

    async def call(endpoint, params, *, auth=False):
        assert auth
        reads.append((endpoint, dict(params)))
        return {'list': [], 'nextPageCursor': ''}

    plugin._call = call
    since_ms = int(epoch_time() * 1000) - 5_000
    aged_now = epoch_time() + execution_module._CLOSE_SEND_VISIBILITY_GRACE_MS / 1000 + 1
    monkeypatch.setattr(execution_module, 'epoch_time', lambda: aged_now)
    executed = asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], since_ms))
    assert executed == 0
    execution_reads = [params for endpoint, params in reads
                       if endpoint == '/v5/execution/list']
    assert execution_reads
    assert all(params['orderLinkId'] == link_id and 'orderId' not in params
               for params in execution_reads)

    async def failing(endpoint, params, *, auth=False):
        if endpoint == '/v5/execution/list':
            raise BybitError("transport")
        return {'list': []}

    plugin._call = failing
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], since_ms)) is None


def __test_bybit_close_leg_executed_reads_a_send_closed_by_the_prior_instance__(tmp_path):
    """A send that filled before the crash keeps its closed row in the prior
    instance; the restarted instance must still count what it executed.

    Read from the current instance only, the row is missing and the send
    counts as never sent: with the leg replenished by another fill, the
    replay would send the completed reduction again.
    """
    plugin = _linear_plugin(responses=[{'orderId': '901'}])
    store = BrokerStore(tmp_path / "close-prior.sqlite", plugin_name=plugin.plugin_name)
    identity = RunIdentity(
        strategy_id="dup", symbol=plugin._market.symbol, timeframe="1",
        account_id="dup-close-prior",
    )
    plugin.store_ctx = store.open_run(identity, script_source="// dup")
    coid = 't3st-0a1b2c3d-0sgls2iio-c0:1'
    link_id = wire_link_id(coid)
    asyncio.run(plugin.close_leg('BTCUSDT', '1', 4, coid))
    plugin.store_ctx.close_order(link_id)
    plugin.store_ctx.close()
    plugin.store_ctx = store.open_run(identity, script_source="// dup")
    assert plugin.store_ctx.get_order(link_id) is None

    async def call(endpoint, params, *, auth=False):
        assert params.get('orderLinkId') == link_id
        if endpoint == '/v5/order/history':
            return {'list': [{'orderId': '901', 'orderLinkId': link_id,
                              'orderStatus': 'Filled', 'cumExecQty': '0.004',
                              'createdTime': '1000000000000'}]}
        return {'list': []}

    plugin._call = call
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], 0)) == 4


def __test_bybit_close_leg_executed_reads_a_send_whose_row_the_retention_purged__(tmp_path):
    """The retention purge removes a send's closed row while the pending close
    that sent it lives on.

    The missing row does not prove the send never reached the wire: the
    venue still holds the filled order, so it must be asked, and its
    execution counted. Counted as never sent, the replay of a replenished leg
    would send the completed reduction again.
    """
    plugin = _linear_plugin(responses=[{'orderId': '911'}])
    store = BrokerStore(tmp_path / "close-purged.sqlite", plugin_name=plugin.plugin_name)
    plugin.store_ctx = store.open_run(RunIdentity(
        strategy_id="dup", symbol=plugin._market.symbol, timeframe="1",
        account_id="dup-close-purged",
    ), script_source="// dup")
    coid = 't3st-0a1b2c3d-0sgls2iio-c0:1'
    link_id = wire_link_id(coid)
    asyncio.run(plugin.close_leg('BTCUSDT', '1', 4, coid))
    plugin.store_ctx.close_order(link_id)
    store._conn.execute("UPDATE orders SET closed_ts_ms = 1 WHERE client_order_id = ?",
                        (link_id,))
    assert store.cleanup_old_data() > 0
    assert plugin.store_ctx.get_order_for_run_id(link_id) is None
    reads: list[str] = []

    async def call(endpoint, params, *, auth=False):
        assert params.get('orderLinkId') == link_id
        reads.append(endpoint)
        if endpoint == '/v5/order/history':
            return {'list': [{'orderId': '911', 'orderLinkId': link_id,
                              'orderStatus': 'Filled', 'cumExecQty': '0.004',
                              'createdTime': '1000000000000'}]}
        return {'list': []}

    plugin._call = call
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], 0)) == 4
    assert '/v5/order/history' in reads


def __test_bybit_close_leg_executed_waits_for_a_send_the_venue_has_not_indexed__(
        tmp_path, monkeypatch):
    """A crash right after the POST leaves a row whose order Bybit booked but
    has not indexed yet (order placement is asynchronous).

    Every read is empty at first. Settling the send as unsent then would let
    the replay send a second close while the first one fills, so within the
    visibility grace the answer is ``None``; once the order is visible, its
    fill counts.
    """
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "close-lag")
    coid = 't3st-0a1b2c3d-0sgls2iio-c0:1'
    link_id = wire_link_id(coid)

    async def crash(*_args, **_kwargs):
        raise __test_helper_Crash()

    plugin._order_post = crash
    with pytest.raises(__test_helper_Crash):
        asyncio.run(plugin.close_leg('BTCUSDT', '1', 4, coid))
    visible = False

    async def call(endpoint, params, *, auth=False):
        assert params.get('orderLinkId') == link_id
        if visible and endpoint == '/v5/order/history':
            return {'list': [{'orderId': '921', 'orderLinkId': link_id,
                              'orderStatus': 'Filled', 'cumExecQty': '0.004',
                              'createdTime': str(int(epoch_time() * 1000))}]}
        return {'list': [], 'nextPageCursor': ''}

    plugin._call = call
    since_ms = int(epoch_time() * 1000) - 5_000
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], since_ms)) is None
    visible = True
    aged_now = epoch_time() + execution_module._CLOSE_SEND_VISIBILITY_GRACE_MS / 1000 + 1
    monkeypatch.setattr(execution_module, 'epoch_time', lambda: aged_now)
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], since_ms)) == 4


def __test_bybit_close_leg_executed_waits_for_a_rowless_send_the_venue_has_not_indexed__(
        monkeypatch):
    """Without a persist-first row the send's age is read from ``since_ms``.

    With no store (or no row of the id) the visibility grace must still hold:
    a fresh close the venue has not indexed yet would otherwise read as unsent
    and be sent a second time. Past the grace the empty reads settle it as 0.
    """
    plugin = _linear_plugin()
    assert plugin.store_ctx is None
    coid = 't3st-0a1b2c3d-0sgls2iio-c0:1'

    async def call(_endpoint, _params, *, auth=False):
        assert auth
        return {'list': [], 'nextPageCursor': ''}

    plugin._call = call
    since_ms = int(epoch_time() * 1000) - 1_000
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], since_ms)) is None
    aged_now = epoch_time() + execution_module._CLOSE_SEND_VISIBILITY_GRACE_MS / 1000 + 1
    monkeypatch.setattr(execution_module, 'epoch_time', lambda: aged_now)
    assert asyncio.run(plugin.close_leg_executed('BTCUSDT', '1', [coid], since_ms)) == 0


def __test_bybit_duplicate_coid_prior_instance_spent__(tmp_path):
    """A duplicate whose original predates this instance's dispatch is spent.

    A crashed prior instance can leave an orphaned envelope whose replay
    rebuilds a spent coid; the venue then returns the PREVIOUS run's already-
    filled order. Adopting it would report a phantom live order for a gone
    position, so the plugin raises ClientOrderIdSpentError (the engine
    re-anchors under a fresh id). The guard anchors on this instance's
    persist-first dispatch row: the original's ``createdTime`` predating it
    by more than the skew margin proves the order is a prior-run artefact.
    """
    plugin = _linear_plugin(responses=[
        BybitAPIError("duplicate", ret_code=170141),
        {'list': [{'orderId': '777', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Buy', 'orderType': 'Market',
                   'qty': '0.0015', 'cumExecQty': '0.0015',
                   'orderStatus': 'Filled', 'createdTime': '1000000000000'}]},
    ])
    _attach_store(plugin, tmp_path, "prior")
    envelope = _entry_envelope()
    coid = envelope.client_order_id(KIND_ENTRY)
    with pytest.raises(ClientOrderIdSpentError):
        asyncio.run(plugin.execute_entry(envelope))
    # Nothing of this instance landed under the id: its dispatch row and
    # identity must not claim the prior run's order (bybit-inverse cycle 225).
    assert plugin.store_ctx is not None
    spent_row = plugin.store_ctx.get_order(coid)
    assert spent_row is not None and spent_row.closed_ts_ms is not None
    assert coid not in plugin._order_identity
    # The closed row stays readable by id: a late execution of the prior
    # run's order must still resolve as foreign, never as this row's fill.
    assert plugin._resolve_identity(coid, '777') == (None, None, None)

    # A same-instant original (createdTime aligned with the dispatch row) is
    # a genuine in-process retry and is still adopted.
    plugin = _linear_plugin(responses=[
        BybitAPIError("duplicate", ret_code=170141),
        {'list': [{'orderId': '778', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Buy', 'orderType': 'Market',
                   'qty': '0.0015', 'cumExecQty': '0.0015', 'orderStatus': 'Filled',
                   'createdTime': str(int(epoch_time() * 1000) + 60_000)}]},
    ])
    _attach_store(plugin, tmp_path, "retry")
    orders = asyncio.run(plugin.execute_entry(_entry_envelope()))
    assert orders[0].id == '778'


def __test_bybit_duplicate_coid_reopened_row_anchors_on_the_fresh_dispatch__(tmp_path):
    """A dispatch row reopened for a fresh send anchors the guard on that send.

    The persist-first path reuses a CLOSED row when the engine rebuilds the
    same coid (bybit-inverse cycle 85: a consumed entry anchor replayed
    across a restart). The reopen restarts the row's creation instant, so
    the venue's already-filled original from the FIRST lifecycle predates
    this dispatch by far more than the skew margin and is spent — adopting
    it would report the dead order as the new entry (no fill, no position).
    """
    envelope = _entry_envelope()
    coid = envelope.client_order_id(KIND_ENTRY)
    first_lifecycle_ms = int(epoch_time() * 1000) - 1_800_000
    plugin = _linear_plugin(responses=[
        BybitAPIError("duplicate", ret_code=170141),
        {'list': [{'orderId': '760', 'orderLinkId': coid,
                   'symbol': 'BTCUSDT', 'side': 'Buy', 'orderType': 'Market',
                   'qty': '0.0015', 'cumExecQty': '0.0015',
                   'orderStatus': 'Filled',
                   'createdTime': str(first_lifecycle_ms + 200)}]},
    ])
    _attach_store(plugin, tmp_path, "reopen")
    ctx = plugin.store_ctx
    assert ctx is not None
    ctx.upsert_order(
        coid, symbol='BTCUSDT', side='buy', qty=0.0015, filled_qty=0.0015,
        state='confirmed', intent_key='Long', pine_entry_id='Long',
        exchange_order_id='760',
    )
    ctx.close_order(coid)
    ctx._store._conn.execute(  # noqa: SLF001 - age the first lifecycle
        "UPDATE orders SET created_ts_ms = ? WHERE client_order_id = ?",
        (first_lifecycle_ms, coid),
    )
    ctx._store._conn.commit()  # noqa: SLF001

    with pytest.raises(ClientOrderIdSpentError):
        asyncio.run(plugin.execute_entry(envelope))


def __test_bybit_exit_leg_spent_rolls_back_sibling__():
    """A spent exit-leg id cleans up the already-placed sibling leg.

    The engine answers ClientOrderIdSpentError by re-dispatching the WHOLE
    bracket under fresh ids, so a sibling this attempt already placed must
    be cancelled first or the fresh bracket would double it. The spent
    error must propagate as-is — NOT wrapped into
    BracketAttachAfterFillRejectedError (which would trigger a defensive
    flatten for a recoverable condition).
    """
    plugin = _FakeBrokerBybit(responses=[
        {'orderId': '201'},                          # TP leg lands
        BybitAPIError("duplicate", ret_code=170141),  # SL leg id collides
        {'list': [{'orderId': '777', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Market',
                   'qty': '0.001', 'cumExecQty': '0',
                   'orderStatus': 'Cancelled', 'createdTime': '1752600000000'}]},
        {},                                           # rollback cancel of TP
        {'list': [{'orderId': '201', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Limit',
                   'qty': '0.001', 'cumExecQty': '0',
                   'orderStatus': 'Cancelled',        # confirming readback
                   'createdTime': '1752600000000'}]},
    ])
    envelope = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP/SL', from_entry='Long', symbol='BTCUSDT', side='sell',
            qty=0.001, tp_price=110000.0, sl_price=90000.0,
        ),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )
    with pytest.raises(ClientOrderIdSpentError):
        asyncio.run(plugin.execute_exit(envelope))
    tp_coid = plugin.calls[0][2]['orderLinkId']
    cancel_endpoint, _, cancel_body = plugin.calls[3]
    assert cancel_endpoint == '/v5/order/cancel'
    assert cancel_body['orderLinkId'] == tp_coid



def _spent_sl_prefix() -> list:
    """Canned responses: TP lands, SL id collides with a CANCELLED original."""
    return [
        {'orderId': '201'},                           # TP leg lands
        BybitAPIError("duplicate", ret_code=170141),  # SL leg id collides
        {'list': [{'orderId': '777', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Market',
                   'qty': '0.001', 'cumExecQty': '0',
                   'orderStatus': 'Cancelled', 'createdTime': '1752600000000'}]},
    ]


def _bracket_envelope() -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP/SL', from_entry='Long', symbol='BTCUSDT', side='sell',
            qty=0.001, tp_price=110000.0, sl_price=90000.0,
        ),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )


def __test_bybit_exit_leg_spent_quarantined_rollback_escalates__():
    """A quarantine-refused sibling rollback escalates instead of leaking.

    The TP leg already landed, so the refusal must not leave execute_exit as
    a request that never left the client: the cleanup is unverified, which
    is the defensive-flatten path at the full bracket size.
    """
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        VenueWritesQuarantinedError("POST /v5/order/cancel"),  # rollback cancel
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == pytest.approx(0.001)
    cancels = [c for c in plugin.calls if c[0] == '/v5/order/cancel']
    assert len(cancels) == 1

def __test_bybit_exit_leg_spent_ambiguous_rollback__():
    """An ambiguous sibling rollback must not replace the spent signal.

    If the rollback cancel of the already-placed TP leg fails ambiguously,
    letting OrderDispositionUnknownError leave execute_exit would park the
    WHOLE bracket dispatch on the TP coid — pending verification could then
    adopt that lone TP as the complete bracket (position without its stop).
    The plugin must resolve the ambiguity locally (readback + one cancel
    retry) and only when that fails escalate to the defensive-flatten path
    (BracketAttachAfterFillRejectedError).
    """
    # (1) Ambiguous cancel, readback shows the cancel actually LANDED
    # (Cancelled, nothing filled) -> rollback verified, spent propagates.
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        BybitAPIError("server error", ret_code=10016),  # rollback cancel
        {'list': [{'orderId': '201', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Limit',
                   'qty': '0.001', 'cumExecQty': '0',
                   'orderStatus': 'Cancelled', 'createdTime': '1752600000000'}]},
    ])
    with pytest.raises(ClientOrderIdSpentError):
        asyncio.run(plugin.execute_exit(_bracket_envelope()))

    # (2) Ambiguous cancel, readback shows the TP still LIVE -> one cancel
    # retry lands -> confirming readback (dead, zero fills) -> rollback
    # verified, spent propagates.
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        BybitAPIError("server error", ret_code=10016),  # rollback cancel
        {'list': [{'orderId': '201', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Limit',
                   'qty': '0.001', 'cumExecQty': '0',
                   'orderStatus': 'New', 'createdTime': '1752600000000'}]},
        {},                                             # cancel retry lands
        {'list': [{'orderId': '201', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Limit',
                   'qty': '0.001', 'cumExecQty': '0',
                   'orderStatus': 'Cancelled',          # confirming readback
                   'createdTime': '1752600000000'}]},
    ])
    with pytest.raises(ClientOrderIdSpentError):
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    cancels = [c for c in plugin.calls if c[0] == '/v5/order/cancel']
    assert len(cancels) == 2

    # (3) Ambiguous cancel, readback unreadable (both lookup endpoints
    # fail), cancel retry ambiguous again -> disposition cannot be pinned
    # down -> defensive flatten, NOT a whole-dispatch park. The executed
    # amount is unmeasurable, so the close keeps the full bracket size.
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        BybitAPIError("server error", ret_code=10016),  # rollback cancel
        BybitAPIError("server error", ret_code=10016),  # realtime lookup
        BybitAPIError("server error", ret_code=10016),  # history lookup
        BybitAPIError("server error", ret_code=10016),  # cancel retry
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == pytest.approx(0.001)

    # (4) Ambiguous cancel, readback shows the TP (partly) EXECUTED -> the
    # bracket can never be cleanly re-dispatched (a fresh TP would double
    # the exit) -> defensive flatten sized to the CONFIRMED RESIDUAL (the
    # booked fill already reduced the position; a full-size spot close
    # would oversell), and no second cancel attempt.
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        BybitAPIError("server error", ret_code=10016),  # rollback cancel
        {'list': [{'orderId': '201', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Limit',
                   'qty': '0.001', 'cumExecQty': '0.0004',
                   'orderStatus': 'PartiallyFilledCanceled',
                   'createdTime': '1752600000000'}]},
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == pytest.approx(0.0006)
    cancels = [c for c in plugin.calls if c[0] == '/v5/order/cancel']
    assert len(cancels) == 1

    # (5) The rollback cancel SUCCEEDS but a fill raced it: the confirming
    # readback shows PartiallyFilledCanceled with executed quantity -> the
    # nominal cancel answer must not be trusted, a fresh bracket would
    # double the already-booked exit -> defensive flatten sized to the
    # residual.
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        {},                                             # rollback cancel OK
        {'list': [{'orderId': '201', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Limit',
                   'qty': '0.001', 'cumExecQty': '0.0004',
                   'orderStatus': 'PartiallyFilledCanceled',
                   'createdTime': '1752600000000'}]},
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == pytest.approx(0.0006)
    cancels = [c for c in plugin.calls if c[0] == '/v5/order/cancel']
    assert len(cancels) == 1

    # (6) The rollback cancel rejects with "order not found" because the
    # TP already FILLED completely: the benign not-found mapping must not
    # count as a rollback -> readback shows Filled -> defensive flatten
    # with a ZERO residual (the full fill already flattened the exposure;
    # a full-size close would sell inventory the position no longer has).
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        BybitAPIError("not found", ret_code=170213),    # rollback cancel
        {'list': [{'orderId': '201', 'orderLinkId': 'whatever',
                   'symbol': 'BTCUSDT', 'side': 'Sell', 'orderType': 'Limit',
                   'qty': '0.001', 'cumExecQty': '0.001',
                   'orderStatus': 'Filled', 'createdTime': '1752600000000'}]},
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == 0.0

    # (7) The rollback cancel succeeds but the confirming readback cannot
    # be obtained (both lookup endpoints fail) -> the zero-fill invariant
    # is unproven -> defensive flatten at the full (conservative) size,
    # no second cancel attempt.
    plugin = _FakeBrokerBybit(responses=_spent_sl_prefix() + [
        {},                                             # rollback cancel OK
        BybitAPIError("server error", ret_code=10016),  # realtime lookup
        BybitAPIError("server error", ret_code=10016),  # history lookup
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == pytest.approx(0.001)
    cancels = [c for c in plugin.calls if c[0] == '/v5/order/cancel']
    assert len(cancels) == 1


def __test_bybit_exit_leg_reduce_only_zero_position_is_proven_flat__():
    """A reduce-only exit leg refused because the position is already flat
    (retCode 110017 'current position is zero') is a proven-flat signal.

    On a netting venue a bracket re-emission can race a close that already
    flattened the shared net position: the venue then refuses the reduce-only
    leg with 110017. This is NOT an unprotected-position emergency — surfacing
    it as a full-size BracketAttachAfterFillRejectedError makes the engine
    dispatch a defensive close that ITSELF rejects reduce-only against the flat
    position (the live-lab multi-entry-bracket failure halted the run then). The
    plugin signals proven-flat (``qty=0``) so the engine skips the defensive
    close and runs only the OCA / residual cleanup cascade.
    """
    plugin = _linear_plugin(responses=[
        BybitAPIError(
            "Bybit API error on /v5/order/create: retCode=110017 "
            "retMsg='current position is zero, cannot fix reduce-only "
            "order qty'",
            ret_code=110017,
        ),
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == 0.0
    assert exc.value.error_code == '110017'

    # A DIFFERENT 110017 variant — reduce-only qty larger than a still-OPEN
    # position — is NOT proven-flat: the position remains and a full-size
    # defensive close must still fire.
    plugin = _linear_plugin(responses=[
        BybitAPIError(
            "Bybit API error on /v5/order/create: retCode=110017 "
            "retMsg='reduce-only order qty is larger than current position'",
            ret_code=110017,
        ),
    ])
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_bracket_envelope()))
    assert exc.value.qty == pytest.approx(0.001)


def __test_bybit_execute_cancel__():
    """Cancel by orderLinkId; order-not-found is a benign no-op"""
    plugin = _FakeBrokerBybit(responses=[{'orderId': '301'}])
    asyncio.run(plugin.execute_entry(_entry_envelope(
        order_type=OrderType.LIMIT, limit=90000.0,
    )))
    coid = plugin.calls[-1][2]['orderLinkId']
    plugin._responses = [{}]
    envelope = DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='BTCUSDT'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )
    assert asyncio.run(plugin.execute_cancel(envelope)) is True
    endpoint, _, body = plugin.calls[-1]
    assert endpoint == '/v5/order/cancel'
    assert body['orderLinkId'] == coid

    # Already gone: retCode 170213 normalizes to a benign True.
    plugin._responses = [BybitAPIError("gone", ret_code=170213)]
    assert asyncio.run(plugin.execute_cancel(envelope)) is True

    # cancel-all returns the cancelled count.
    plugin._responses = [{'list': [{'orderId': '1'}, {'orderId': '2'}]}]
    assert asyncio.run(plugin.execute_cancel_all()) == 2


def __test_bybit_cancel_all_arms_expected_before_venue_call__():
    """Native cancel-all arms the engine's expected-cancel sink BEFORE the
    venue ``/v5/order/cancel-all`` POST, passing the market symbol, so the
    follow-up CANCELLED pushes are routed as the engine's own cancels."""
    plugin = _FakeBrokerBybit(responses=[{'list': [{'orderId': '1'}]}])
    armed: list[tuple[str | None, int]] = []
    # Record the symbol AND how many REST calls had happened at sink time —
    # zero proves the arm precedes the venue round-trip.
    plugin.native_cancel_all_expected_sink = (
        lambda symbol=None: armed.append((symbol, len(plugin.calls)))
    )

    assert asyncio.run(plugin.execute_cancel_all()) == 1

    assert armed == [(plugin._market.symbol, 0)]
    assert plugin.calls[-1][0] == '/v5/order/cancel-all'



def __test_bybit_cancel_all_under_quarantine_never_arms_expected__():
    """A quarantine-refused cancel-all raises before arming the engine's
    expected-cancel sink and before any venue call, so no expected-cancel
    marker is ever left behind for a cancel that did not happen."""
    plugin = _FakeBrokerBybit()
    armed: list[str | None] = []
    plugin.native_cancel_all_expected_sink = (
        lambda symbol=None: armed.append(symbol)
    )
    plugin.venue_writes_blocked = lambda: True

    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.execute_cancel_all())

    assert armed == []
    assert plugin.calls == []

def __test_bybit_event_stream_translation__():
    """Private execution/order pushes -> OrderEvents with Pine identity"""
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None
    plugin._record_identity('coid-entry', pine_id='Long', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.002)

    # First slice: partial fill with incremental qty and execId as fill_id.
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': 'e-1',
            'orderId': '401', 'orderLinkId': 'coid-entry', 'side': 'Buy',
            'execQty': '0.001', 'execPrice': '100000', 'execFee': '0.000001',
            'feeCurrency': 'BTC', 'execTime': '1752600000500',
        }],
    }, market)
    assert len(events) == 1
    event = events[0]
    assert event.event_type == 'partial'
    # The spot buy fee (0.000001 BTC) is charged in the BASE coin, so the
    # engine-facing position delta is the NET base received (0.001 - fee),
    # matching the inventory ledger and get_position — not the gross qty.
    assert event.fill_qty == pytest.approx(0.000999)
    assert event.fill_id == 'e-1'
    assert event.pine_id == 'Long'
    assert event.leg_type is LegType.ENTRY
    assert event.order.client_order_id == 'coid-entry'

    # Second slice completes the dispatch quantity -> 'filled'.
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': 'e-2',
            'orderId': '401', 'orderLinkId': 'coid-entry', 'side': 'Buy',
            'execQty': '0.001', 'execPrice': '100010', 'execFee': '0',
            'execTime': '1752600001000',
        }],
    }, market)
    assert events[0].event_type == 'filled'
    assert events[0].order.remaining_qty == 0.0

    # A replayed execId is dropped.
    assert plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': 'e-2',
            'orderId': '401', 'orderLinkId': 'coid-entry', 'side': 'Buy',
            'execQty': '0.001', 'execPrice': '100010', 'execTime': '1',
        }],
    }, market) == []

    # An external fill (foreign orderLinkId) must not reach the engine.
    assert plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': 'e-3',
            'orderId': '402', 'orderLinkId': 'someone-else', 'side': 'Sell',
            'execQty': '1', 'execPrice': '100000', 'execTime': '1',
        }],
    }, market) == []

    # Order topic: a cancel transition maps with identity; fills are skipped.
    plugin._record_identity('coid-tp', pine_id='TP/SL', from_entry='Long',
                            leg_type=LegType.TAKE_PROFIT, qty=0.002)
    events = plugin._translate_order_rows({
        'topic': 'order',
        'data': [
            {'symbol': 'BTCUSDT', 'orderId': '403', 'orderLinkId': 'coid-tp',
             'orderStatus': 'Cancelled', 'side': 'Sell', 'orderType': 'Limit',
             'qty': '0.002', 'cumExecQty': '0', 'price': '110000',
             'createdTime': '1752600000000'},
            {'symbol': 'BTCUSDT', 'orderId': '403', 'orderLinkId': 'coid-tp',
             'orderStatus': 'Filled', 'side': 'Sell', 'orderType': 'Limit',
             'qty': '0.002', 'cumExecQty': '0.002', 'price': '110000',
             'createdTime': '1752600000000'},
        ],
    }, market)
    assert len(events) == 1
    assert events[0].event_type == 'cancelled'
    assert events[0].pine_id == 'TP/SL'
    assert events[0].from_entry == 'Long'
    assert events[0].leg_type is LegType.TAKE_PROFIT


def __test_bybit_exit_leg_fill_nets_entry_ownership__(tmp_path):
    """A dispatched TP/SL exit fill nets the durable entry rows it consumed.

    The flat sweep only retires entry rows on a genuine flat, but an exit
    leg's fill can leave the position non-flat (inverse contract
    quantization strands a sub-entry residue, measured on the inverse lane,
    cycle 47: book 465 contracts vs venue 2). Without per-fill netting the
    cycle-end book read and the next restart's adoption then over-count
    exposure the venue already closed.
    """
    from pynecore.core.broker.store_helpers import ENTRY_KIND_POSITION

    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "exitnet")
    market = plugin._market
    for coid, pine_id in (('e1', 'S1'), ('e2', 'S2')):
        plugin.store_ctx.upsert_order(
            coid, symbol=market.symbol, side='sell', qty=0.3, filled_qty=0.3,
            state='confirmed', intent_key=coid, pine_entry_id=pine_id,
            exchange_order_id=f'x-{coid}',
            extras={'kind': ENTRY_KIND_POSITION, 'order_type': 'market'},
        )
    plugin.store_ctx.upsert_order(
        'coid-tp', symbol=market.symbol, side='buy', qty=0.4, filled_qty=0.0,
        state='confirmed', intent_key='coid-tp', pine_entry_id='S1-X',
        exchange_order_id='501',
        extras={'kind': 'exit_leg', 'order_type': 'limit'},
    )
    plugin._record_identity('coid-tp', pine_id='S1-X', from_entry='S1',
                            leg_type=LegType.TAKE_PROFIT, qty=0.4)

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': market.symbol, 'execType': 'Trade', 'execId': 'tp-1',
            'orderId': '501', 'orderLinkId': 'coid-tp', 'side': 'Buy',
            'execQty': '0.4', 'execPrice': '100000', 'execFee': '0',
            'execTime': '1752600002000',
        }],
    }, market)

    assert len(events) == 1
    assert events[0].event_type == 'filled'
    assert events[0].leg_type is LegType.TAKE_PROFIT
    # FIFO consumption: the oldest entry is fully retired, the second keeps
    # only its unconsumed residual — the live-row signed sum equals the
    # venue's remaining short in the wire domain.
    live = {row.client_order_id: row
            for row in plugin.store_ctx.iter_live_orders()}
    assert 'e1' not in live
    assert 'coid-tp' not in live
    assert live['e2'].filled_qty == pytest.approx(0.2)
    signed = sum(row.filled_qty if row.side == 'buy' else -row.filled_qty
                 for row in live.values())
    assert signed == pytest.approx(-0.2)


def __test_bybit_amend_relabels_repeated_new_push__():
    """A re-pushed ``New`` on a known order id becomes ``amended``, not ``created``.

    Bybit echoes ``orderStatus='New'`` on the SAME order id after an in-place
    amend (``POST /v5/order/amend``); the first push is the genuine creation,
    every later one confirms an amend.
    """
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None
    plugin._record_identity('coid-amend', pine_id='Long', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)

    def _new_push():
        return {
            'topic': 'order',
            'data': [{
                'symbol': 'BTCUSDT', 'orderId': '501', 'orderLinkId': 'coid-amend',
                'orderStatus': 'New', 'side': 'Sell', 'orderType': 'Limit',
                'qty': '0.001', 'cumExecQty': '0', 'price': '65150.7',
                'createdTime': '1752600000000',
            }],
        }

    # First push: genuine creation.
    events = plugin._translate_order_rows(_new_push(), market)
    assert len(events) == 1
    assert events[0].event_type == 'created'
    assert events[0].pine_id == 'Long'

    # Second push (post-amend echo, same order id): relabelled as amended.
    events = plugin._translate_order_rows(_new_push(), market)
    assert len(events) == 1
    assert events[0].event_type == 'amended'
    assert events[0].order.id == '501'
    assert events[0].pine_id == 'Long'


def __test_bybit_cancel_close_order_idempotent__(tmp_path):
    """A venue cancel echo after the REST-ack close writes no duplicate audit.

    The REST cancel ACK closes the store row synchronously; the private
    ``order`` push then echoes the same terminal transition. Re-closing an
    already-closed row would append a second ``order_closed`` audit event
    for one logical cancel — the translator must skip the close when the
    row is no longer live.
    """
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None
    _attach_store(plugin, tmp_path, "close-dup")
    coid = 'coid-limit'
    plugin._record_identity(coid, pine_id='Long', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)
    plugin.store_ctx.upsert_order(
        coid, symbol='BTCUSDT', side='buy', qty=0.001, state='working',
    )

    push = {
        'topic': 'order',
        'data': [
            {'symbol': 'BTCUSDT', 'orderId': '501', 'orderLinkId': coid,
             'orderStatus': 'Cancelled', 'side': 'Buy', 'orderType': 'Limit',
             'qty': '0.001', 'cumExecQty': '0', 'price': '90000',
             'createdTime': '1752600000000'},
        ],
    }

    # First push (mirrors the private-stream echo of a REST-ACK cancel) closes
    # the row and writes exactly one terminal audit event.
    events = plugin._translate_order_rows(push, market)
    assert len(events) == 1 and events[0].event_type == 'cancelled'
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is not None

    def _closed_count() -> int:
        return sum(1 for _ in
                   plugin.store_ctx.iter_events_by_kind_for_run_id('order_closed'))

    assert _closed_count() == 1

    # A duplicate push for the already-closed row emits the event but must not
    # append a second ``order_closed`` audit row.
    events = plugin._translate_order_rows(push, market)
    assert len(events) == 1 and events[0].event_type == 'cancelled'
    assert _closed_count() == 1


def _partial_entry_plugin(tmp_path, name: str, *, filled: float, responses=None):
    """Linear plugin with one store-backed working LIMIT entry row."""
    plugin = _linear_plugin(responses=responses)
    _attach_store(plugin, tmp_path, name)
    coid = 'coid-partial'
    plugin._record_identity(coid, pine_id='Long', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.01)
    plugin.store_ctx.upsert_order(
        coid, symbol='BTCUSDT', side='buy', qty=0.01, filled_qty=filled,
        state='confirmed', pine_entry_id='Long', exchange_order_id='601',
        extras={'kind': ENTRY_KIND_WORKING, 'order_id': '601'},
    )
    return plugin, coid


def _entry_cancel_envelope() -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='BTCUSDT'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )


def _execution_push(coid: str, exec_id: str, qty: str) -> dict:
    return {
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': exec_id,
            'orderId': '601', 'orderLinkId': coid, 'side': 'Buy',
            'execQty': qty, 'execPrice': '100000', 'execFee': '0',
            'execTime': '1752600000500',
        }],
    }


def __test_bybit_partial_entry_cancel_keeps_the_filled_exposure_owned__(tmp_path):
    """Cancelling a partially filled entry retires only its unfilled remainder.

    The filled slice is live exposure the entry row owns (hedge-mode run
    scoping and restart adoption read the live rows), so the row stays live.
    The REST cancel ACK carries no fill figure: the row keeps its size, so an
    execution that landed before the cancel but is delivered after it still
    books into it, and the venue's terminal echo then normalizes the row to
    the executed quantity — a settled position row.
    """
    plugin, coid = _partial_entry_plugin(
        tmp_path, "partial-cancel", filled=0.004, responses=[{}],
    )
    market = plugin._market
    assert market is not None

    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is True
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.qty == pytest.approx(0.01)
    assert row.filled_qty == pytest.approx(0.004)
    assert (row.extras or {}).get(ENTRY_REMAINDER_CANCELLED_EXTRA) is True
    assert plugin._tracked_refs(row) == set()
    plugin._position_mode = POSITION_MODE_HEDGE
    assert plugin._run_owned_signed_size() == pytest.approx(0.004)

    events = plugin._translate_executions(
        _execution_push(coid, 'e-late', '0.001'), market,
    )
    assert len(events) == 1 and events[0].fill_qty == pytest.approx(0.001)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.filled_qty == pytest.approx(0.005)

    events = plugin._translate_order_rows({
        'topic': 'order',
        'data': [{'symbol': 'BTCUSDT', 'orderId': '601', 'orderLinkId': coid,
                  'orderStatus': 'PartiallyFilledCanceled', 'side': 'Buy',
                  'orderType': 'Limit', 'qty': '0.01', 'cumExecQty': '0.005',
                  'price': '90000', 'createdTime': '1752600000000'}],
    }, market)
    assert len(events) == 1 and events[0].event_type == 'cancelled'
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.qty == pytest.approx(0.005)
    assert (row.extras or {}).get(ENTRY_CANCEL_CUM_EXEC_EXTRA) == pytest.approx(0.005)
    assert plugin._tracked_refs(row) == {('positions', 'BTCUSDT')}
    assert plugin._run_owned_signed_size() == pytest.approx(0.005)


def __test_bybit_entry_cancelled_before_its_first_fill_is_delivered_stays_owned__(
        tmp_path):
    """A cancel ACK that races the entry's first execution never drops it.

    The cancel ACK arrives while the row has booked nothing; the venue's
    terminal push then reports the fill and the execution follows. The row
    must survive the ACK, take the pushed executed quantity as its size, queue
    the per-order recovery for the not-yet-booked execution, and own the
    exposure once the execution books.
    """
    plugin, coid = _partial_entry_plugin(
        tmp_path, "cancel-first-fill", filled=0.0, responses=[{}],
    )
    market = plugin._market
    assert market is not None

    # The bare ACK proves no unfilled end (Bybit cancels asynchronously): the
    # cancel is not reported landed, so the engine keeps the order tracked.
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is False
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.qty == pytest.approx(0.01)

    plugin._translate_order_rows({
        'topic': 'order',
        'data': [{'symbol': 'BTCUSDT', 'orderId': '601', 'orderLinkId': coid,
                  'orderStatus': 'PartiallyFilledCanceled', 'side': 'Buy',
                  'orderType': 'Limit', 'qty': '0.01', 'cumExecQty': '0.004',
                  'price': '90000', 'createdTime': '1752600000000'}],
    }, market)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.qty == pytest.approx(0.004)
    assert row.filled_qty == pytest.approx(0.0)
    assert plugin._unbooked_fill_orders[coid] == ('601', Decimal('0.004'))

    events = plugin._translate_executions(
        _execution_push(coid, 'e-first', '0.004'), market,
    )
    assert len(events) == 1 and events[0].event_type == 'filled'
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.filled_qty == pytest.approx(0.004)
    plugin._position_mode = POSITION_MODE_HEDGE
    assert plugin._run_owned_signed_size() == pytest.approx(0.004)
    # The engine's retry is answered from the settled row, without a second
    # cancel request (the fake holds no response for one): not landed while
    # the fill event still waits for the engine, landed once its receipt
    # shows the engine booked it.
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is False
    plugin.store_ctx.record_fill_receipts([FillReceipt('e-first', booked=True, fee=0.0)])
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is True


def __test_bybit_first_entry_cancel_ack_is_not_landed_until_the_fill_is_known__(tmp_path):
    """The strategy's first cancel of an entry does not report a bare ACK as landed.

    Bybit processes the cancel asynchronously and a fill can win it, so the
    engine must keep the order tracked (``False``) instead of tearing down
    its pending partial protection. When the execution then books on the
    row, the cancel stays not landed until the engine's fill receipt shows
    it took the fill; the retry is then answered from the row — the entry
    filled — without a second cancel request.
    """
    plugin, coid = _partial_entry_plugin(
        tmp_path, "first-cancel-race", filled=0.0, responses=[{}],
    )
    market = plugin._market
    assert market is not None
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is False
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is False, \
        "nothing settled yet, and no second request is sent"

    # The execution books on the row while its event still waits in the
    # queue: the engine has not armed the partial protection on it yet, so
    # the cancel is still not landed.
    events = plugin._translate_executions(_execution_push(coid, 'e-won', '0.004'), market)
    assert len(events) == 1 and events[0].fill_qty == pytest.approx(0.004)
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is False
    plugin.store_ctx.record_fill_receipts([FillReceipt('e-won', booked=True, fee=0.0)])
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is True
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.filled_qty == pytest.approx(0.004)


def __test_bybit_partial_entry_cancel_push_normalizes_to_cum_exec__(tmp_path):
    """A missed REST ACK: the terminal ``order`` push alone settles the row.

    The push's ``cumExecQty`` is ahead of the booked cursor (an execution not
    yet delivered), so the row keeps that executed quantity as its size and
    the pending execution books into it.
    """
    plugin, coid = _partial_entry_plugin(tmp_path, "partial-push", filled=0.004)
    market = plugin._market
    assert market is not None
    plugin._translate_order_rows({
        'topic': 'order',
        'data': [{'symbol': 'BTCUSDT', 'orderId': '601', 'orderLinkId': coid,
                  'orderStatus': 'PartiallyFilledCanceled', 'side': 'Buy',
                  'orderType': 'Limit', 'qty': '0.01', 'cumExecQty': '0.006',
                  'price': '90000', 'createdTime': '1752600000000'}],
    }, market)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.qty == pytest.approx(0.006)
    assert row.filled_qty == pytest.approx(0.004)

    plugin._translate_executions(_execution_push(coid, 'e-pending', '0.002'), market)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.filled_qty == pytest.approx(0.006)
    assert row.qty == pytest.approx(0.006)


def __test_bybit_cancel_of_a_filled_entry_keeps_its_row__(tmp_path):
    """``strategy.cancel`` after the entry filled must not drop its ownership.

    The venue answers order-not-found (the order is done); the fully filled
    entry row is the position's ownership record and stays live for the
    flat sweep. A zero-fill entry is retired once the venue's terminal order
    truth confirms it never executed.
    """
    plugin, coid = _partial_entry_plugin(
        tmp_path, "filled-cancel", filled=0.01,
        responses=[BybitAPIError("gone", ret_code=170213)],
    )
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is True
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.qty == pytest.approx(0.01)

    plugin, coid = _partial_entry_plugin(
        tmp_path, "unfilled-cancel", filled=0.0, responses=[{}],
    )
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is False
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    plugin._translate_order_rows({
        'topic': 'order',
        'data': [{'symbol': 'BTCUSDT', 'orderId': '601', 'orderLinkId': coid,
                  'orderStatus': 'Cancelled', 'side': 'Buy',
                  'orderType': 'Limit', 'qty': '0.01', 'cumExecQty': '0',
                  'price': '90000', 'createdTime': '1752600000000'}],
    }, plugin._market)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is not None
    # The zero-fill proof lands the engine's retry, with no request sent.
    assert asyncio.run(plugin.execute_cancel(_entry_cancel_envelope())) is True


def __test_bybit_spot_port_min_sellable_floor__():
    """min_sellable_base folds the grid, min-qty and min-notional floors.

    The notional leg needs a price; without one the port must answer
    "unknown" (the manager then skips dust compaction) rather than guess.
    """
    plugin = _FakeBrokerBybit()
    market = _instrument(qty_step_str='0.00001', qty_step=0.00001,
                         min_order_qty=0.00001, min_order_amt=5.0)

    plugin._last_price = None
    assert asyncio.run(spot_port_for(plugin, market).min_sellable_base()) is None

    # Price 4000: the 5-USD minimum notional dominates the grid floors.
    plugin._last_price = 4000.0
    assert (asyncio.run(spot_port_for(plugin, market).min_sellable_base())
            == Decimal('0.00125'))

    # No notional minimum: the larger of grid step and min qty rules, and
    # no price is needed for it.
    plugin._last_price = None
    no_amt = _instrument(qty_step_str='0.00001', qty_step=0.00001,
                         min_order_qty=0.0002, min_order_amt=0.0)
    assert (asyncio.run(spot_port_for(plugin, no_amt).min_sellable_base())
            == Decimal('0.0002'))


def __test_bybit_spot_dust_threshold_is_the_least_sellable_quantity__():
    """The engine books flat what the plugin reports flat: below a sellable sell.

    The inventory compacts a fold below :meth:`~_BybitSpotPort.min_sellable_base` away, so
    the engine's dust threshold must be the same bound; the grid step alone
    took a compacted fee residue for an external close (bybit-spot c313,
    2026-10-18: three 0.00999 brackets over 0.009995 entries left 1.5e-05,
    and ``minOrderAmt`` 5 USDC at ~2400 makes ~0.002 ETH unsellable).
    """
    plugin = _FakeBrokerBybit()
    market = _instrument(qty_step_str='0.00001', qty_step=0.00001,
                         min_order_qty=0.00001, min_order_amt=5.0)
    port = spot_port_for(plugin, market)
    plugin._last_price = 4000.0
    assert port.position_dust_threshold == Decimal('0.00125')
    # Before a price: the quantity-grid legs, never more.
    plugin._last_price = None
    assert port.position_dust_threshold == Decimal('0.00001')


def __test_bybit_least_tradable_qty_per_category__():
    """The least quantity one order can trade, in the base units the book holds.

    Inverse: one whole USD contract at the fill price (bybit-inverse c340
    left 1.4e-6 BTC on a leg, under a hundredth of a contract at ~100k).
    Linear: the quantity grid. Spot: the least sellable quantity.
    """
    inverse = _inverse_plugin()
    assert inverse.least_tradable_qty(100_000.0) == pytest.approx(1e-5)
    assert inverse.least_tradable_qty(0.0) == 0.0
    linear = _linear_plugin()
    assert linear.least_tradable_qty(100_000.0) == pytest.approx(0.001)

    spot = _FakeBrokerBybit()
    spot._market = _instrument(qty_step_str='0.00001', qty_step=0.00001,
                               min_order_qty=0.00001, min_order_amt=5.0)
    assert spot.least_tradable_qty(4000.0) == 0.0, "no inventory port yet"
    spot._spot_port = spot_port_for(spot, spot._market)
    spot._last_price = 4000.0
    assert spot.least_tradable_qty(4000.0) == pytest.approx(0.00125)

    spot._market = None
    assert spot.least_tradable_qty(4000.0) == 0.0


def __test_bybit_spot_fee_residue_below_the_least_sellable_reports_flat__(tmp_path):
    from pynecore.core.broker.spot_inventory import SpotInventoryManager

    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None and market.min_order_amt == 5.0
    plugin._broker_started = True
    store = BrokerStore(tmp_path / "spot_dust.sqlite", plugin_name=plugin.plugin_name)
    plugin.store_ctx = store.open_run(RunIdentity(
        strategy_id="spot_dust", symbol="BTCUSDT", timeframe="1", account_id="acct-spot",
    ), script_source="// spot dust")
    port = spot_port_for(plugin, market)
    manager = SpotInventoryManager(
        plugin.store_ctx, port, account_id="acct-spot", symbol="BTCUSDT",
        request_quarantine=lambda *_args, **_kw: None,
    )
    manager._started = True
    plugin._spot_manager = manager
    plugin._spot_port = port
    plugin._last_price = 64000.0
    plugin._record_identity('coid-buy', pine_id='L', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)
    plugin._translate_executions({'topic': 'execution', 'data': [{
        'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
        'execId': 'd-buy', 'orderId': '901', 'orderLinkId': 'coid-buy',
        'side': 'Buy', 'execQty': '0.001', 'execPrice': '64000',
        'execFee': '0.000001', 'feeCurrency': 'BTC', 'execTime': '1752600000000',
    }]}, market)
    position = asyncio.run(plugin.get_position('BTCUSDT'))
    assert position is not None and position.size == pytest.approx(0.000999)
    # The close is grid-quantized below the fee-netted holding: 5e-06 stays,
    # five grid steps, but far below the 5-USDT minimum notional.
    plugin._record_identity('coid-sell', pine_id=None, from_entry='L',
                            leg_type=LegType.CLOSE, qty=0.000994)
    plugin._translate_executions({'topic': 'execution', 'data': [{
        'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
        'execId': 'd-sell', 'orderId': '902', 'orderLinkId': 'coid-sell',
        'side': 'Sell', 'execQty': '0.000994', 'execPrice': '64000',
        'execFee': '0.06', 'feeCurrency': 'USDT', 'execTime': '1752600000500',
    }]}, market)
    assert manager.fold.net_base == Decimal('0.000005')
    assert asyncio.run(plugin.get_position('BTCUSDT')) is None
    assert Decimal('0.000005') < port.position_dust_threshold
    store.close()


def __test_bybit_spot_port_execution_mapping__():
    """Inventory port: canonical deltas, fee inference and attribution"""
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None
    port = spot_port_for(plugin, market)
    plugin._record_identity('coid-b', pine_id='L', from_entry=None,
                            leg_type=LegType.ENTRY, qty=1.0)
    plugin._record_identity('coid-s', pine_id=None, from_entry='L',
                            leg_type=LegType.CLOSE, qty=1.0)

    # Buy with base-coin fee: fee reduces the received base.
    buy = port.to_execution({
        'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': 'x-1',
        'orderId': '501', 'orderLinkId': 'coid-b', 'side': 'Buy',
        'execQty': '0.002', 'execPrice': '100000', 'execValue': '200',
        'execFee': '0.000002', 'feeCurrency': 'BTC', 'execTime': '1752600000000',
    })
    assert buy is not None
    assert buy.base_delta == Decimal('0.001998')
    assert buy.quote_delta == Decimal('-200')
    assert buy.client_order_id == 'coid-b'

    # Sell without feeCurrency: the quote-fee default is inferred.
    sell = port.to_execution({
        'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': 'x-2',
        'orderId': '502', 'orderLinkId': 'coid-s', 'side': 'Sell',
        'execQty': '0.002', 'execPrice': '101000', 'execValue': '202',
        'execFee': '0.202', 'execTime': '1752600001000',
    })
    assert sell is not None
    assert sell.base_delta == Decimal('-0.002')
    assert sell.quote_delta == Decimal('201.798')
    assert sell.fee_currency == 'USDT'

    # An unattributable fill stays out of the ledger.
    assert port.to_execution({
        'symbol': 'BTCUSDT', 'execType': 'Trade', 'execId': 'x-3',
        'orderId': '503', 'orderLinkId': '', 'side': 'Buy',
        'execQty': '1', 'execPrice': '100000', 'execTime': '1',
    }) is None

    # First startup: empty batch anchored at the venue's current clock.
    batch = asyncio.run(port.fetch_executions(None))
    assert batch.executions == ()
    assert batch.next_cursor is not None
    assert not batch.has_more


def __test_bybit_spot_base_fee_close_never_quarantines__(tmp_path):
    """A base-coin buy fee must not turn a legitimate close into a
    ``spot_ledger_negative_inventory`` quarantine.

    Bybit charges the spot buy-side fee in the BASE coin, so the ledger
    books the NET base received (``0.001 - fee``) and ``get_position``
    synthesizes that net inventory. The engine-facing ``fill_qty`` must be
    the SAME net amount — otherwise a full ``strategy.close`` sizes itself
    from a gross position the ledger never held and oversells it, driving
    the fold negative into a quarantine. This walks the exact reported
    round trip (buy 0.001 with a base fee, then close) through the real
    inventory manager and asserts the ledger returns exactly flat with no
    quarantine.
    """
    from pynecore.core.broker.spot_inventory import SpotInventoryManager

    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None and market.category == 'spot'

    store = BrokerStore(tmp_path / "spot_rt.sqlite", plugin_name=plugin.plugin_name)
    identity = RunIdentity(
        strategy_id="spot_rt", symbol="BTCUSDT", timeframe="1",
        account_id="acct-spot",
    )
    plugin.store_ctx = store.open_run(identity, script_source="// spot rt")

    port = spot_port_for(plugin, market)
    quarantine_calls: list = []
    manager = SpotInventoryManager(
        plugin.store_ctx, port,
        account_id="acct-spot", symbol="BTCUSDT",
        request_quarantine=lambda msg, ctx, **_kw: quarantine_calls.append((msg, ctx)),
    )
    # The adoption watermark is irrelevant to this fill-path regression;
    # skip the full startup handshake and drive the live path directly.
    manager._started = True
    plugin._spot_manager = manager
    plugin._spot_port = port

    # Entry: buy 0.001 BTC, fee 0.000001 BTC (charged in the BASE coin).
    plugin._record_identity('coid-buy', pine_id='L', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)
    buy_events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
            'execId': 'rt-buy', 'orderId': '901', 'orderLinkId': 'coid-buy',
            'side': 'Buy', 'execQty': '0.001', 'execPrice': '64345.6',
            'execFee': '0.000001', 'feeCurrency': 'BTC',
            'execTime': '1752600000000',
        }],
    }, market)
    assert len(buy_events) == 1
    # Ledger and engine agree on the NET base received (0.001 - fee).
    assert manager.fold.net_base == Decimal('0.000999')
    assert buy_events[0].fill_qty == pytest.approx(0.000999)
    assert not quarantine_calls

    # Close: the engine sizes it from the net position, so it sells exactly
    # the 0.000999 the ledger holds (sell fee charged in the quote coin).
    plugin._record_identity('coid-sell', pine_id=None, from_entry='L',
                            leg_type=LegType.CLOSE, qty=0.000999)
    sell_events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
            'execId': 'rt-sell', 'orderId': '902', 'orderLinkId': 'coid-sell',
            'side': 'Sell', 'execQty': '0.000999', 'execPrice': '64341.2',
            'execFee': '0.0643', 'feeCurrency': 'USDT',
            'execTime': '1752600000500',
        }],
    }, market)
    assert len(sell_events) == 1
    assert sell_events[0].fill_qty == pytest.approx(0.000999)
    # The round trip is exactly flat: no oversell, no negative inventory.
    assert manager.fold.net_base == Decimal('0')
    assert manager.fold.violation is None
    assert not manager.quarantined
    assert not quarantine_calls
    store.close()


def __test_bybit_spot_fill_whose_booking_failed_is_booked_on_retry__(tmp_path, monkeypatch):
    """A spot fill the inventory ledger committed is booked once its booking lands.

    The ledger commits the fill as delivered before the order booking runs
    and dedups every later copy; a failed booking keeps the execution
    pending, and the retry (or a replayed copy) books it and emits its event
    exactly once.
    """
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None and market.category == 'spot'
    store = BrokerStore(tmp_path / "spot_retry.sqlite", plugin_name=plugin.plugin_name)
    plugin.store_ctx = store.open_run(RunIdentity(
        strategy_id="spot_retry", symbol="BTCUSDT", timeframe="1", account_id="acct-spot",
    ), script_source="// spot retry")
    port = spot_port_for(plugin, market)
    manager = SpotInventoryManager(
        plugin.store_ctx, port, account_id="acct-spot", symbol="BTCUSDT",
        request_quarantine=lambda *_args, **_kw: None,
    )
    manager._started = True
    plugin._spot_manager = manager
    plugin._spot_port = port
    plugin._record_identity('coid-buy', pine_id='L', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)
    frame = {'topic': 'execution', 'data': [{
        'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
        'execId': 'r-buy', 'orderId': '901', 'orderLinkId': 'coid-buy',
        'side': 'Buy', 'execQty': '0.001', 'execPrice': '64000',
        'execFee': '0.000001', 'feeCurrency': 'BTC', 'execTime': '1752600000000',
    }]}

    def failing_booking(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    with monkeypatch.context() as patch:
        patch.setattr(plugin, '_book_own_execution', failing_booking)
        with pytest.raises(sqlite3.OperationalError):
            plugin._translate_executions(frame, market)
    assert manager.fold.net_base == Decimal('0.000999')
    assert 'r-buy' not in plugin._seen_exec_ids
    assert list(plugin._spot_bookings_pending) == ['r-buy']
    events = plugin._retry_spot_bookings(market)
    assert [e.fill_id for e in events] == ['r-buy']
    assert events[0].fill_qty == pytest.approx(0.000999)
    assert plugin._spot_bookings_pending == {}
    assert plugin._translate_executions(frame, market) == []
    assert plugin._retry_spot_bookings(market) == []
    assert manager.fold.net_base == Decimal('0.000999')
    store.close()


def __test_bybit_spot_fill_whose_fold_refresh_failed_is_booked_on_retry__(
        tmp_path, monkeypatch):
    """A spot fill the inventory ledger committed before its fold refresh raised is booked once.

    The ledger commits the fill as delivered and then refreshes its fold;
    when the refresh raises, the execution is already owed its booking, so
    the retry books it although the ledger reports the copy as a replay.
    """
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None and market.category == 'spot'
    store = BrokerStore(tmp_path / "spot_refresh.sqlite", plugin_name=plugin.plugin_name)
    plugin.store_ctx = store.open_run(RunIdentity(
        strategy_id="spot_refresh", symbol="BTCUSDT", timeframe="1", account_id="acct-spot",
    ), script_source="// spot refresh")
    port = spot_port_for(plugin, market)
    manager = SpotInventoryManager(
        plugin.store_ctx, port, account_id="acct-spot", symbol="BTCUSDT",
        request_quarantine=lambda *_args, **_kw: None,
    )
    manager._started = True
    plugin._spot_manager = manager
    plugin._spot_port = port
    plugin._record_identity('coid-buy', pine_id='L', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)
    frame = {'topic': 'execution', 'data': [{
        'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
        'execId': 'r-buy', 'orderId': '901', 'orderLinkId': 'coid-buy',
        'side': 'Buy', 'execQty': '0.001', 'execPrice': '64000',
        'execFee': '0.000001', 'feeCurrency': 'BTC', 'execTime': '1752600000000',
    }]}

    def failing_refresh(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    with monkeypatch.context() as patch:
        patch.setattr(manager, '_refresh_fold', failing_refresh)
        with pytest.raises(sqlite3.OperationalError):
            plugin._translate_executions(frame, market)
    assert 'r-buy' not in plugin._seen_exec_ids
    assert list(plugin._spot_bookings_pending) == ['r-buy']
    events = plugin._retry_spot_bookings(market)
    assert [e.fill_id for e in events] == ['r-buy']
    assert events[0].fill_qty == pytest.approx(0.000999)
    assert plugin._spot_bookings_pending == {}
    assert plugin._translate_executions(frame, market) == []
    assert plugin._retry_spot_bookings(market) == []
    store.close()


def __test_bybit_delivered_spot_fill_whose_dedup_check_failed_is_not_booked_again__(
        tmp_path, monkeypatch):
    """A fill the ledger held before a failing inventory entry is not owed a booking.

    The execution was booked and delivered; with the in-memory de-dup
    frontier empty (a fresh process sees the same copy), the inventory
    entry raises before it decides the copy is a replay. Neither the retry
    nor a later copy books it a second time.
    """
    plugin = _FakeBrokerBybit()
    plugin._account_id = "acct-spot"
    market = plugin._market
    assert market is not None and market.category == 'spot'
    store = BrokerStore(tmp_path / "spot_dedup.sqlite", plugin_name=plugin.plugin_name)
    plugin.store_ctx = store.open_run(RunIdentity(
        strategy_id="spot_dedup", symbol="BTCUSDT", timeframe="1", account_id="acct-spot",
    ), script_source="// spot dedup")
    port = spot_port_for(plugin, market)
    manager = SpotInventoryManager(
        plugin.store_ctx, port, account_id="acct-spot", symbol="BTCUSDT",
        request_quarantine=lambda *_args, **_kw: None,
    )
    manager._started = True
    plugin._spot_manager = manager
    plugin._spot_port = port
    plugin._record_identity('coid-buy', pine_id='L', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)
    frame = {'topic': 'execution', 'data': [{
        'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
        'execId': 'd-buy', 'orderId': '901', 'orderLinkId': 'coid-buy',
        'side': 'Buy', 'execQty': '0.001', 'execPrice': '64000',
        'execFee': '0.000001', 'feeCurrency': 'BTC', 'execTime': '1752600000000',
    }]}
    assert [e.fill_id for e in plugin._translate_executions(frame, market)] == ['d-buy']
    booked_cum = dict(plugin._filled_cum)
    plugin._seen_exec_ids.clear()

    def failing_entry(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    with monkeypatch.context() as patch:
        patch.setattr(manager, '_record_execution', failing_entry)
        with pytest.raises(sqlite3.OperationalError):
            plugin._translate_executions(frame, market)
    assert plugin._spot_bookings_pending == {}
    assert plugin._retry_spot_bookings(market) == []
    assert plugin._translate_executions(frame, market) == []
    assert plugin._filled_cum == booked_cum
    assert manager.fold.net_base == Decimal('0.000999')
    store.close()


def _linear_plugin(responses=None, *, started=True) -> '_FakeBrokerBybit':
    """Fake plugin pinned to the linear perpetual.

    ``started=True`` skips the position-mode detection REST call so
    body-shape tests need no canned position rows.
    """
    plugin = _FakeBrokerBybit(responses=responses)
    plugin._market = _linear_instrument()
    if started:
        plugin._broker_started = True
        plugin._position_mode = POSITION_MODE_ONE_WAY
    return plugin


def _inverse_instrument(**overrides) -> InstrumentInfo:
    """Build the inverse BTCUSD perpetual for broker tests."""
    values = dict(
        category='inverse',
        symbol='BTCUSD',
        base_coin='BTC',
        quote_coin='USD',
        settle_coin='BTC',
        status='Trading',
        tick_size_str='0.10',
        tick_size=0.1,
        qty_step_str='1',
        qty_step=1.0,
        min_order_qty=1.0,
        min_order_amt=0.0,
        min_notional=5.0,
        max_limit_order_qty=25_000_000.0,
        max_market_order_qty=5_000_000.0,
        contract_type='InversePerpetual',
        delivery_time=None,
    )
    values.update(overrides)
    return InstrumentInfo(**values)


def _inverse_plugin(responses=None, *, started=True) -> '_FakeBrokerBybit':
    """Fake plugin pinned to the inverse BTCUSD perpetual (one-way)."""
    plugin = _FakeBrokerBybit(responses=responses)
    plugin._market = _inverse_instrument()
    if started:
        plugin._broker_started = True
        plugin._position_mode = POSITION_MODE_ONE_WAY
    return plugin


def __test_bybit_linear_capabilities_and_gate__():
    """Position-based capability profile on linear AND inverse"""
    plugin = _linear_plugin()
    caps = plugin.get_capabilities()
    assert caps.reduce_only is CapabilityLevel.NATIVE
    assert caps.fetch_position is CapabilityLevel.NATIVE
    assert caps.short_selling is CapabilityLevel.NATIVE
    assert caps.stop_order is CapabilityLevel.NATIVE
    assert caps.idempotency is CapabilityLevel.NATIVE
    # Trading-stop position attach: netting path + hedge emulation.
    assert caps.trailing_stop is CapabilityLevel.NATIVE
    assert caps.tp_sl_bracket is CapabilityLevel.SOFTWARE
    assert caps.oca_cancel is CapabilityLevel.SOFTWARE

    # Inverse shares the position-based profile since M4.
    plugin = _inverse_plugin()
    caps = plugin.get_capabilities()
    assert caps.reduce_only is CapabilityLevel.NATIVE
    assert caps.fetch_position is CapabilityLevel.NATIVE
    assert caps.short_selling is CapabilityLevel.NATIVE


def __test_bybit_position_mode_detection__():
    """positionIdx row pattern -> mode; hedge opts into the PositionPort"""
    # One-way: the symbol query serves a single positionIdx=0 row.
    plugin = _linear_plugin(
        responses=[{'list': [_position_row()]}], started=False,
    )
    asyncio.run(plugin._ensure_broker_started())
    assert plugin._position_mode == POSITION_MODE_ONE_WAY
    assert plugin.position_port is None

    # Hedge: two aggregate legs (positionIdx 1 and 2), zero size included.
    plugin = _linear_plugin(
        responses=[{'list': [_position_row(positionIdx=1),
                             _position_row(positionIdx=2)]}],
        started=False,
    )
    asyncio.run(plugin._ensure_broker_started())
    assert plugin._position_mode == POSITION_MODE_HEDGE
    assert plugin.position_port is plugin


def __test_bybit_linear_entry_bodies__():
    """Linear entries: no spot-isms, trigger orders, hedge positionIdx"""
    # MARKET: no isLeverage / marketUnit (derivative qty is base contracts).
    plugin = _linear_plugin(responses=[{'orderId': '601'}])
    orders = asyncio.run(plugin.execute_entry(_entry_envelope(qty=0.002)))
    _, _, body = plugin.calls[-1]
    assert body['category'] == 'linear'
    assert 'isLeverage' not in body
    assert 'marketUnit' not in body
    assert 'positionIdx' not in body
    assert body['qty'] == '0.002'
    assert orders[0].id == '601'

    # STOP entry: plain trigger order, direction follows the side.
    plugin = _linear_plugin(responses=[{'orderId': '602'}])
    asyncio.run(plugin.execute_entry(_entry_envelope(
        qty=0.002, order_type=OrderType.STOP, stop=120000.0,
    )))
    _, _, body = plugin.calls[-1]
    assert 'orderFilter' not in body
    assert body['triggerPrice'] == '120000'
    assert body['triggerDirection'] == 1  # buy stop triggers on a rise

    plugin = _linear_plugin(responses=[{'orderId': '603'}])
    asyncio.run(plugin.execute_entry(_entry_envelope(
        qty=0.002, side='sell', order_type=OrderType.STOP, stop=80000.0,
    )))
    _, _, body = plugin.calls[-1]
    assert body['triggerDirection'] == 2  # sell stop triggers on a fall

    # Hedge account: the entry stamps the intent side's leg index.
    plugin = _linear_plugin(responses=[{'orderId': '604'}])
    plugin._position_mode = POSITION_MODE_HEDGE
    asyncio.run(plugin.execute_entry(_entry_envelope(qty=0.002)))
    assert plugin.calls[-1][2]['positionIdx'] == 1
    plugin._responses = [{'orderId': '605'}]
    asyncio.run(plugin.execute_entry(_entry_envelope(qty=0.002, side='sell')))
    assert plugin.calls[-1][2]['positionIdx'] == 2

    # The linear base-denominated minimum skips loudly.
    plugin = _linear_plugin()
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(qty=0.0004)))
    assert exc.value.reason == 'below_min_size'


def __test_bybit_linear_exit_close_reduce_only__():
    """Linear bracket legs and closes carry the native reduceOnly flag"""
    plugin = _linear_plugin(responses=[{'orderId': '611'}, {'orderId': '612'}])
    legs = asyncio.run(plugin.execute_exit(DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP/SL', from_entry='Long', symbol='BTCUSDT', side='sell',
            qty=0.002, tp_price=110000.0, sl_price=90000.0,
        ),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    assert len(legs) == 2
    _, _, tp_body = plugin.calls[0]
    _, _, sl_body = plugin.calls[1]
    assert tp_body['reduceOnly'] is True
    assert 'isLeverage' not in tp_body
    assert sl_body['reduceOnly'] is True
    assert 'orderFilter' not in sl_body
    assert sl_body['triggerDirection'] == 2  # sell SL triggers on a fall
    assert sl_body['triggerPrice'] == '90000'

    plugin = _linear_plugin(responses=[{'orderId': '613'}])
    order = asyncio.run(plugin.execute_close(DispatchEnvelope(
        intent=CloseIntent(pine_id='Long', symbol='BTCUSDT', side='sell',
                           qty=0.002),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, body = plugin.calls[-1]
    assert body['reduceOnly'] is True
    assert 'marketUnit' not in body
    assert order.reduce_only is True


def __test_bybit_linear_get_position__():
    """Venue position read: zero-size row is flat, live row maps fully"""
    plugin = _linear_plugin(responses=[{'list': [_position_row()]}])
    assert asyncio.run(plugin.get_position('BTCUSDT')) is None

    plugin = _linear_plugin(responses=[{'list': [_position_row(
        size='0.002', side='Sell', avgPrice='100000', unrealisedPnl='-1.5',
        liqPrice='198000', leverage='10', tradeMode=1,
        createdTime='1752600000000',
    )]}])
    position = asyncio.run(plugin.get_position('BTCUSDT'))
    assert position is not None
    assert position.side == 'short'
    assert position.size == 0.002
    assert position.entry_price == 100000.0
    assert position.unrealized_pnl == -1.5
    assert position.liquidation_price == 198000.0
    assert position.margin_mode == 'isolated'

    # Hedge mode: the raw legs are netted through the core emulator.
    plugin = _linear_plugin(responses=[{'list': [
        _position_row(positionIdx=1, size='0.003', side='Buy',
                      avgPrice='100000', createdTime='1752600000000'),
        _position_row(positionIdx=2, size='0.001', side='Sell',
                      avgPrice='101000', createdTime='1752600060000'),
    ]}])
    plugin._position_mode = POSITION_MODE_HEDGE
    position = asyncio.run(plugin.get_position('BTCUSDT'))
    assert position is not None
    assert position.side == 'long'
    assert position.size == pytest.approx(0.002)


def __test_bybit_position_port_primitives__():
    """PositionPort: leg parse/order, quantizer, close_leg, trading-stop"""
    plugin = _linear_plugin(responses=[{'list': [
        _position_row(positionIdx=2, size='0.001', side='Sell',
                      avgPrice='101000', createdTime='1752600060000'),
        _position_row(positionIdx=1, size='0.003', side='Buy',
                      avgPrice='100000', createdTime='1752600000000'),
        _position_row(positionIdx=0, size='0'),
    ]}])
    legs = asyncio.run(plugin.fetch_raw_positions('BTCUSDT'))
    assert [leg.leg_id for leg in legs] == ['1', '2']  # oldest first
    assert legs[0].side == 'buy' and legs[0].qty == 0.003
    assert legs[1].side == 'sell' and legs[1].entry_price == 101000.0

    quantizer = asyncio.run(plugin.get_volume_quantizer('BTCUSDT'))
    assert quantizer(0.0025) == 2  # 2 whole 0.001 steps, floored

    # close_leg: reduce-only market order against the leg's index. The
    # emulator composes the coid as ``{parent}:{leg_id}`` — the colon is
    # outside Bybit's orderLinkId charset and must map to an underscore
    # on the wire (identity keyed by the same mapped id).
    plugin = _linear_plugin(responses=[{'orderId': '701'}])
    asyncio.run(plugin.close_leg(
        'BTCUSDT', '1', 2, 't3st-0a1b2c3d-0sgls2iio-c0:1',
    ))
    endpoint, _, body = plugin.calls[-1]
    assert endpoint == '/v5/order/create'
    assert body['side'] == 'Sell'  # closing the Buy leg
    assert body['qty'] == '0.002'
    assert body['reduceOnly'] is True
    assert body['positionIdx'] == 1
    assert body['orderLinkId'] == 't3st-0a1b2c3d-0sgls2iio-c0_1'
    assert plugin._order_identity['t3st-0a1b2c3d-0sgls2iio-c0_1'] == \
           (None, None, LegType.CLOSE)

    # amend_bracket: trading-stop attach; all-None clears with "0"s.
    plugin = _linear_plugin(responses=[{}])
    asyncio.run(plugin.amend_bracket(
        'BTCUSDT', '2', side='buy', tp_price=90000.04, sl_price=110000.0,
        trail_offset=None, qty=0.01, coid='coid-bracket',
    ))
    endpoint, _, body = plugin.calls[-1]
    assert endpoint == '/v5/position/trading-stop'
    assert body['positionIdx'] == 2
    assert body['tpslMode'] == 'Full'
    assert body['takeProfit'] == '90000'
    assert body['stopLoss'] == '110000'
    assert body['trailingStop'] == '0'

    # Measured benign rejects: zero position (10001 + message) and
    # "not modified" (34040) are no-ops; a real reject propagates.
    plugin = _linear_plugin(responses=[
        BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001),
    ])
    asyncio.run(plugin.amend_bracket(
        'BTCUSDT', '1', side='sell', tp_price=None, sl_price=None,
        trail_offset=None, qty=0.01, coid='c1',
    ))
    plugin._responses = [BybitAPIError("not modified", ret_code=34040)]
    asyncio.run(plugin.amend_bracket(
        'BTCUSDT', '1', side='sell', tp_price=None, sl_price=None,
        trail_offset=None, qty=0.01, coid='c2',
    ))
    plugin._responses = [BybitAPIError("bad params", ret_code=10001)]
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(plugin.amend_bracket(
            'BTCUSDT', '1', side='sell', tp_price=90000.0, sl_price=None,
            trail_offset=None, qty=0.01, coid='c3',
        ))


def __test_bybit_trading_stop_write_failure_is_disposition_unknown__():
    """A trading-stop write without a venue verdict is disposition-unknown, clear or attach."""
    # Live crash, bybit c270 2026-10-14: a strategy cancel cleared a leg's
    # bracket during a venue 503 and the rejection ended the run. The
    # emulator retries a clear only on disposition-unknown. An attach is no
    # different: the request may still take effect, and reported as a reject
    # it would let a newer write go out that the late one then replaces.
    for failure in (BybitConnectionError("HTTP 503"),
                    BybitAPIError("server timeout", ret_code=10016)):
        plugin = _linear_plugin(responses=[failure])
        with pytest.raises(OrderDispositionUnknownError) as raised:
            asyncio.run(plugin.amend_bracket(
                'BTCUSDT', '2', side='buy', tp_price=None, sl_price=None,
                trail_offset=None, qty=0.01, coid='coid-clear',
            ))
        assert raised.value.client_order_id == 'coid-clear'

        plugin = _linear_plugin(responses=[failure])
        with pytest.raises(OrderDispositionUnknownError) as raised:
            asyncio.run(plugin.amend_bracket(
                'BTCUSDT', '2', side='buy', tp_price=90000.0, sl_price=None,
                trail_offset=None, qty=0.01, coid='coid-attach',
            ))
        assert raised.value.client_order_id == 'coid-attach'



def __test_bybit_position_port_read_failure_is_connection_error__():
    """A failed hedge-leg read parks the dispatch for a retry"""
    # Live halt, bybit c370 2026-11-05: a hedge-mode exit modify runs the core
    # bracket fan-out inside the engine's dispatch bridge, whose first step is
    # this read; a raw transport fault escaping it halted the run.
    for response in (BybitConnectionError(
            "Bybit HTTP transport error on /v5/position/list: Server "
            "disconnected without sending a response"),
            {'list': [_position_row(positionIdx=1, size='0.003', side='Buy',
                                    avgPrice='100000', createdTime='soon')]}):
        plugin = _linear_plugin(responses=[response])
        with pytest.raises(ExchangeConnectionError) as raised:
            asyncio.run(plugin.fetch_raw_positions('BTCUSDT'))
        assert isinstance(raised.value.__cause__, BybitError)

    # A credential reject keeps its own class (fails loud, no park loop).
    plugin = _linear_plugin(responses=[
        BybitAPIError("API key is invalid", ret_code=10003),
    ])
    with pytest.raises(AuthenticationError):
        asyncio.run(plugin.fetch_raw_positions('BTCUSDT'))

def __test_bybit_linear_event_filters_and_flat_sweep__():
    """Category/execType filters and the position-cache flat sweep"""
    plugin = _linear_plugin()
    market = plugin._market
    assert market is not None
    plugin._record_identity('coid-lin', pine_id='Long', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.002)

    # A spot fill of the same symbol name must not be attributed.
    assert plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'spot', 'symbol': 'BTCUSDT', 'execType': 'Trade',
            'execId': 'lx-1', 'orderId': '801', 'orderLinkId': 'coid-lin',
            'side': 'Buy', 'execQty': '0.002', 'execPrice': '100000',
            'execTime': '1752600000000',
        }],
    }, market) == []

    # Funding rows carry no order fill -> skipped.
    assert plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'linear', 'symbol': 'BTCUSDT', 'execType': 'Funding',
            'execId': 'lx-2', 'orderId': '', 'orderLinkId': '',
            'side': 'Buy', 'execQty': '0.002', 'execPrice': '100000',
            'execTime': '1752600000000',
        }],
    }, market) == []

    # A real linear fill translates; the fee currency is the settle coin.
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'linear', 'symbol': 'BTCUSDT', 'execType': 'Trade',
            'execId': 'lx-3', 'orderId': '801', 'orderLinkId': 'coid-lin',
            'side': 'Buy', 'execQty': '0.002', 'execPrice': '100000',
            'execFee': '0.11', 'execTime': '1752600000000',
        }],
    }, market)
    assert len(events) == 1
    assert events[0].event_type == 'filled'
    assert events[0].fee_currency == 'USDT'

    # Flat sweep gating: unknown -> not flat; sized -> not flat; zero -> flat.
    assert plugin._deriv_is_flat() is False
    plugin._ingest_position_frame({
        'topic': 'position',
        'data': [{'category': 'linear', 'symbol': 'BTCUSDT',
                  'positionIdx': 0, 'size': '0.002', 'side': 'Buy'}],
    }, market)
    assert plugin._deriv_is_flat() is False
    plugin._ingest_position_frame({
        'topic': 'position',
        'data': [{'category': 'linear', 'symbol': 'BTCUSDT',
                  'positionIdx': 0, 'size': '0', 'side': ''}],
    }, market)
    assert plugin._deriv_is_flat() is True


def __test_bybit_inverse_conversions__():
    """base<->contract helpers: floor to whole contracts, exact inverse"""
    assert base_to_contracts(0.1, 100000, '1') == Decimal('100000') * Decimal('0.1')
    assert base_to_contracts(0.0015, Decimal('100000'), '1') == Decimal('150')
    # Flooring onto the contract grid.
    assert base_to_contracts(0.0000151, 100000, '1') == Decimal('1')
    assert base_to_contracts(0.0000099, 100000, '1') == Decimal('0')
    assert contracts_to_base(150, 100000) == pytest.approx(0.0015)
    assert contracts_to_base(Decimal('100'), Decimal('50000')) == pytest.approx(0.002)


def __test_bybit_inverse_entry_dispatch__():
    """Inverse entries convert base->contracts at the order's anchor"""
    # MARKET entry anchors at the last trade price.
    plugin = _inverse_plugin(responses=[{'orderId': '901'}])
    plugin._last_price = 100000.0
    orders = asyncio.run(plugin.execute_entry(_entry_envelope(
        symbol='BTCUSD', qty=0.0015,
    )))
    _, _, body = plugin.calls[-1]
    assert body['category'] == 'inverse'
    assert body['qty'] == '150'  # 0.0015 BTC * 100000 USD -> 150 contracts
    assert 'marketUnit' not in body and 'isLeverage' not in body
    # The core-facing order reports base units, exactly round-tripped.
    assert orders[0].qty == pytest.approx(0.0015)
    coid = body['orderLinkId']
    assert plugin._dispatch_qty[coid] == 150.0  # wire domain
    assert float(plugin._wire_anchor[coid]) == 100000.0

    # LIMIT entry anchors at its own (tick-snapped) limit price.
    plugin = _inverse_plugin(responses=[{'orderId': '902'}])
    asyncio.run(plugin.execute_entry(_entry_envelope(
        symbol='BTCUSD', qty=0.001, order_type=OrderType.LIMIT, limit=90000.0,
    )))
    _, _, body = plugin.calls[-1]
    assert body['orderType'] == 'Limit'
    assert body['qty'] == '90'
    assert body['price'] == '90000'

    # With no stream price yet a MARKET entry pulls one ticker read.
    plugin = _inverse_plugin(responses=[
        {'list': [{'lastPrice': '50000'}]}, {'orderId': '903'},
    ])
    asyncio.run(plugin.execute_entry(_entry_envelope(symbol='BTCUSD', qty=0.001)))
    endpoint, params, _ = plugin.calls[0]
    assert endpoint == '/v5/market/tickers'
    _, _, body = plugin.calls[-1]
    assert body['qty'] == '50'

    # Below one whole contract -> loud skip, no order sent.
    plugin = _inverse_plugin()
    plugin._last_price = 100000.0
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(
            symbol='BTCUSD', qty=0.0000099,
        )))
    assert exc.value.reason == 'below_min_size'
    assert not plugin.calls

    # Below the 5-USD (== 5-contract) minimum notional -> loud skip.
    plugin = _inverse_plugin()
    plugin._last_price = 100000.0
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(plugin.execute_entry(_entry_envelope(
            symbol='BTCUSD', qty=0.00004,
        )))
    assert exc.value.reason == 'below_min_notional'
    assert not plugin.calls


def __test_bybit_inverse_reduce_and_mirror__():
    """Reduce paths convert through the mirror anchor; full close snaps"""
    # Mirror the post-reversal drift scenario: the venue holds 10200
    # contracts while the core's fill-ledger base is exactly 0.1 — a
    # last-price conversion would leave 100 contracts of residue.
    plugin = _inverse_plugin(responses=[{'orderId': '911'}])
    plugin._last_price = 101000.0
    plugin._inverse_net_contracts = -10200.0
    plugin._inverse_net_base = -0.1
    order = asyncio.run(plugin.execute_close(DispatchEnvelope(
        intent=CloseIntent(pine_id='Short', symbol='BTCUSD', side='buy',
                           qty=0.1),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, body = plugin.calls[-1]
    assert body['qty'] == '10200'  # the venue's exact contract count
    assert body['reduceOnly'] is True
    assert order.qty == pytest.approx(0.1)

    # A partial close maps proportionally through the same anchor.
    plugin = _inverse_plugin(responses=[{'orderId': '912'}])
    plugin._inverse_net_contracts = 10200.0
    plugin._inverse_net_base = 0.1
    asyncio.run(plugin.execute_close(DispatchEnvelope(
        intent=CloseIntent(pine_id='Long', symbol='BTCUSD', side='sell',
                           qty=0.05),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, body = plugin.calls[-1]
    assert body['qty'] == '5100'

    # Exit bracket legs share the reduce-side conversion.
    plugin = _inverse_plugin(responses=[{'orderId': '913'}, {'orderId': '914'}])
    plugin._inverse_net_contracts = 150.0
    plugin._inverse_net_base = 0.0015
    legs = asyncio.run(plugin.execute_exit(DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP/SL', from_entry='Long', symbol='BTCUSD', side='sell',
            qty=0.0015, tp_price=110000.0, sl_price=90000.0,
        ),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, tp_body = plugin.calls[0]
    _, _, sl_body = plugin.calls[1]
    assert tp_body['qty'] == '150' and sl_body['qty'] == '150'
    assert tp_body['reduceOnly'] is True
    assert legs[0].qty == pytest.approx(0.0015)


def __test_bybit_inverse_reduce_rounds_to_the_nearest_contract__():
    """A base slice of a floored entry rounds to its true contract share.

    Replays the 2026-08-21 incident shape: a 0.004-base entry floored to
    305 contracts makes each 0.002 slice worth 152.91 contracts — flooring
    the slices (152+152) stranded 1 contract on the venue forever.
    """
    plugin = _inverse_plugin(responses=[{'orderId': '931'}])
    plugin._inverse_net_contracts = 305.0
    plugin._inverse_net_base = 0.003989264301185531
    asyncio.run(plugin.execute_close(DispatchEnvelope(
        intent=CloseIntent(pine_id='Long', symbol='BTCUSD', side='sell',
                           qty=0.002),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, body = plugin.calls[-1]
    assert body['qty'] == '153'
    assert body['reduceOnly'] is True


def __test_bybit_inverse_subcontract_residue_still_closes__():
    """A residue worth a hair under one contract closes the last contract.

    The full-cover snap compares two independently accumulated float sums
    and can miss by more than its 1e-9 slack; the floored fallback then
    converted the residue to ZERO contracts and the close-then-open
    protocol livelocked on the skip (measured: 41 syncs, cycle 2).
    """
    plugin = _inverse_plugin(responses=[{'orderId': '932'}])
    net_b = 1.3079540983607156e-05
    plugin._inverse_net_contracts = 1.0
    plugin._inverse_net_base = net_b
    asyncio.run(plugin.execute_close(DispatchEnvelope(
        intent=CloseIntent(pine_id='Short', symbol='BTCUSD', side='sell',
                           qty=net_b * (1.0 - 1e-6)),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, body = plugin.calls[-1]
    assert body['qty'] == '1'


def __test_bybit_one_way_close_fill_nets_the_entry_rows__(tmp_path):
    """A one-way derivative close fill shrinks the consumed entry row.

    Previously hedge-only: a one-way cycle ending mid-position after
    partial closes read a book that still owned the closed exposure
    (measured: book 305 contracts vs venue 1 at the cycle-2 verdict).
    """
    plugin = _inverse_plugin()
    market = plugin._market
    assert market is not None
    _attach_store(plugin, tmp_path, "oneway-net")
    plugin.store_ctx.upsert_order(
        'coid-entry', symbol='BTCUSD', side='buy', qty=305.0,
        filled_qty=305.0, state='confirmed', pine_entry_id='L',
        extras={'kind': 'position', 'anchor': '76455.2'},
    )
    plugin._record_identity('coid-x1', pine_id=None, from_entry='L',
                            leg_type=LegType.CLOSE, qty=153.0)
    plugin._wire_anchor['coid-x1'] = Decimal('76455.2')
    plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'nx-1', 'orderId': '941', 'orderLinkId': 'coid-x1',
            'side': 'Sell', 'execQty': '153', 'execPrice': '76455.2',
            'execTime': '1752600000000',
        }],
    }, market)
    row = plugin.store_ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is None
    assert row.filled_qty == pytest.approx(152.0)

    plugin._record_identity('coid-x2', pine_id=None, from_entry='L',
                            leg_type=LegType.CLOSE, qty=152.0)
    plugin._wire_anchor['coid-x2'] = Decimal('76455.2')
    plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'nx-2', 'orderId': '942', 'orderLinkId': 'coid-x2',
            'side': 'Sell', 'execQty': '152', 'execPrice': '76455.2',
            'execTime': '1752600001000',
        }],
    }, market)
    row = plugin.store_ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is not None


def __test_bybit_close_the_venue_trimmed_is_complete_at_its_size__(tmp_path):
    """A reduce-only close the venue cut to the position is Filled, not partial.

    Measured live (bybit-inverse cycle 225): a 165-contract close met a
    164-contract position; Bybit booked the order as 164 and reported it
    Filled (``orderQty`` 164, ``leavesQty`` 0). Judged against the
    dispatched 165, the row stayed live and the cycle-end check read it as
    164 contracts the run still owned.
    """
    plugin = _inverse_plugin()
    market = plugin._market
    assert market is not None
    _attach_store(plugin, tmp_path, "trimmed-close")
    plugin.store_ctx.upsert_order(
        'coid-c1', symbol='BTCUSD', side='buy', qty=165.0, state='confirmed',
        from_entry='', intent_key='',
        extras={'kind': 'close', 'close_of_entry': '', 'anchor': '82766.2'},
    )
    plugin._record_identity('coid-c1', pine_id=None, from_entry='',
                            leg_type=LegType.CLOSE, qty=165.0)
    plugin._wire_anchor['coid-c1'] = Decimal('82766.2')
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'tc-1', 'orderId': '951', 'orderLinkId': 'coid-c1',
            'side': 'Buy', 'execQty': '164', 'execPrice': '82766.1',
            'orderQty': '164', 'leavesQty': '0', 'execTime': '1752600000000',
        }],
    }, market)
    assert [e.event_type for e in events] == ['filled']
    row = plugin.store_ctx.get_order('coid-c1')
    assert row is not None and row.closed_ts_ms is not None
    assert row.qty == 164.0

    # A slice of a trimmed order that keeps working stays partial.
    plugin.store_ctx.upsert_order(
        'coid-c2', symbol='BTCUSD', side='buy', qty=165.0, state='confirmed',
        from_entry='', intent_key='',
        extras={'kind': 'close', 'close_of_entry': '', 'anchor': '82766.2'},
    )
    plugin._record_identity('coid-c2', pine_id=None, from_entry='',
                            leg_type=LegType.CLOSE, qty=165.0)
    plugin._wire_anchor['coid-c2'] = Decimal('82766.2')
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'tc-2', 'orderId': '952', 'orderLinkId': 'coid-c2',
            'side': 'Buy', 'execQty': '100', 'execPrice': '82766.1',
            'orderQty': '164', 'leavesQty': '64', 'execTime': '1752600001000',
        }],
    }, market)
    assert [e.event_type for e in events] == ['partial']
    row = plugin.store_ctx.get_order('coid-c2')
    assert row is not None and row.closed_ts_ms is None
    assert row.qty == 164.0

    # A row without a usable order size keeps the dispatched one.
    assert events_module._venue_trimmed_qty({}, 165.0) is None
    assert events_module._venue_trimmed_qty({'orderQty': '0'}, 165.0) is None
    assert events_module._venue_trimmed_qty({'orderQty': '165'}, 165.0) is None


def __test_bybit_inverse_amend_anchor__():
    """In-place amends keep the dispatched anchor pinned per coid"""
    # Unfilled LIMIT amend: the price moves, the anchor does not — a
    # fill can race the amend request, so the coid's conversion rate
    # must never change while the order lives.
    plugin = _inverse_plugin(responses=[{'orderId': '931'}, {'orderId': '931'}])
    old = _entry_envelope(symbol='BTCUSD', qty=0.001,
                          order_type=OrderType.LIMIT, limit=100000.0)
    asyncio.run(plugin.execute_entry(old))
    _, _, body = plugin.calls[-1]
    coid = body['orderLinkId']
    assert body['qty'] == '100'
    new = _entry_envelope(symbol='BTCUSD', qty=0.001,
                          order_type=OrderType.LIMIT, limit=80000.0)
    asyncio.run(plugin.modify_entry(old, new))
    _, _, body = plugin.calls[-1]
    assert body['price'] == '80000'
    assert body['qty'] == '100'  # still the dispatched 100000 anchor
    assert float(plugin._wire_anchor[coid]) == 100000.0

    # Partially filled: the amended total converts at the original
    # 100000, not the amended 80000, so the already-reported slices and
    # the new total share one rate.
    plugin = _inverse_plugin(responses=[{'orderId': '941'}, {'orderId': '941'}])
    market = plugin._market
    assert market is not None
    asyncio.run(plugin.execute_entry(old))
    _, _, body = plugin.calls[-1]
    coid = body['orderLinkId']
    plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'ax-1', 'orderId': '941', 'orderLinkId': coid,
            'side': 'Buy', 'execQty': '50', 'execPrice': '100000',
            'execTime': '1752600000000',
        }],
    }, market)
    orders = asyncio.run(plugin.modify_entry(old, new))
    _, _, body = plugin.calls[-1]
    assert body['qty'] == '100'  # 0.001 * the pinned 100000 anchor
    assert float(plugin._wire_anchor[coid]) == 100000.0
    assert orders[0].qty == pytest.approx(0.001)

    # In-flight fill race: a slice lands while the amend request is on
    # the wire. The pinned anchor keeps the racing slice, the amended
    # total and the closing slice on one conversion rate.
    plugin = _inverse_plugin(responses=[{'orderId': '951'}, {'orderId': '951'}])
    market = plugin._market
    assert market is not None
    asyncio.run(plugin.execute_entry(old))
    _, _, body = plugin.calls[-1]
    coid = body['orderLinkId']
    real_call = plugin._call
    fired = []

    async def racing_call(endpoint, params=None, *, method='get',
                          body=None, auth=False):
        if endpoint == '/v5/order/amend' and not fired:
            fired.append(True)
            plugin._translate_executions({
                'topic': 'execution',
                'data': [{
                    'category': 'inverse', 'symbol': 'BTCUSD',
                    'execType': 'Trade', 'execId': 'rx-1', 'orderId': '951',
                    'orderLinkId': coid, 'side': 'Buy', 'execQty': '50',
                    'execPrice': '99000', 'execTime': '1752600000000',
                }],
            }, market)
        return await real_call(endpoint, params, method=method,
                               body=body, auth=auth)

    plugin._call = racing_call
    asyncio.run(plugin.modify_entry(old, new))
    _, _, body = plugin.calls[-1]
    assert body['qty'] == '100'  # pinned anchor, not the amended price
    assert float(plugin._wire_anchor[coid]) == 100000.0
    # The racing slice converted at the dispatched anchor...
    assert plugin._inverse_net_base == pytest.approx(50 / 100000)
    # ...and the closing slice completes the base total exactly.
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'rx-2', 'orderId': '951', 'orderLinkId': coid,
            'side': 'Buy', 'execQty': '50', 'execPrice': '99500',
            'execTime': '1752600001000',
        }],
    }, market)
    assert events[0].event_type == 'filled'
    assert events[0].order.filled_qty == pytest.approx(0.001)
    assert plugin._inverse_net_base == pytest.approx(0.001)


def __test_bybit_inverse_fill_events_and_seed__():
    """Fills convert at the dispatch anchor; the mirror folds and snaps"""
    plugin = _inverse_plugin(responses=[{'orderId': '921'}])
    market = plugin._market
    assert market is not None
    plugin._last_price = 100000.0
    asyncio.run(plugin.execute_entry(_entry_envelope(
        symbol='BTCUSD', qty=0.0015,
    )))
    _, _, body = plugin.calls[-1]
    coid = body['orderLinkId']

    # Partial slice: 100 of 150 contracts at a drifted execution price —
    # the base view converts at the dispatch anchor, not the exec price.
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'ix-1', 'orderId': '921', 'orderLinkId': coid,
            'side': 'Buy', 'execQty': '100', 'execPrice': '100500',
            'execFee': '0.0000006', 'execTime': '1752600000000',
        }],
    }, market)
    assert len(events) == 1
    assert events[0].event_type == 'partial'
    assert events[0].fill_qty == pytest.approx(0.001)  # 100 / 100000
    assert events[0].fill_price == 100500.0
    assert events[0].order.remaining_qty == pytest.approx(0.0005)
    # The settle-coin fee normalizes to the quote currency at the
    # execution price — the core books fees in the quote P&L domain.
    assert events[0].fee_currency == 'USD'
    assert events[0].fee == pytest.approx(0.0000006 * 100500)
    assert plugin._inverse_net_contracts == 100.0
    assert plugin._inverse_net_base == pytest.approx(0.001)

    # Closing slice completes the wire total exactly.
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'ix-2', 'orderId': '921', 'orderLinkId': coid,
            'side': 'Buy', 'execQty': '50', 'execPrice': '100700',
            'execTime': '1752600001000',
        }],
    }, market)
    assert events[0].event_type == 'filled'
    assert events[0].order.filled_qty == pytest.approx(0.0015)
    assert plugin._inverse_net_contracts == 150.0

    # A sell of the full contract count snaps the mirror to exactly flat.
    plugin._record_identity('coid-close', pine_id=None, from_entry='Long',
                            leg_type=LegType.CLOSE, qty=150.0)
    plugin._wire_anchor['coid-close'] = Decimal('100000')
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'ix-3', 'orderId': '922', 'orderLinkId': 'coid-close',
            'side': 'Sell', 'execQty': '150', 'execPrice': '101000',
            'execTime': '1752600002000',
        }],
    }, market)
    assert events[0].event_type == 'filled'
    assert plugin._inverse_net_contracts == 0.0
    assert plugin._inverse_net_base == 0.0

    # Startup seed: the venue position anchors at its average entry price.
    plugin = _inverse_plugin()
    plugin._inverse_seed_net([_position_row(
        symbol='BTCUSD', size='10200', side='Sell', avgPrice='102000',
    )])
    assert plugin._inverse_net_contracts == -10200.0
    assert plugin._inverse_net_base == pytest.approx(-0.1)


def __test_bybit_inverse_position_and_hedge_gate__():
    """Position synthesis in base units; hedge mode refused on inverse"""
    plugin = _inverse_plugin(responses=[{'list': [_position_row(
        symbol='BTCUSD', size='10200', side='Sell', avgPrice='102000',
        unrealisedPnl='-0.001', markPrice='101000', leverage='10',
    )]}])
    position = asyncio.run(plugin.get_position('BTCUSD'))
    assert position is not None
    assert position.side == 'short'
    assert position.size == pytest.approx(0.1)  # 10200 / 102000
    assert position.entry_price == 102000.0
    # Settle-coin PnL converts to the quote currency at the mark price.
    assert position.unrealized_pnl == pytest.approx(-0.001 * 101000)

    # Hedge-mode inverse account -> clear startup refusal (one-way only).
    plugin = _inverse_plugin(
        responses=[{'list': [_position_row(symbol='BTCUSD', positionIdx=1),
                             _position_row(symbol='BTCUSD', positionIdx=2)]}],
        started=False,
    )
    with pytest.raises(ExchangeCapabilityError):
        asyncio.run(plugin._ensure_broker_started())


def __test_bybit_inverse_position_reports_the_booked_base__():
    """A position the mirror tracks reports the base the fills booked.

    Measured live (bybit-inverse cycle 226): a 165-contract short booked as
    0.001997073379738 BTC was reported as 165 / avgPrice = 0.00199707, and
    the 3.38e-09 difference was adopted as a manual close. A contract count
    the mirror does not hold is a real change and converts at the average.
    """
    row = _position_row(symbol='BTCUSD', size='165', side='Sell',
                        avgPrice='82621', unrealisedPnl='0', markPrice='82621')
    plugin = _inverse_plugin(responses=[{'list': [row]}, {'list': [row]}])
    plugin._inverse_net_contracts = -165.0
    plugin._inverse_net_base = -0.001997073379738057
    position = asyncio.run(plugin.get_position('BTCUSD'))
    assert position is not None
    assert position.size == 0.001997073379738057

    plugin._inverse_net_contracts = -166.0
    position = asyncio.run(plugin.get_position('BTCUSD'))
    assert position is not None
    assert position.size == pytest.approx(165 / 82621)


# The instant the venue-stop fixtures are dated from: ``_venue_stop_execution``
# executes half a second after it.
_VENUE_STOP_EPOCH_MS = 1_752_600_000_000


def _pin_store_clock(monkeypatch, start_ms: int = _VENUE_STOP_EPOCH_MS) -> list[int]:
    """Date the journal rows from the fixtures' own instant, not the wall clock.

    A bracket-ownership row owns only the stop executions that follow its
    writing, so a row has to be written before the fixture execution it is
    meant to own. Every store write takes the next millisecond, which keeps
    the rows in creation order; the returned one-item list holds the clock.
    """
    from pynecore.core.broker import storage
    now = [start_ms]

    def now_ms() -> int:
        now[0] += 1
        return now[0]

    monkeypatch.setattr(storage, '_now_ms', now_ms)
    return now


def _venue_stop_execution(**overrides) -> dict:
    """A coid-less trading-stop execution row (venue-materialised close)."""
    row = {
        'symbol': 'BTCUSDT', 'category': 'linear', 'execType': 'Trade',
        'execId': 'vs-1', 'orderId': 'venue-999', 'orderLinkId': '',
        'side': 'Buy', 'execQty': '0.02', 'execPrice': '1887.6',
        'execFee': '0', 'execTime': '1752600000500',
        'closedSize': '0.02', 'stopOrderType': 'StopLoss',
    }
    row.update(overrides)
    return row


def _seed_bracket_ownership(plugin, *, side: str = 'buy', exit_id: str = 'S-X',
                            from_entry: str = 'S', leg_id: str = '2',
                            attach_coid: str = 'attach-s',
                            trail_offset: float | None = None) -> None:
    # Venue-true shape: the production writers journal ownership rows under
    # the ENGINE symbol (``intent.symbol``, the chart ticker with the '.P'
    # suffix), never under the wire ``market.symbol`` — attribution must not
    # depend on the wire name (cycle 33: a wire-symbol filter matched
    # nothing and the bot's own TP/SL fills were dropped as external).
    from pynecore.core.broker.store_helpers import create_bracket_ownership_row
    create_bracket_ownership_row(
        plugin.store_ctx, coid=f"{attach_coid}:{leg_id}",
        symbol=f"{plugin._market.symbol}.P", side=side, qty=0.02,
        intent_key=f"{exit_id}\x00{from_entry}", pine_entry_id=exit_id,
        from_entry=from_entry, leg_id=leg_id, attach_coid=attach_coid,
        tp_price=1879.0, sl_price=1887.0, trail_price=None, trail_offset=trail_offset,
    )


def __test_bybit_venue_trading_stop_fill_attributes_to_owning_bracket__(tmp_path, monkeypatch):
    """A coid-less trading-stop execution is the bot's OWN bracket firing.

    On a hedge account the bracket is a position attribute: when it triggers,
    Bybit creates the closing order itself, with no ``orderLinkId`` and an
    orderId this run never journalled. Measured live: the S-X stop fired, the
    fill was ignored as external, and the book stayed short for 47 minutes —
    mis-sizing the next folded reversal. The durable bracket-ownership row is
    the proof the protection that fired is ours, so the fill must book as the
    bracket's own leg.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "venue-stop")
    _seed_bracket_ownership(plugin)
    market = plugin._market

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution()],
    }, market)

    assert len(events) == 1
    event = events[0]
    assert event.leg_type is LegType.STOP_LOSS
    assert event.pine_id == 'S-X'
    assert event.from_entry == 'S'
    assert event.fill_qty == pytest.approx(0.02)
    ignored = list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))
    assert ignored == []
    attributed = list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'venue_bracket_fill_attributed'))
    assert len(attributed) == 1


def __test_bybit_failed_venue_stop_booking_leaves_no_attribution_record__(
        tmp_path, monkeypatch):
    """A bracket fire's attribution record commits only with the fill it books.

    The restart adoption reads ``venue_bracket_fill_attributed`` as the proof
    that a fire was booked. A booking that fails after the attribution must
    leave no such record, or a restart would skip the fill the journal never
    netted; the retry books the fire and writes the record once.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "venue-stop-booking-fails")
    _seed_bracket_ownership(plugin)
    market = plugin._market
    fill_event = plugin._fill_event

    def failing_fill_event(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(plugin, '_fill_event', failing_fill_event)
    with pytest.raises(sqlite3.OperationalError):
        plugin._translate_executions({
            'topic': 'execution', 'data': [_venue_stop_execution()],
        }, market)

    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'venue_bracket_fill_attributed')) == []
    assert 'vs-1' not in plugin._seen_exec_ids

    monkeypatch.setattr(plugin, '_fill_event', fill_event)
    events = plugin._translate_executions({
        'topic': 'execution', 'data': [_venue_stop_execution()],
    }, market)

    assert [(event.pine_id, event.fill_qty) for event in events] == [('S-X', pytest.approx(0.02))]
    attributed = list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'venue_bracket_fill_attributed'))
    assert [payload['exec_id'] for _ik, _coid, _eoid, payload in attributed] == ['vs-1']


def __test_bybit_restart_adoption_skips_a_booked_native_failsafe_fire__(
        tmp_path, monkeypatch):
    """The restart adoption never nets a native fail-safe fire the stream booked.

    A live bracket of the other side opens the adoption's history window, and
    the fail-safe stop of a parent fired on this side: the adoption keeps it
    as the run's own fire by the live attribution's rules. Once the stream
    booked it (``native_failsafe_fill_attributed``), the adoption must skip
    it, or the fire's reduce is netted from the entry rows a second time.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "adoption-booked-failsafe")
    _seed_bracket_ownership(plugin, side='buy')
    market = plugin._market
    fired = _venue_stop_execution(execId='fs-1', side='Sell', execQty='0.01',
                                  closedSize='0.01', execTime='1752600030000')

    async def drain(_market, _start_ms, _end_ms):
        return [fired], True

    monkeypatch.setattr(plugin, '_drain_deriv_exec_window', drain)
    monkeypatch.setattr(plugin, '_failsafe_stop_label_at',
                        lambda entry, side: (('FS-Long', 'Long'), False))
    floor_ms = 1_752_600_060_000

    assert asyncio.run(plugin._unbooked_venue_stop_executions(market, floor_ms)) == [fired]

    plugin.store_ctx.log_event(
        'native_failsafe_fill_attributed', exchange_order_id='venue-999',
        payload={'exec_id': 'fs-1', 'stop_order_type': 'StopLoss',
                 'exit_id': 'FS-Long', 'from_entry': 'Long', 'claim_qty': 0.01},
    )

    assert asyncio.run(plugin._unbooked_venue_stop_executions(market, floor_ms)) == []


def __test_bybit_restart_adoption_reads_a_native_failsafe_fire_without_bracket_owner__(
        tmp_path, monkeypatch):
    """A native fail-safe stop that fired while the bot was down is the run's own.

    The fail-safe stands on the position without any bracket-ownership row.
    Its journalled stand record alone has to open the adoption's history
    window: the execution backfill starts at the adoption floor, so a fire
    the adoption does not read is never netted from the entry rows.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "adoption-native-only-failsafe")
    market = plugin._market
    stood_since_ms = _VENUE_STOP_EPOCH_MS - 600_000
    plugin.store_ctx.replace_keyed_events('native_failsafe_stops', {
        f"{HEDGE_IDX_BUY}:ref-long": {
            'idx': HEDGE_IDX_BUY, 'ref': 'ref-long', 'side': 'buy', 'from_entry': 'Long',
            'intervals': [[stood_since_ms, None, 1800.0, None, 'FS-Long', True]],
        },
    })
    fired = _venue_stop_execution(execId='fs-1', side='Sell', execQty='0.01',
                                  closedSize='0.01', execPrice='1800',
                                  execTime='1752600030000')
    windows: list[tuple[int, int]] = []

    async def drain(_market, start_ms, end_ms):
        windows.append((start_ms, end_ms))
        return [fired], True

    monkeypatch.setattr(plugin, '_drain_deriv_exec_window', drain)
    floor_ms = 1_752_600_060_000

    assert asyncio.run(plugin._unbooked_venue_stop_executions(market, floor_ms)) == [fired]
    assert windows and windows[0][0] <= stood_since_ms
    assert plugin._failsafe_stop_label_at(fired, 'sell') == (('FS-Long', 'Long'), False)


def __test_bybit_venue_trading_stop_fill_attributes_in_backfill__(tmp_path, monkeypatch):
    """The reconnect backfill must attribute the same way the stream would.

    Live incident: the WS drop delayed the bracket's execution into the
    post-reconnect backfill window, and the backfill arm dropped it as
    ``external_activity_ignored`` with ``source=deriv_backfill``.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "venue-stop-bf")
    _seed_bracket_ownership(plugin)
    market = plugin._market

    events = plugin._backfill_one_execution(_venue_stop_execution(), market)

    assert len(events) == 1
    event = events[0]
    assert event.leg_type is LegType.STOP_LOSS
    assert event.pine_id == 'S-X'
    assert event.from_entry == 'S'
    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored')) == []


def __test_bybit_late_stop_fill_of_a_released_bracket_is_the_runs_own__(tmp_path, monkeypatch):
    """A stop that fired before its bracket was released stays the run's own.

    Live incident (cycle 309): a network outage held the fired stop's execution
    back while the reversal cancelled the pyramid's brackets and released their
    ownership rows; the backfill delivered it afterwards and dropped it as
    external. The rows were live when the stop fired, so the fill is split
    across them like any pyramid stop, oldest bracket first — a released row
    as much as a live one.
    """
    from pynecore.core.broker import storage
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_RELEASED, update_bracket_ownership_state,
    )
    clock = iter(range(1_800_000_000_000, 1_800_000_001_000))
    monkeypatch.setattr(storage, '_now_ms', lambda: next(clock))
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "released-late")
    for exit_id, entry_id in (('S1-X', 'S1'), ('S2-X', 'S2')):
        _seed_bracket_ownership(plugin, exit_id=exit_id, from_entry=entry_id,
                                attach_coid=f"attach-{entry_id}")
    update_bracket_ownership_state(
        plugin.store_ctx, coid="attach-S1:2",
        new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
    released = plugin.store_ctx.get_order("attach-S1:2")
    assert released is not None and released.closed_ts_ms is not None
    market = plugin._market

    events = plugin._backfill_one_execution(_venue_stop_execution(
        execQty='0.04', closedSize='0.04', execTime=str(released.closed_ts_ms),
    ), market)

    assert [(event.pine_id, event.from_entry) for event in events] == [
        ('S1-X', 'S1'), ('S2-X', 'S2')]
    assert [event.fill_qty for event in events] == pytest.approx([0.02, 0.02])
    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored')) == []


def __test_bybit_stop_fill_after_the_bracket_release_is_not_the_runs__(tmp_path):
    """A stop executing after the run released its bracket is not the run's stop."""
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_RELEASED, update_bracket_ownership_state,
    )
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "released-before")
    _seed_bracket_ownership(plugin)
    update_bracket_ownership_state(
        plugin.store_ctx, coid="attach-s:2",
        new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
    row = plugin.store_ctx.get_order("attach-s:2")
    assert row is not None and row.closed_ts_ms is not None
    market = plugin._market

    events = plugin._backfill_one_execution(
        _venue_stop_execution(execTime=str(row.closed_ts_ms + 1)), market)

    assert events == []
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1


def __test_bybit_late_stop_fill_before_the_bracket_existed_is_not_the_runs__(
        tmp_path, monkeypatch):
    """A stop that executed before a live bracket was written is not that bracket's.

    A fired venue stop can be delivered minutes late (an outage backfill). A
    bracket-ownership row written after the execution's ``execTime`` did not
    stand on the venue when the stop fired, so it cannot claim the fill.
    """
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "created-after-exec")
    _seed_bracket_ownership(plugin)
    row = plugin.store_ctx.get_order("attach-s:2")
    assert row is not None and row.closed_ts_ms is None
    now[0] += 300_000
    market = plugin._market

    events = plugin._backfill_one_execution(
        _venue_stop_execution(execTime=str(row.created_ts_ms - 120_000)), market)

    assert events == []
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1
    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'venue_bracket_fill_attributed')) == []


def __test_bybit_late_stop_fill_goes_to_the_bracket_that_stood_not_a_later_one__(
        tmp_path, monkeypatch):
    """A late stop fill is booked under the bracket that stood, not one written later.

    The first bracket fired and was released; a second bracket of the same
    side was written afterwards. The late execution carries the first one's
    ``execTime``: the whole fill is the first exit's, the later row claims
    nothing of it.
    """
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_RELEASED, update_bracket_ownership_state,
    )
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "later-bracket")
    _seed_bracket_ownership(plugin, exit_id='S1-X', from_entry='S1', attach_coid='attach-S1')
    first = plugin.store_ctx.get_order("attach-S1:2")
    assert first is not None
    now[0] += 60_000
    update_bracket_ownership_state(
        plugin.store_ctx, coid="attach-S1:2",
        new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
    now[0] += 60_000
    _seed_bracket_ownership(plugin, exit_id='S2-X', from_entry='S2', attach_coid='attach-S2')
    now[0] += 600_000
    market = plugin._market

    events = plugin._backfill_one_execution(
        _venue_stop_execution(execTime=str(first.created_ts_ms + 30_000)), market)

    assert [(event.pine_id, event.from_entry) for event in events] == [('S1-X', 'S1')]
    assert [event.fill_qty for event in events] == pytest.approx([0.02])
    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored')) == []


@pytest.mark.parametrize('released', [False, True], ids=['live', 'released'])
@pytest.mark.parametrize(('lead_ms', 'verdict'), [
    (VENUE_CLOCK_TRAIL_MAX_MS + 1, 'external'),
    (VENUE_CLOCK_TRAIL_MAX_MS, 'ambiguous'),
    (VENUE_CLOCK_TRAIL_MAX_MS - 1, 'ambiguous'),
    (1, 'ambiguous'),
    (0, 'owned'),
])
def __test_bybit_stop_fill_at_the_venue_clock_bound_of_the_bracket_writing__(
        tmp_path, monkeypatch, lead_ms, verdict, released):
    """The venue clock trails the local one by a bounded time, and no more.

    The row is written on the local clock before its attach leaves, and the
    venue takes a signed request only while its own clock is less than
    ``VENUE_CLOCK_TRAIL_MAX_MS`` behind the request's timestamp. So the
    bracket's own fire carries an ``execTime`` no earlier than the row's
    writing minus that bound: a millisecond before the bound it is not the
    run's. Inside the bound but before the writing it is the bracket's only
    when the venue clock trailed, and may be a stop the venue carried before
    the attach: ambiguous, left to the disappearance reconcile. From the
    writing on it is the run's. A released row is held to the same start.
    """
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_RELEASED, update_bracket_ownership_state,
    )
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "clock-bound")
    _seed_bracket_ownership(plugin)
    row = plugin.store_ctx.get_order("attach-s:2")
    assert row is not None
    now[0] += 60_000
    if released:
        update_bracket_ownership_state(
            plugin.store_ctx, coid="attach-s:2",
            new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
    now[0] += 600_000
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))

    events = plugin._backfill_one_execution(
        _venue_stop_execution(execTime=str(row.created_ts_ms - lead_ms)), plugin._market)

    owned = verdict == 'owned'
    assert [(event.pine_id, event.from_entry) for event in events] == (
        [('S-X', 'S')] if owned else [])
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == (0 if owned else 1)
    assert entered == {'owned': [], 'ambiguous': [True], 'external': [False]}[verdict]


@pytest.mark.parametrize(('lag_ms', 'verdict'), [
    (0, 'owned'),
    (1, 'ambiguous'),
    (VENUE_CLOCK_LEAD_MAX_MS, 'ambiguous'),
    (VENUE_CLOCK_LEAD_MAX_MS + 1, 'external'),
])
def __test_bybit_stop_fill_at_the_venue_clock_bound_of_the_bracket_release__(
        tmp_path, monkeypatch, lag_ms, verdict):
    """The venue clock leads the local one by a bounded time, and no more.

    A row is released once the write that took its bracket off the venue was
    answered, and the venue took that write at a venue time no more than
    ``VENUE_CLOCK_LEAD_MAX_MS`` after the local answer. So the bracket's own
    fire carries an ``execTime`` no later than the release plus that bound:
    up to the release it is the run's, a millisecond past the bound it is
    not. Inside the bound but after the release it is the bracket's only
    when the venue clock led, and may be a stop set since: ambiguous, left to
    the disappearance reconcile, never external.
    """
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_RELEASED, update_bracket_ownership_state,
    )
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "release-clock-bound")
    _seed_bracket_ownership(plugin)
    now[0] += 60_000
    update_bracket_ownership_state(
        plugin.store_ctx, coid="attach-s:2",
        new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
    row = plugin.store_ctx.get_order("attach-s:2")
    assert row is not None and row.closed_ts_ms is not None
    now[0] += 600_000
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))

    events = plugin._backfill_one_execution(
        _venue_stop_execution(execTime=str(row.closed_ts_ms + lag_ms)), plugin._market)

    owned = verdict == 'owned'
    assert [(event.pine_id, event.from_entry) for event in events] == (
        [('S-X', 'S')] if owned else [])
    assert entered == {'owned': [], 'ambiguous': [True], 'external': [False]}[verdict]


@pytest.mark.parametrize(('exec_side', 'bracket_side', 'leg_id'), [
    ('Sell', 'sell', '1'),
    ('Buy', 'buy', '2'),
], ids=['idx1-long', 'idx2-short'])
def __test_bybit_hedge_stop_fill_before_the_bracket_existed_on_either_leg__(
        tmp_path, monkeypatch, exec_side, bracket_side, leg_id):
    """Both hedge legs hold a bracket to its writing: ``positionIdx`` 1 and 2 alike."""
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, f"hedge-leg-{leg_id}")
    _seed_bracket_ownership(plugin, side=bracket_side, exit_id='X', from_entry='E',
                            leg_id=leg_id, attach_coid='attach-e')
    row = plugin.store_ctx.get_order(f"attach-e:{leg_id}")
    assert row is not None
    now[0] += 600_000
    market = plugin._market

    early = plugin._backfill_one_execution(_venue_stop_execution(
        execId='early', side=exec_side,
        execTime=str(row.created_ts_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1)), market)
    assert early == []
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1

    own = plugin._backfill_one_execution(_venue_stop_execution(
        execId='own', side=exec_side, execTime=str(row.created_ts_ms + 30_000)), market)
    assert [(event.pine_id, event.from_entry, event.leg_type) for event in own] == [
        ('X', 'E', LegType.STOP_LOSS)]
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1


def __test_bybit_restored_netting_owner_still_owns_a_fire_from_before_the_restore__(
        tmp_path, monkeypatch):
    """A row put back after a refused replacement owns the stop that stood all along.

    A modify releases the old trading stop's row and persists the new one;
    when the write is refused before it leaves the client, the venue still
    carries the old stop and the old row comes back. Reopening it restarts
    its ``created_ts_ms``, yet a fire from before the restore, delivered
    late, is still that stop's.
    """
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    ])
    _attach_store(plugin, tmp_path, "net-restored-owner")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    attached = _active_netting_ownership_rows(plugin)[0]
    now[0] += 600_000
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=95000.0)))
    rows = _active_netting_ownership_rows(plugin)
    assert [row.client_order_id for row in rows] == [attached.client_order_id]
    assert rows[0].created_ts_ms > attached.created_ts_ms + 600_000
    assert bracket_stood_since_ms(rows[0]) == attached.created_ts_ms
    now[0] += 600_000

    def fired(exec_id: str, exec_ms: int) -> dict:
        return _venue_stop_execution(
            execId=exec_id, stopOrderType='TrailingStop', side='Sell',
            execQty='0.002', closedSize='0.002', execTime=str(exec_ms))

    early = plugin._backfill_one_execution(
        fired('early', attached.created_ts_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1),
        plugin._market)
    assert early == []

    own = plugin._backfill_one_execution(
        fired('own', attached.created_ts_ms + 30_000), plugin._market)
    assert [event.pine_id for event in own] == ['Trail-X']


def __test_bybit_manual_close_without_stop_type_is_reported__(tmp_path):
    """A venue-UI manual close carries no ``stopOrderType`` — someone else's close.

    It is not booked as the bracket's fill (the engine adopts the venue's
    shrink), and as it closed exposure the run owns it is reported as an
    external intervention. Without a ``createType`` its origin is unknown,
    so it is not reported.
    """
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "manual-close")
    _seed_bracket_ownership(plugin)
    plugin.store_ctx.upsert_order(
        'entry-s', symbol='BTCUSDT', side='sell', qty=0.02, filled_qty=0.02,
        state='confirmed', intent_key='S', pine_entry_id='S',
        extras={'kind': ENTRY_KIND_POSITION},
    )
    plugin._adoption_baselined = True
    # The leg views before the close (``seq`` orders them against it).
    plugin._ingest_position_sizes([
        {'symbol': 'BTCUSDT', 'positionIdx': idx, 'size': size,
         'updatedTime': '1752600000000', 'seq': '50'}
        for idx, size in ((1, '0'), (2, '0.02'))
    ])
    quarantines: list = []
    plugin.on_unexpected_cancel = 'stop'
    plugin.quarantine_sink = lambda reason, ctx, *, kind: quarantines.append(kind)
    market = plugin._market

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(stopOrderType='', execId='vs-2',
                                       createType='CreateByClosing', seq='100')],
    }, market)

    assert events == []
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1
    # The verdict waits for the view the close caused: it proves no other
    # execution of the leg is missing.
    assert quarantines == []
    plugin._translate_private_frame({'topic': 'position', 'data': [
        {'symbol': 'BTCUSDT', 'category': 'linear', 'positionIdx': 2,
         'size': '0', 'side': '', 'updatedTime': '1752600000600', 'seq': '100'},
    ]}, market)
    assert quarantines == [QuarantineKind.EXTERNAL_INTERVENTION]

    plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(stopOrderType='', execId='vs-3')],
    }, market)
    assert len(quarantines) == 1


def __test_bybit_ambiguous_bracket_ownership_refuses_to_guess__(tmp_path):
    """Two live same-side ownership rows: attribution must refuse, not guess."""
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "ambiguous")
    _seed_bracket_ownership(plugin, exit_id='S-X', from_entry='S',
                            attach_coid='attach-s')
    _seed_bracket_ownership(plugin, exit_id='T-X', from_entry='T',
                            attach_coid='attach-t')
    market = plugin._market

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(execId='vs-3')],
    }, market)

    assert events == []
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1


def _trail_exit_envelope(*, bar_ts_ms: int = 1_752_600_000_000,
                         **overrides) -> DispatchEnvelope:
    """A trail-carrying full-row exit on the linear perpetual."""
    values = dict(
        pine_id='Trail-X', from_entry='Long', symbol='BTCUSDT', side='sell',
        qty=0.002, tp_price=110000.0, sl_price=90000.0,
        trail_price=105000.0, trail_offset=50.0,
    )
    values.update(overrides)
    return DispatchEnvelope(
        intent=ExitIntent(**values), run_tag='t3st',
        bar_ts_ms=bar_ts_ms, coid_max_len=36,
    )


def _active_netting_ownership_rows(plugin) -> list:
    from pynecore.core.broker.store_helpers import iter_active_bracket_ownerships
    return list(iter_active_bracket_ownerships(
        plugin.store_ctx))


def __test_bybit_netting_trailing_attaches_the_trading_stop__(tmp_path):
    """A trail-carrying netting exit attaches as the position's trading stop.

    No venue orders are created: the whole bracket rides on ONE
    ``/v5/position/trading-stop`` write (``positionIdx`` 0, ``tpslMode``
    Full), the durable proof of ownership is the persist-first bracket
    row keyed on the synthetic netting leg id '0', and the returned
    synthetic legs carry stable ``bracket:``-namespaced ids. The Pine
    ``trail_offset`` (50 ticks) converts to the venue price distance
    (50 * 0.10 = 5).
    """
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "net-trail")
    legs = asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert len(plugin.calls) == 1
    endpoint, _, body = plugin.calls[0]
    assert endpoint == '/v5/position/trading-stop'
    assert body['positionIdx'] == 0
    assert body['tpslMode'] == 'Full'
    assert body['takeProfit'] == '110000'
    assert body['stopLoss'] == '90000'
    assert body['trailingStop'] == '5'
    assert len(legs) == 2
    assert legs[0].order_type is OrderType.LIMIT
    assert legs[0].price == 110000.0
    assert legs[1].order_type is OrderType.TRAILING_STOP
    assert legs[1].stop_price == 90000.0
    assert all(leg.reduce_only for leg in legs)
    assert all(leg.id.startswith('bracket:0:') for leg in legs)
    rows = _active_netting_ownership_rows(plugin)
    assert len(rows) == 1
    assert rows[0].pine_entry_id == 'Trail-X'
    assert rows[0].from_entry == 'Long'
    assert rows[0].client_order_id.endswith(':0')
    attached = list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'trading_stop_attached'))
    assert len(attached) == 1


def __test_bybit_netting_zero_trail_offset_clamps_to_one_tick__():
    """A zero-tick offset must NOT serialise as '0' — that CLEARS the stop."""
    plugin = _linear_plugin(responses=[{}])
    asyncio.run(plugin.execute_exit(_trail_exit_envelope(
        trail_offset=0.0, tp_price=None, sl_price=None,
    )))
    _, _, body = plugin.calls[0]
    assert body['trailingStop'] == '0.1'
    assert body['takeProfit'] == '0'
    assert body['stopLoss'] == '0'


def __test_bybit_netting_trailing_zero_position_is_moot__(tmp_path):
    """A vanished position signals proven-flat (qty=0): no defensive close."""
    plugin = _linear_plugin(responses=[BybitAPIError(
        "can not set tp/sl/ts for zero position", ret_code=10001,
    )])
    _attach_store(plugin, tmp_path, "net-flat")
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert exc.value.qty == 0.0
    assert _active_netting_ownership_rows(plugin) == []


def __test_bybit_netting_trailing_definitive_reject_escalates__(tmp_path):
    """A definitive attach reject releases the row and sizes the flatten."""
    plugin = _linear_plugin(responses=[BybitAPIError(
        "tp price invalid", ret_code=110092,
    )])
    _attach_store(plugin, tmp_path, "net-reject")
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert exc.value.qty == pytest.approx(0.002)
    assert _active_netting_ownership_rows(plugin) == []


def __test_bybit_netting_trailing_reject_of_a_crossed_level_is_flagged__(tmp_path):
    """A stop the market already traded through is flagged as level-crossed.

    Measured live (bybit-inverse cycle 223, 2026-10-13): the generic code
    10001 with a ``retMsg`` naming ``base_price`` — the last price had passed
    the stop. Another 10001 reject is not flagged.
    """
    plugin = _linear_plugin(responses=[BybitAPIError(
        "StopLoss:830533000 set for Buy position should lower than "
        "base_price:830529000??LastPrice", ret_code=10001,
    )])
    _attach_store(plugin, tmp_path, "net-crossed")
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert exc.value.level_crossed is True
    assert exc.value.qty == pytest.approx(0.002)

    plugin = _linear_plugin(responses=[BybitAPIError(
        "bad params", ret_code=10001,
    )])
    _attach_store(plugin, tmp_path, "net-bad-params")
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert exc.value.level_crossed is False


def __test_bybit_netting_trailing_ambiguous_resolved_by_readback__(tmp_path):
    """A server-side ambiguity that the position readback confirms is a success."""
    plugin = _linear_plugin(responses=[
        BybitAPIError("Server Timeout", ret_code=10000),
        {'list': [_position_row(
            size='0.002', side='Buy', takeProfit='110000',
            stopLoss='90000', trailingStop='5',
        )]},
    ])
    _attach_store(plugin, tmp_path, "net-ambig-ok")
    legs = asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert len(legs) == 2
    assert plugin.calls[1][0] == '/v5/position/list'
    assert len(_active_netting_ownership_rows(plugin)) == 1



def __test_bybit_netting_trailing_quarantined_retry_stays_unresolved__(tmp_path):
    """A quarantine refusing the bounded retry leaves the attach unresolved.

    The first write is ambiguous (it may have landed), so the refusal must
    not surface as a request that never left the client: the attach
    escalates as unresolved and the ownership row stays active.
    """
    plugin = _linear_plugin(responses=[
        BybitAPIError("Server Timeout", ret_code=10000),
        {'list': []},                                          # readback
        VenueWritesQuarantinedError("POST /v5/position/trading-stop"),  # retry
    ])
    _attach_store(plugin, tmp_path, "net-ambig-quarantined")
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert len(_active_netting_ownership_rows(plugin)) == 1

def __test_bybit_netting_trailing_unresolved_keeps_the_row_active__(tmp_path):
    """An unresolvable attach escalates but keeps the row for replay.

    The write may have landed, so releasing the ownership row would orphan
    a live venue trailing stop; the defensive flatten resolves the
    exposure either way (a landed attach is moot on the flat position).
    """
    plugin = _linear_plugin(responses=[
        BybitAPIError("Server Timeout", ret_code=10000),
        BybitConnectionError("network down"),   # readback
        BybitConnectionError("network down"),   # bounded retry
    ])
    _attach_store(plugin, tmp_path, "net-ambig-bad")
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert exc.value.qty == pytest.approx(0.002)
    assert len(_active_netting_ownership_rows(plugin)) == 1


def __test_bybit_cancel_clears_the_netting_trading_stop__(tmp_path):
    """An exit cancel clears the position attributes and releases the row."""
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, "net-cancel")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    cancelled = asyncio.run(plugin.execute_cancel(DispatchEnvelope(
        intent=CancelIntent(pine_id='Trail-X', symbol='BTCUSDT',
                            from_entry='Long'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )))
    assert cancelled is True
    endpoint, _, body = plugin.calls[-1]
    assert endpoint == '/v5/position/trading-stop'
    assert body['takeProfit'] == '0'
    assert body['stopLoss'] == '0'
    assert body['trailingStop'] == '0'
    assert _active_netting_ownership_rows(plugin) == []
    cleared = list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'trading_stop_cleared'))
    assert len(cleared) == 1


def __test_bybit_entry_cancel_leaves_the_netting_trading_stop__(tmp_path):
    """Cancelling the ENTRY must not strip the exit's bracket (TV semantics)."""
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "net-entry-cancel")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    asyncio.run(plugin.execute_cancel(DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='BTCUSDT'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )))
    assert len(plugin.calls) == 1  # the attach only — no clear ran
    assert len(_active_netting_ownership_rows(plugin)) == 1


def __test_bybit_modify_reattaches_the_netting_trading_stop__(tmp_path):
    """Trail->trail modify: full-replacement re-attach, no cancel window."""
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, "net-modify")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first_coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=95000.0)
    legs = asyncio.run(plugin.modify_exit(old, new))
    assert len(legs) == 2
    assert [call[0] for call in plugin.calls] == [
        '/v5/position/trading-stop', '/v5/position/trading-stop',
    ]
    assert plugin.calls[1][2]['stopLoss'] == '95000'
    rows = _active_netting_ownership_rows(plugin)
    assert len(rows) == 1
    assert rows[0].client_order_id != first_coid


def __test_bybit_netting_quarantined_attach_leaves_no_phantom_owner__(tmp_path, monkeypatch):
    """A quarantine-refused attach rolls its persist-first row back.

    The refused write never left the client, so its ownership row must not
    stay active: a second active row would double the owned total and turn
    the existing bracket's protective fill into an ambiguous, unattributed
    execution.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    ])
    _attach_store(plugin, tmp_path, "net-quarantined-attach")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(
            pine_id='Trail-Y', bar_ts_ms=1_752_600_060_000,
        )))
    rows = _active_netting_ownership_rows(plugin)
    assert [row.pine_entry_id for row in rows] == ['Trail-X']

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(
            stopOrderType='TrailingStop', side='Sell',
            execQty='0.002', closedSize='0.002',
        )],
    }, plugin._market)
    assert [event.pine_id for event in events] == ['Trail-X']


def __test_bybit_netting_refused_first_attach_owns_no_fire__(tmp_path, monkeypatch):
    """A row released after its first attach never took effect owns no fire.

    The refused write never left the client, so its bracket never stood on
    the venue: a fire of the standing bracket executed inside the refused
    row's journal lifetime, delivered late, is that bracket's alone, not a
    two-row split the slice does not cover.
    """
    from pynecore.core.broker.store_helpers import STATE_BRACKET_OWN
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    ])
    _attach_store(plugin, tmp_path, "net-refused-first-attach")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 60_000
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(
            pine_id='Trail-Y', bar_ts_ms=1_752_600_060_000,
        )))
    refused = [row for row in plugin.store_ctx.iter_orders_in_state_for_run_id(
        STATE_BRACKET_OWN) if row.pine_entry_id == 'Trail-Y']
    assert len(refused) == 1 and refused[0].closed_ts_ms is not None
    assert bracket_stood_until_ms(refused[0]) == 0
    now[0] += 600_000

    events = plugin._backfill_one_execution(_venue_stop_execution(
        stopOrderType='TrailingStop', side='Sell', execQty='0.002',
        closedSize='0.002', execTime=str(refused[0].closed_ts_ms),
    ), plugin._market)

    assert [event.pine_id for event in events] == ['Trail-X']
    assert [event.fill_qty for event in events] == pytest.approx([0.002])


def __test_bybit_netting_refused_reattach_of_a_released_row_keeps_its_lifetime__(
        tmp_path, monkeypatch):
    """A released row put back after a refused re-attach keeps the lifetime it stood in.

    Re-attaching the released row reopens it, restarting its
    ``created_ts_ms``; the refused write puts it back released, closing it
    again. The venue carried its bracket only before the first release, so
    a late fire from then is still the row's, and one from the refused
    attach's moment is not.
    """
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_RELEASED, update_bracket_ownership_state,
    )
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    ])
    _attach_store(plugin, tmp_path, "net-refused-released-reattach")
    envelope = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(envelope))
    attached = _active_netting_ownership_rows(plugin)[0]
    now[0] += 60_000
    update_bracket_ownership_state(
        plugin.store_ctx, coid=attached.client_order_id,
        new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
    released = plugin.store_ctx.get_order(attached.client_order_id)
    assert released is not None and released.closed_ts_ms is not None
    now[0] += 600_000
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.execute_exit(envelope))
    restored = plugin.store_ctx.get_order(attached.client_order_id)
    assert restored is not None and restored.closed_ts_ms is not None
    assert restored.created_ts_ms > released.closed_ts_ms + 600_000
    assert bracket_stood_since_ms(restored) == attached.created_ts_ms
    assert bracket_stood_until_ms(restored) == released.closed_ts_ms
    now[0] += 600_000

    def fired(exec_id: str, exec_ms: int) -> dict:
        return _venue_stop_execution(
            execId=exec_id, stopOrderType='TrailingStop', side='Sell',
            execQty='0.002', closedSize='0.002', execTime=str(exec_ms))

    refused = plugin._backfill_one_execution(
        fired('refused', restored.closed_ts_ms), plugin._market)
    assert refused == []

    own = plugin._backfill_one_execution(
        fired('own', attached.created_ts_ms + 30_000), plugin._market)
    assert [event.pine_id for event in own] == ['Trail-X']


def __test_bybit_netting_zero_position_reject_of_a_first_attach_owns_no_fire__(
        tmp_path, monkeypatch):
    """A first attach the venue refused on a flat position owns no fire.

    The standing stop flattened the position between the new exit's row
    being written and its attach: the venue refused the attach, so its
    bracket never stood. That stop's fire, delivered after the reject, is
    the standing exit's alone, not a two-row split the slice does not cover.
    """
    from pynecore.core.broker.store_helpers import STATE_BRACKET_OWN
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001),
    ])
    _attach_store(plugin, tmp_path, "net-flat-first-attach")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 60_000
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(
            pine_id='Trail-Y', bar_ts_ms=1_752_600_060_000,
        )))
    assert exc.value.qty == 0.0
    rejected = [row for row in plugin.store_ctx.iter_orders_in_state_for_run_id(
        STATE_BRACKET_OWN) if row.pine_entry_id == 'Trail-Y']
    assert len(rejected) == 1 and rejected[0].closed_ts_ms is not None
    assert bracket_stood_until_ms(rejected[0]) == 0
    now[0] += 600_000

    events = plugin._backfill_one_execution(_venue_stop_execution(
        stopOrderType='TrailingStop', side='Sell', execQty='0.002',
        closedSize='0.002', execTime=str(rejected[0].closed_ts_ms),
    ), plugin._market)

    assert [event.pine_id for event in events] == ['Trail-X']
    assert [event.fill_qty for event in events] == pytest.approx([0.002])


def __test_bybit_netting_zero_position_reject_of_a_replacement_keeps_the_old_owner__(
        tmp_path, monkeypatch):
    """The stop a refused replacement would have replaced owns the fire that flattened.

    A modify releases the old trading stop's row and persists the new one;
    the old stop fires before the new attach reaches the venue, which
    refuses it on the flat position. The venue never carried the
    replacement, so the old row is put back and released as of the reject:
    its fire, delivered after the reject, is the old row's alone.
    """
    from pynecore.core.broker.store_helpers import EXTRAS_KEY_BRACKET_OWN_SL, STATE_BRACKET_OWN
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001),
    ])
    _attach_store(plugin, tmp_path, "net-flat-replacement")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    attached = _active_netting_ownership_rows(plugin)[0]
    now[0] += 600_000
    replacement = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=95000.0)
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(plugin.modify_exit(old, replacement))
    assert exc.value.qty == 0.0
    assert _active_netting_ownership_rows(plugin) == []
    released = plugin.store_ctx.get_order(attached.client_order_id)
    assert released is not None and released.closed_ts_ms is not None
    assert bracket_stood_since_ms(released) == attached.created_ts_ms
    assert bracket_stood_until_ms(released) == released.closed_ts_ms
    assert (released.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_SL) == 90000.0
    rejected = [row for row in plugin.store_ctx.iter_orders_in_state_for_run_id(
        STATE_BRACKET_OWN) if row.client_order_id != attached.client_order_id]
    assert len(rejected) == 1 and bracket_stood_until_ms(rejected[0]) == 0
    now[0] += 600_000

    events = plugin._backfill_one_execution(_venue_stop_execution(
        stopOrderType='TrailingStop', side='Sell', execQty='0.002',
        closedSize='0.002', execTime=str(released.closed_ts_ms),
    ), plugin._market)

    assert [event.pine_id for event in events] == ['Trail-X']
    assert [event.fill_qty for event in events] == pytest.approx([0.002])


def __test_bybit_netting_zero_position_reject_keeps_the_fifo_order_of_a_shared_fire__(
        tmp_path, monkeypatch):
    """A stop put back after a refused replacement keeps its place in the pyramid split.

    Two exits share the position's trading stop, which also closes a
    position slice no exit covers. Putting the older exit's row back after
    its replacement was refused on the flat position restarts the row's
    ``created_ts_ms``; the split still claims in the order the brackets
    stood since, so a fire from before the replacement books the same
    quantity per exit, the uncovered slice riding on the newest exit.
    """
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        {},
        BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001),
    ])
    _attach_store(plugin, tmp_path, "net-flat-replacement-fifo")
    plugin.store_ctx.upsert_order(
        'entry-long', symbol='BTCUSDT', side='buy', qty=0.007, filled_qty=0.007,
        state='confirmed', intent_key='entry-long', pine_entry_id='Long',
        extras={'kind': ENTRY_KIND_POSITION},
    )
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 60_000
    asyncio.run(plugin.execute_exit(_trail_exit_envelope(
        pine_id='Trail-Y', qty=0.003, bar_ts_ms=1_752_600_060_000,
    )))
    newer = [row for row in _active_netting_ownership_rows(plugin)
             if row.pine_entry_id == 'Trail-Y'][0]
    now[0] += 600_000
    replacement = _trail_exit_envelope(bar_ts_ms=1_752_600_120_000, sl_price=95000.0)
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(old, replacement))
    now[0] += 600_000

    events = plugin._backfill_one_execution(_venue_stop_execution(
        stopOrderType='TrailingStop', side='Sell', execQty='0.007',
        closedSize='0.007', execTime=str(newer.created_ts_ms + 30_000),
    ), plugin._market)

    assert [event.pine_id for event in events] == ['Trail-X', 'Trail-Y']
    assert [event.fill_qty for event in events] == pytest.approx([0.002, 0.005])


def __test_bybit_netting_refused_replacement_keeps_the_backfill_window_of_the_old_stop__(
        tmp_path, monkeypatch):
    """The restart backfill reads a restored stop's fires from when its bracket stood.

    A refused replacement puts the old stop's row back live, restarting its
    ``created_ts_ms``. The venue carried that stop all along, so a fire of it
    from before the refused write, executed while the bot was down, is still
    read: the backfill window and its filter start at the row's stood-since
    time, not at its reopening.
    """
    now = _pin_store_clock(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    ])
    _attach_store(plugin, tmp_path, "net-refused-replacement-backfill")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    attached = _active_netting_ownership_rows(plugin)[0]
    now[0] += 600_000
    replacement = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=95000.0)
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.modify_exit(old, replacement))
    owners = _active_netting_ownership_rows(plugin)
    assert [row.client_order_id for row in owners] == [attached.client_order_id]
    assert owners[0].created_ts_ms > attached.created_ts_ms + 600_000
    assert bracket_stood_since_ms(owners[0]) == attached.created_ts_ms

    fired = _venue_stop_execution(
        stopOrderType='TrailingStop', side='Sell', execQty='0.002',
        closedSize='0.002', execTime=str(attached.created_ts_ms + 30_000))

    assert plugin._own_venue_stop_execution(fired, plugin._market, owners)


def __test_bybit_netting_quarantined_reattach_keeps_the_landed_owner__(tmp_path):
    """A refused re-attach of a landed stop restores its row, not releases it."""
    plugin = _linear_plugin(responses=[
        {},
        VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    ])
    _attach_store(plugin, tmp_path, "net-quarantined-reattach")
    envelope = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(envelope))
    before = _active_netting_ownership_rows(plugin)
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.execute_exit(envelope))
    after = _active_netting_ownership_rows(plugin)
    assert [(row.client_order_id, row.extras) for row in after] == [
        (row.client_order_id, row.extras) for row in before
    ]


def __test_bybit_modify_rejected_reattach_restores_the_old_owner__(tmp_path):
    """A definitively rejected trail->trail re-attach keeps the old owner.

    The venue refused the write, so the OLD trading stop is still attached:
    its ownership row must stay active, or that stop's fill would book as
    external activity.
    """
    plugin = _linear_plugin(responses=[
        {}, BybitAPIError("tp price invalid", ret_code=110092),
    ])
    _attach_store(plugin, tmp_path, "net-modify-reject")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first_coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=95000.0)
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(old, new))
    rows = _active_netting_ownership_rows(plugin)
    assert [row.client_order_id for row in rows] == [first_coid]


def __test_bybit_modify_quarantined_reattach_restores_the_old_owner__(tmp_path):
    """A quarantine-refused trail->trail re-attach keeps the old owner."""
    plugin = _linear_plugin(responses=[
        {}, VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    ])
    _attach_store(plugin, tmp_path, "net-modify-quarantined")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first_coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=95000.0)
    with pytest.raises(VenueWritesQuarantinedError):
        asyncio.run(plugin.modify_exit(old, new))
    rows = _active_netting_ownership_rows(plugin)
    assert [row.client_order_id for row in rows] == [first_coid]


def __test_bybit_modify_persist_failure_keeps_the_old_owner__(tmp_path, monkeypatch):
    """A failed replacement-row persist rolls the old owner's release back.

    No replacement write was sent, so the old trading stop is still on the
    venue: its ownership row must stay active, or that stop's fill would
    book as external activity.
    """
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "net-modify-persist-fail")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first_coid = _active_netting_ownership_rows(plugin)[0].client_order_id

    def failing_persist(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(execution_module, 'create_bracket_ownership_row',
                        failing_persist)
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=95000.0)
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(plugin.modify_exit(old, new))
    assert len(plugin.calls) == 1  # the original attach only
    rows = _active_netting_ownership_rows(plugin)
    assert [row.client_order_id for row in rows] == [first_coid]


@pytest.mark.parametrize('outcome', ['refused', 'quarantined', 'crossed', 'flat', 'persist_failure'])
def __test_bybit_same_anchor_modify_that_never_took_effect_keeps_the_old_stop__(
        tmp_path, monkeypatch, outcome):
    """A modify the core sends (the exit's pinned dispatch anchor) whose write never took effect.

    The re-attach rewrites the exit's own row in place before the write
    leaves. Refused, kept back by the quarantine, refused for a crossed
    level, refused on a flat position, or never sent because the row's
    rewrite failed: the venue still carries the old stop, so the row keeps
    the old levels and lifetime and its record of writes holds the old
    write only. The old stop-loss's fire afterwards is the exit's own; on
    the flat position the row is released, the record gains an answered
    entry putting no field on the position (the flat position carries no
    trading stop), and the fire that flattened it is the exit's too.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, f"same-anchor-modify-{outcome}")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    before = _active_netting_ownership_rows(plugin)[0]
    record = plugin.store_ctx.keyed_events_for_run_id(TRADING_STOP_WRITES_EVENT)
    now[0] += 600_000
    new = _trail_exit_envelope(sl_price=95000.0)
    assert new.client_order_id(KIND_EXIT_SL) == old.client_order_id(KIND_EXIT_SL)
    if outcome == 'persist_failure':
        def failing_persist(*_args, **_kwargs):
            raise sqlite3.OperationalError("disk I/O error")

        monkeypatch.setattr(execution_module, 'create_bracket_ownership_row', failing_persist)
        with pytest.raises(sqlite3.OperationalError):
            asyncio.run(plugin.modify_exit(old, new))
        assert len(plugin.calls) == 1
    else:
        plugin._responses.append({
            'refused': BybitAPIError("tp price invalid", ret_code=110092),
            'quarantined': VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
            'crossed': BybitAPIError(
                "StopLoss:950000000 set for Buy position should lower than "
                "base_price:940000000??LastPrice", ret_code=10001),
            'flat': BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001),
        }[outcome])
        with pytest.raises((BracketAttachAfterFillRejectedError,
                            VenueWritesQuarantinedError)) as raised:
            asyncio.run(plugin.modify_exit(old, new))
        if outcome == 'crossed':
            assert raised.value.level_crossed is True
        if outcome == 'flat':
            assert raised.value.qty == 0.0
    after = plugin.store_ctx.get_order(before.client_order_id)
    assert after is not None
    assert (after.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_SL) == 90000.0
    assert bracket_lifetime_key(after) == bracket_lifetime_key(before)
    journal = plugin.store_ctx.keyed_events_for_run_id(TRADING_STOP_WRITES_EVENT)
    if outcome == 'flat':
        assert journal['0']['writes'][:-1] == record['0']['writes']
        bare = trading_stop_writes(journal['0'])[-1]
        assert (bare.fields, bare.owners) == ((False, False, False), ())
        assert bare.answered_ms is not None
    else:
        assert journal == record
    if outcome == 'flat':
        assert after.closed_ts_ms is not None
        exec_ms = after.closed_ts_ms
    else:
        assert after.closed_ts_ms is None
        exec_ms = now[0] + 60_000
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('fire', exec_ms), plugin._market)

    assert [(event.pine_id, event.leg_type) for event in events] == [
        ('Trail-X', LegType.STOP_LOSS)]
    assert entered == []


def __test_bybit_modify_dropping_the_trail_clears_then_places_legs__(tmp_path):
    """Trail->no-trail modify: explicit clear, then the order-leg bracket."""
    plugin = _linear_plugin(responses=[
        {}, {}, {'orderId': '701'}, {'orderId': '702'},
    ])
    _attach_store(plugin, tmp_path, "net-modify-drop")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    new = _trail_exit_envelope(
        bar_ts_ms=1_752_600_060_000, trail_price=None, trail_offset=None,
    )
    legs = asyncio.run(plugin.modify_exit(old, new))
    assert len(legs) == 2
    endpoints = [call[0] for call in plugin.calls]
    assert endpoints == [
        '/v5/position/trading-stop', '/v5/position/trading-stop',
        '/v5/order/create', '/v5/order/create',
    ]
    clear_body = plugin.calls[1][2]
    assert clear_body['takeProfit'] == clear_body['stopLoss'] \
           == clear_body['trailingStop'] == '0'
    assert _active_netting_ownership_rows(plugin) == []


def __test_helper_pin_clocks(monkeypatch, start_ms: int = _VENUE_STOP_EPOCH_MS) -> list[int]:
    """Date the journal rows and the plugin's own wall-clock reads from one fixture clock.

    The store stamps rows (:func:`_pin_store_clock`) and the plugin reads
    the wall clock for the times it journals itself (a handover's end, a
    removal's send): both follow the returned one-item list, so the bounds
    the attribution derives from them compare as they do live.
    """
    now = _pin_store_clock(monkeypatch, start_ms)

    def wall_clock() -> float:
        return (now[0] + 0.5) / 1000

    for module in (events_module, execution_module, failsafe_module, protection_module,
                   positions_module):
        monkeypatch.setattr(module, 'epoch_time', wall_clock)
    return now


def __test_helper_inline_market_lookups(monkeypatch) -> None:
    """Run the plugin's worker-thread calls inline, so a race's tasks interleave only where its mock waits.

    Every exit write first looks up the market in a worker thread, and two
    tasks' lookups finish in any order: a race that orders its writes by
    scheduling alone could send them the other way round. Inline, a task
    runs up to the first await its ``_call`` mock suspends on.
    """
    async def inline(func, /, *args, **kwargs):
        return func(*args, **kwargs)

    monkeypatch.setattr(asyncio, 'to_thread', inline)


def __test_helper_pin_monotonic(monkeypatch, now: list[int]) -> list[int]:
    """Drive the plugin's monotonic clock from the fixture clock of :func:`__test_helper_pin_clocks`.

    It follows ``now`` less the returned one-item list: a step of the wall
    clock adds to it, so the monotonic clock does not move with the step.
    """
    stepped = [0]

    def monotonic() -> float:
        return (now[0] - stepped[0] + 0.5) / 1000

    for module in (events_module, plugin_module, protection_module):
        monkeypatch.setattr(module, 'monotonic', monotonic)
    return stepped


def __test_helper_handover_record(plugin, coid: str) -> dict:
    """The journalled handover of the ownership row ``coid`` (its newest lifetime in the run)."""
    row = plugin.store_ctx.get_order_for_run_id(coid)
    assert row is not None
    return plugin.store_ctx.keyed_events_for_run_id(
        BRACKET_HANDOVERS_EVENT)[bracket_lifetime_key(row)]


def __test_helper_netting_stop_fire(exec_id: str, exec_ms: int, *,
                                    stop_type: str = 'StopLoss') -> dict:
    """A fired trading stop of the long netting position the trail exits protect.

    Each fire is its own venue order: a later execution of the same order
    would claim only what the earlier ones left.
    """
    return _venue_stop_execution(
        execId=exec_id, orderId=f"venue-{exec_id}", stopOrderType=stop_type, side='Sell',
        execQty='0.002', closedSize='0.002', execTime=str(exec_ms))


def __test_bybit_refused_superseding_attach_keeps_a_handover_settled_while_it_was_out__(
        tmp_path, monkeypatch):
    """A refused attach leaves a row whose handover settled while it was out released at the proof.

    The exit ``Trail-X`` stood under one dispatch id; a write under another
    id supersedes its row (the handover of
    :data:`~pynecore_bybit.helpers.BRACKET_HANDOVERS_EVENT`). While that
    write is out, the position is proven bare (the flat sweep): the handover
    settles, the superseded stop no longer stands. The write is then
    refused: the superseded row stays released, rather than being put back
    live from the state before the write, its stop standing until the proof
    (:data:`~pynecore_bybit.helpers.BRACKET_OWN_STOOD_UNTIL_EXTRA`), and the
    handover to a write that never took effect is gone.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "refused-supersede-settled")
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first = _active_netting_ownership_rows(plugin)[0]
    now[0] += 600_000
    original_call = plugin._call

    proved: list[int] = []

    async def call(endpoint, params=None, *, method='get', body=None, auth=False):
        if endpoint == '/v5/position/trading-stop':
            proved.append(now[0])
            plugin._venue_proved_bare(0)
            now[0] += 1_000
            raise BybitAPIError("params error", ret_code=10001)
        return await original_call(endpoint, params, method=method, body=body, auth=auth)

    monkeypatch.setattr(plugin, '_call', call)
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=None)))

    released = plugin.store_ctx.get_order(first.client_order_id)
    assert released is not None and released.closed_ts_ms is not None
    assert _active_netting_ownership_rows(plugin) == []
    assert bracket_stood_until_ms(released) == proved[0]
    assert plugin.store_ctx.keyed_events_for_run_id(BRACKET_HANDOVERS_EVENT) == {}


def __test_bybit_refused_superseding_attach_puts_the_superseded_row_back__(tmp_path, monkeypatch):
    """Without anything journalled meanwhile, a refused superseding attach restores the row it superseded.

    The venue still carries the old stop: the superseded row is live again
    and its handover is gone.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "refused-supersede-plain")
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first = _active_netting_ownership_rows(plugin)[0]
    now[0] += 600_000
    original_call = plugin._call

    async def call(endpoint, params=None, *, method='get', body=None, auth=False):
        if endpoint == '/v5/position/trading-stop':
            raise BybitAPIError("params error", ret_code=10001)
        return await original_call(endpoint, params, method=method, body=body, auth=auth)

    monkeypatch.setattr(plugin, '_call', call)
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=None)))

    assert [row.client_order_id for row in _active_netting_ownership_rows(plugin)] == [
        first.client_order_id]
    assert plugin.store_ctx.keyed_events_for_run_id(BRACKET_HANDOVERS_EVENT) == {}


@pytest.mark.parametrize('order', ['landed_first', 'refused_first', 'both_refused'])
def __test_bybit_refused_modify_overtaken_by_a_landed_modify_keeps_one_owner__(
        tmp_path, monkeypatch, order):
    """A modify refused while a later modify under another dispatch id is out puts nothing back once that lands.

    ``Trail-X`` stands at 90,000. A modify to 93,000 (a new dispatch id)
    supersedes its row; while that write is out, a second modify to 95,000
    (another dispatch id) supersedes the 93,000 row. The first modify is
    refused, before or after the second lands; the second lands. The venue
    carries the 95,000 stop, so neither the 93,000 row's state before its
    write nor the 90,000 row it superseded comes back, and the 95,000 row
    stays the one live owner. When the second is refused too
    (``both_refused``, after the first), the venue still carries the 90,000
    stop, and its row is the live owner again.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, f"refused-modify-overtaken-{order}")
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    mid = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=93000.0)
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_120_000, sl_price=95000.0)

    async def race() -> list:
        first_answered = asyncio.Event()
        second_out = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await second_out.wait()
                if order == 'landed_first':
                    await first_answered.wait()
                now[0] += 500
                if order != 'landed_first':
                    first_answered.set()
                raise BybitAPIError("params error", ret_code=10001)
            second_out.set()
            if order != 'landed_first':
                await first_answered.wait()
            now[0] += 100
            if order == 'landed_first':
                first_answered.set()
            if order == 'both_refused':
                raise BybitAPIError("params error", ret_code=10001)
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive(before, after):
            try:
                return await plugin.modify_exit(before, after)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive(old, mid))
        await asyncio.sleep(0)
        now[0] += 1_000
        second = asyncio.create_task(drive(mid, new))
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    owners = _active_netting_ownership_rows(plugin)
    if order == 'both_refused':
        assert isinstance(second, BracketAttachAfterFillRejectedError)
        assert [(row.extras or {}).get('bracket_own_sl') for row in owners] == [90000.0]
    else:
        assert not isinstance(second, BaseException)
        assert [(row.extras or {}).get('bracket_own_sl') for row in owners] == [95000.0]


def __test_bybit_late_zero_position_reject_of_a_gone_positions_attach_keeps_its_reused_row__(
        tmp_path, monkeypatch):
    """A gone position's attach is refused as a zero position after a re-attach of its row landed.

    ``Trail-X`` attaches; while its write is out the position goes flat and
    an identical dispatch of the exit (the same ownership row) attaches on
    the next position, which lands. The old write's zero-position refusal
    arrives last: the row is the later write's now, so it stays live.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "late-zero-reject-reused-row")
    envelope = _trail_exit_envelope()

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                now[0] += 500
                raise BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001)
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive():
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive())
        await asyncio.sleep(0)
        now[0] += 1_000
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        now[0] += 1_000
        second = asyncio.create_task(drive())
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert isinstance(first, BracketAttachAfterFillRejectedError)
    assert not isinstance(second, BaseException)
    assert [row.pine_entry_id for row in _active_netting_ownership_rows(plugin)] == ['Trail-X']


def __test_helper_superseding_fire_verdicts(plugin, t0_ms: int, offsets) -> dict:
    """The verdict of a ``Trail-X`` stop-loss fire ``offset`` ms after ``t0_ms``, by offset.

    ``'claimed'`` when the fire books ``Trail-X``, else the verdict's note.
    """
    rows = plugin._bracket_ownership_rows()
    verdicts = {}
    for offset in offsets:
        fire = __test_helper_netting_stop_fire(f"fire-{offset}", t0_ms + offset)
        verdict = plugin._venue_stop_verdict(fire, plugin._market, 'sell', LegType.STOP_LOSS,
                                             t0_ms + offset, rows)
        verdicts[offset] = ('claimed' if [claim[0] for claim in verdict.claims] == ['Trail-X']
                            else verdict.note)
    return verdicts


def __test_bybit_zero_position_reject_of_a_superseding_attach_keeps_the_old_stop_until_the_reject__(
        tmp_path, monkeypatch):
    """A superseding attach the venue refuses as a zero position ends the old stop at the reject.

    The venue answers three seconds after the write left that the position
    is flat: until then it carried the old stop, so a fire of it while the
    write was out (and within the venue clock bound after the reject) is
    the exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[
        {}, BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001)])
    _attach_store(plugin, tmp_path, "zero-reject-superseding")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    t0_ms = now[0]
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now, 3_000)
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=95000.0)))
    monkeypatch.setattr(events_module, 'epoch_time', lambda: (t0_ms + 600_000) / 1000)

    assert __test_helper_superseding_fire_verdicts(plugin, t0_ms, (1, 1_500, 2_999, 3_001, 8_000)) \
        == {1: 'claimed', 1_500: 'claimed', 2_999: 'claimed', 3_001: 'claimed', 8_000: 'claimed'}


def __test_bybit_bare_proof_during_a_refused_superseding_attach_ends_the_old_stop_at_the_proof__(
        tmp_path, monkeypatch):
    """A bare proof while a refused superseding attach was out ends the superseded stop at the proof.

    The flat sweep proves the position bare 1.5 s after the write left; the
    write is refused 1.5 s later. Fires before the proof are the old stop's,
    and so are those within the venue clock lead bound after it: the venue
    may have taken the bare position later, and no other stop could carry
    the field. Fires past that bound are no stop of the run's, where the
    state before the write would claim them forever.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "bare-race-superseding")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    t0_ms = now[0]
    original_call = plugin._call

    proved: list[int] = []

    async def call(endpoint, params=None, *, method='get', body=None, auth=False):
        if endpoint == '/v5/position/trading-stop':
            now[0] += 1_500
            proved.append(now[0])
            plugin._venue_proved_bare(0)
            now[0] += 1_500
            raise BybitAPIError("params error", ret_code=10001)
        return await original_call(endpoint, params, method=method, body=body, auth=auth)

    monkeypatch.setattr(plugin, '_call', call)
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=95000.0)))
    monkeypatch.setattr(events_module, 'epoch_time', lambda: (t0_ms + 600_000) / 1000)

    assert __test_helper_superseding_fire_verdicts(plugin, t0_ms, (1, 1_000, 1_400)) == {
        1: 'claimed', 1_000: 'claimed', 1_400: 'claimed'}
    assert __test_helper_superseding_fire_verdicts(
        plugin, proved[0], (1, 9_999, 10_000, 60_000)) == {
        1: 'claimed', 9_999: 'claimed', 10_000: 'no_row', 60_000: 'no_row'}


def __test_bybit_refused_attach_keeps_the_row_a_later_identical_attach_landed__(
        tmp_path, monkeypatch):
    """Two identical dispatches of an exit: the later one lands, then the earlier one is refused.

    The venue carries the later write's stop: the refused write must not
    release the ownership row that write landed, and a fire of the stop
    afterwards is the exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "redrive-refused")
    envelope = _trail_exit_envelope()

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                now[0] += 500
                raise BybitAPIError("params error", ret_code=10001)
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive():
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive())
        await asyncio.sleep(0)
        second = asyncio.create_task(drive())
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    assert not isinstance(second, BaseException)
    assert len(_active_netting_ownership_rows(plugin)) == 1
    fire_ms = now[0] + 5_000
    monkeypatch.setattr(events_module, 'epoch_time', lambda: (fire_ms + 1_000) / 1000)
    assert __test_helper_superseding_fire_verdicts(plugin, fire_ms, (0,)) == {0: 'claimed'}


def __test_bybit_landed_attach_keeps_the_row_an_earlier_identical_attach_refused__(
        tmp_path, monkeypatch):
    """Two identical dispatches of an exit: the earlier one is refused, then the later one lands.

    The refusal arrives while the later write is still out: the venue
    carries the later write's stop once it lands, so the ownership row must
    be live afterwards, and a fire of the stop is the exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "refused-then-landed")
    envelope = _trail_exit_envelope()

    async def race() -> list:
        later_out = asyncio.Event()
        refused = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await later_out.wait()
                now[0] += 100
                refused.set()
                raise BybitAPIError("params error", ret_code=10001)
            later_out.set()
            await refused.wait()
            now[0] += 500
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive():
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive())
        await asyncio.sleep(0)
        second = asyncio.create_task(drive())
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    assert not isinstance(second, BaseException)
    assert len(_active_netting_ownership_rows(plugin)) == 1
    fire_ms = now[0] + 5_000
    monkeypatch.setattr(events_module, 'epoch_time', lambda: (fire_ms + 1_000) / 1000)
    assert __test_helper_superseding_fire_verdicts(plugin, fire_ms, (0,)) == {0: 'claimed'}


def __test_bybit_late_zero_position_reject_of_a_gone_positions_attach_keeps_the_next_stop__(
        tmp_path, monkeypatch):
    """A gone position's attach is refused as a zero position after the next position's attach landed.

    ``Trail-X`` attaches on the first position; while its write is out the
    position goes flat (a flat view: bare, the guard forgets the key) and
    the next position's exit ``Trail-Y`` attaches its 95,000 stop, which
    lands. The old write's zero-position refusal arrives last: it proves only
    that the old position is gone, not that the position the venue holds now
    is bare, so a later fire of the stop is ``Trail-Y``'s own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "late-zero-reject-next-attach")
    old = _trail_exit_envelope()
    new = _trail_exit_envelope(pine_id='Trail-Y', sl_price=95000.0,
                               bar_ts_ms=1_752_600_060_000)

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                now[0] += 500
                raise BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001)
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive(envelope):
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive(old))
        await asyncio.sleep(0)
        now[0] += 1_000
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        now[0] += 1_000
        second = asyncio.create_task(drive(new))
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert isinstance(first, BracketAttachAfterFillRejectedError)
    assert not isinstance(second, BaseException)
    assert [row.pine_entry_id for row in _active_netting_ownership_rows(plugin)] == ['Trail-Y']
    newest = plugin._trading_stop_write_records()['0']['writes'][-1]
    assert newest[3:6] == [True, True, True]
    fire_ms = now[0] + 60_000
    monkeypatch.setattr(events_module, 'epoch_time', lambda: (fire_ms + 1_000) / 1000)
    fire = __test_helper_netting_stop_fire("fire-next", fire_ms)
    verdict = plugin._venue_stop_verdict(fire, plugin._market, 'sell', LegType.STOP_LOSS,
                                         fire_ms, plugin._bracket_ownership_rows())
    assert [claim[0] for claim in verdict.claims] == ['Trail-Y']


def __test_bybit_late_zero_position_reject_of_a_gone_positions_clear_keeps_the_next_stop__(
        tmp_path, monkeypatch):
    """A gone position's clear is refused as a zero position after the next position's attach landed.

    ``Trail-X`` stands on the first position and is cancelled; while the
    clear is out the position goes flat (a flat view: bare, the guard forgets
    the key) and the next position's exit ``Trail-Y`` attaches its 95,000
    stop, which lands. The clear's zero-position refusal arrives last: the
    cancel is done, the clear took nothing off and proves nothing of the
    position the venue holds now, so a later fire of the stop is
    ``Trail-Y``'s own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "late-zero-reject-next-clear")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 600_000
    new = _trail_exit_envelope(pine_id='Trail-Y', sl_price=95000.0,
                               bar_ts_ms=1_752_600_120_000)
    cancel = DispatchEnvelope(
        intent=CancelIntent(pine_id='Trail-X', symbol='BTCUSDT', from_entry='Long'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                now[0] += 500
                raise BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001)
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)
        first = asyncio.create_task(plugin.execute_cancel(cancel))
        await asyncio.sleep(0)
        now[0] += 1_000
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        now[0] += 1_000
        second = asyncio.create_task(plugin.execute_exit(new))
        return await asyncio.gather(first, second)

    cancelled, _ = asyncio.run(race())
    assert cancelled is True
    assert [row.pine_entry_id for row in _active_netting_ownership_rows(plugin)] == ['Trail-Y']
    newest = plugin._trading_stop_write_records()['0']['writes'][-1]
    assert newest[3:6] == [True, True, True]
    fire_ms = now[0] + 60_000
    monkeypatch.setattr(events_module, 'epoch_time', lambda: (fire_ms + 1_000) / 1000)
    fire = __test_helper_netting_stop_fire("fire-next", fire_ms)
    verdict = plugin._venue_stop_verdict(fire, plugin._market, 'sell', LegType.STOP_LOSS,
                                         fire_ms, plugin._bracket_ownership_rows())
    assert [claim[0] for claim in verdict.claims] == ['Trail-Y']


@pytest.mark.parametrize('answer', ['not_modified', 'landed'])
def __test_bybit_late_answer_of_a_gone_positions_clear_keeps_the_next_stop__(
        tmp_path, monkeypatch, answer):
    """A gone position's clear is answered after the next position's attach landed.

    ``Trail-X`` stands on the first position and is cancelled; while the
    clear is out the position goes flat (a flat view: bare, the guard forgets
    the key) and the next position's exit ``Trail-Y`` attaches its 95,000
    stop, which lands. The clear's answer ("not modified", or taken) arrives
    last: it answers a write of the gone position, so the guard keeps the
    ``Trail-Y`` stop as what the position carries, no bare proof follows the
    ``Trail-Y`` write in the history, and the cancel is done.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, f"late-{answer}-next-clear")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 600_000
    new = _trail_exit_envelope(pine_id='Trail-Y', sl_price=95000.0,
                               bar_ts_ms=1_752_600_120_000)
    cancel = DispatchEnvelope(
        intent=CancelIntent(pine_id='Trail-X', symbol='BTCUSDT', from_entry='Long'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                now[0] += 500
                if answer == 'not_modified':
                    raise BybitAPIError("not modified", ret_code=34040)
                return {}
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)
        first = asyncio.create_task(plugin.execute_cancel(cancel))
        await asyncio.sleep(0)
        now[0] += 1_000
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        now[0] += 1_000
        second = asyncio.create_task(plugin.execute_exit(new))
        return await asyncio.gather(first, second)

    cancelled, _ = asyncio.run(race())
    assert cancelled is True
    assert [row.pine_entry_id for row in _active_netting_ownership_rows(plugin)] == ['Trail-Y']
    newest = plugin._trading_stop_write_records()['0']['writes'][-1]
    assert newest[3:6] == [True, True, True]
    guarded = plugin._protection_guard()._entries[trading_stop_key(0)].confirmed_levels()
    assert guarded is not None and guarded.stop == 95000.0
    if answer == 'not_modified':
        fire_ms = now[0] + 60_000
        monkeypatch.setattr(events_module, 'epoch_time', lambda: (fire_ms + 1_000) / 1000)
        fire = __test_helper_netting_stop_fire("fire-next", fire_ms)
        verdict = plugin._venue_stop_verdict(fire, plugin._market, 'sell', LegType.STOP_LOSS,
                                             fire_ms, plugin._bracket_ownership_rows())
        assert [claim[0] for claim in verdict.claims] == ['Trail-Y']


def __test_bybit_late_landing_of_a_gone_positions_attach_keeps_the_next_positions_state__(
        tmp_path, monkeypatch):
    """A gone position's attach is answered as taken after the next position's attach landed.

    ``Trail-X`` (stop 90,000) attaches on the first position; while its
    write is out the position goes flat and the next position's ``Trail-Y``
    attaches its 95,000 stop, which lands. The old write's success arrives
    last: the venue took it on a position that may be either one, so the
    position's trading stop is no longer known to be the old write's
    levels, and the guard keeps ``Trail-Y``'s.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "late-landing-next-attach")
    old = _trail_exit_envelope()
    new = _trail_exit_envelope(pine_id='Trail-Y', sl_price=95000.0,
                               bar_ts_ms=1_752_600_060_000)

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                now[0] += 500
                return {}
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)
        first = asyncio.create_task(plugin.execute_exit(old))
        await asyncio.sleep(0)
        now[0] += 1_000
        plugin._venue_proved_bare(0)
        plugin._forget_protection(trading_stop_key(0))
        now[0] += 1_000
        second = asyncio.create_task(plugin.execute_exit(new))
        return await asyncio.gather(first, second)

    asyncio.run(race())
    layers = plugin._trading_stop_layers_map()[0]
    assert layers.owner[1] == 95000.0
    assert layers.landed is None or layers.landed[1] == 95000.0
    guarded = plugin._protection_guard()._entries[trading_stop_key(0)].confirmed_levels()
    assert guarded is not None and guarded.stop == 95000.0


@pytest.mark.parametrize('case', ['gone', 'superseded'])
def __test_bybit_ambiguous_attach_overtaken_by_a_later_attach_is_not_sent_again__(
        tmp_path, monkeypatch, case):
    """An attach of unknown outcome that a later attach overtook is neither resent nor defended.

    ``Trail-X`` (stop 90,000) attaches; its write ends in a server-side
    failure, answered only after ``Trail-Y``'s 95,000 attach landed — on
    the next position once the first went flat (``gone``), or on the same
    position (``superseded``). The later write decides what the position
    carries: resending the old levels would replace the stop the venue
    holds now, and a defensive close would close the position ``Trail-Y``
    protects. So no third write leaves, and the old attach raises no
    reject the engine answers with a close.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, f"ambiguous-overtaken-{case}")
    old = _trail_exit_envelope()
    new = _trail_exit_envelope(pine_id='Trail-Y', sl_price=95000.0,
                               bar_ts_ms=1_752_600_060_000)
    stops: list[str] = []

    async def race() -> list:
        landed = asyncio.Event()

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            stops.append(str((body or {}).get('stopLoss')))
            if len(stops) == 1:
                await landed.wait()
                now[0] += 500
                raise BybitAPIError("Server Timeout", ret_code=10000)
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive(envelope):
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive(old))
        await asyncio.sleep(0)
        now[0] += 1_000
        if case == 'gone':
            plugin._venue_proved_bare(0)
            plugin._forget_protection(trading_stop_key(0))
            now[0] += 1_000
        second = asyncio.create_task(drive(new))
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert stops == ['90000', '95000']
    assert not isinstance(second, BaseException)
    assert not (isinstance(first, BracketAttachAfterFillRejectedError) and first.qty > 0)


@pytest.mark.parametrize('answer', ['landed', 'not_modified'])
def __test_bybit_late_answer_of_an_overtaken_clear_keeps_the_later_stop__(
        tmp_path, monkeypatch, answer):
    """A clear of the live position is answered after a later attach of the same position landed.

    ``Trail-X`` stands at 90,000 and is cancelled; while the clear is out,
    ``Trail-Y`` attaches its 95,000 stop on the same position, which lands.
    The clear's answer (taken, or "not modified") arrives last: the venue
    may have applied the two writes in either order, so the position is not
    known to be bare. The guard keeps the ``Trail-Y`` stop as what the
    position carries, the layers do not record a bare landing, and no bare
    proof follows the ``Trail-Y`` write in the history.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, f"late-{answer}-overtaken-clear")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 600_000
    new = _trail_exit_envelope(pine_id='Trail-Y', sl_price=95000.0,
                               bar_ts_ms=1_752_600_120_000)
    cancel = DispatchEnvelope(
        intent=CancelIntent(pine_id='Trail-X', symbol='BTCUSDT', from_entry='Long'),
        run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
    )

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                now[0] += 500
                if answer == 'not_modified':
                    raise BybitAPIError("not modified", ret_code=34040)
                return {}
            now[0] += 100
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)
        first = asyncio.create_task(plugin.execute_cancel(cancel))
        await asyncio.sleep(0)
        now[0] += 1_000
        second = asyncio.create_task(plugin.execute_exit(new))
        return await asyncio.gather(first, second)

    cancelled, _ = asyncio.run(race())
    assert cancelled is True
    assert [row.pine_entry_id for row in _active_netting_ownership_rows(plugin)] == ['Trail-Y']
    guarded = plugin._protection_guard()._entries[trading_stop_key(0)].confirmed_levels()
    assert guarded is not None and guarded.stop == 95000.0
    landed_levels = plugin._trading_stop_layers_map()[0].landed
    assert landed_levels is None or landed_levels[1] == 95000.0
    newest = plugin._trading_stop_write_records()['0']['writes'][-1]
    assert newest[3:6] == [True, True, True]


def __test_bybit_attach_overtaken_during_its_final_readback_raises_no_defensive_reject__(
        tmp_path, monkeypatch):
    """An ambiguous attach whose retry landed is overtaken while its final readback is out.

    ``Trail-X`` (stop 90,000) ends in a server-side failure; the readback
    does not show it, so it is sent again and that retry lands. While the
    final readback is out, ``Trail-Y`` attaches its 95,000 stop, which
    lands, and the readback shows what ``Trail-Y`` left. The later write
    decides what the position carries: the old attach raises no reject the
    engine would answer with a defensive close of the position ``Trail-Y``
    protects.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "overtaken-final-readback")
    old = _trail_exit_envelope()
    new = _trail_exit_envelope(pine_id='Trail-Y', sl_price=95000.0,
                               bar_ts_ms=1_752_600_060_000)
    stops: list[str] = []

    async def race() -> list:
        final_read = asyncio.Event()
        landed = asyncio.Event()
        reads = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint == '/v5/position/list':
                reads[0] += 1
                if reads[0] == 2:
                    final_read.set()
                    await landed.wait()
                return {}
            if endpoint != '/v5/position/trading-stop':
                return {}
            stops.append(str((body or {}).get('stopLoss')))
            now[0] += 100
            if len(stops) == 1:
                raise BybitAPIError("Server Timeout", ret_code=10000)
            if len(stops) == 3:
                landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive(envelope):
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive(old))
        await final_read.wait()
        second = asyncio.create_task(drive(new))
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert stops == ['90000', '90000', '95000']
    assert not isinstance(second, BaseException)
    assert not (isinstance(first, BracketAttachAfterFillRejectedError) and first.qty > 0)


def __test_bybit_attach_overtaken_before_its_resend_leaves_sends_nothing__(
        tmp_path, monkeypatch):
    """An ambiguous attach is overtaken while its resend waits for a fail-safe write.

    ``Trail-X`` (stop 90,000) ends in a server-side failure and the readback
    does not show it. Its resend waits for a fail-safe write of the position
    in progress. A later exit write that found no fail-safe write in
    progress (it started between the lock's release and the resend's
    resumption) takes the owner layer over first, simulated here by its
    merge. The resend leaves no request: it would replace the stop the later
    write sets with obsolete levels.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "overtaken-before-resend")
    stops: list[str] = []
    lock = plugin._trading_stop_lock(0)

    async def race() -> object:
        read = asyncio.Event()

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint == '/v5/position/list':
                if not read.is_set():
                    # A fail-safe write of the position starts while the readback is out.
                    await lock.acquire()
                    read.set()
                return {}
            if endpoint != '/v5/position/trading-stop':
                return {}
            stops.append(str((body or {}).get('stopLoss')))
            now[0] += 100
            if len(stops) == 1:
                raise BybitAPIError("Server Timeout", ret_code=10000)
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive():
            try:
                return await plugin.execute_exit(_trail_exit_envelope())
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive())
        await read.wait()
        for _ in range(5):
            await asyncio.sleep(0)
        plugin._owner_trading_stop(0, plugin._market, (110000.0, 95000.0, 5.0),
                                   protects='buy', row_coid=None)
        lock.release()
        return await first

    first = asyncio.run(race())
    assert stops == ['90000']
    assert not (isinstance(first, BracketAttachAfterFillRejectedError) and first.qty > 0)


@pytest.mark.parametrize('case', ['overtaken', 'position_went'])
def __test_bybit_overtaken_trading_stop_write_is_not_re_signed_after_an_expired_timestamp__(
        tmp_path, monkeypatch, case):
    """An exit write overtaken while its timestamp was rejected is not sent again, nor defended.

    ``Trail-X`` stands at 90,000. A modify to 93,000 is out when a second
    modify to 95,000 (another dispatch id) takes the trading stop over and
    lands (``overtaken``), or the run sees the position go
    (``position_went``); then the venue answers the 93,000 write ``10002``
    (timestamp outside the receive window: nothing processed). The
    transport's re-sign would put 93,000 back over the landed 95,000 stop, or
    on the next position, so the write's gate refuses the retry; the 95,000
    write's own gate allowed one. The refusal of the old write decides
    nothing of the position the venue holds now: it raises no reject the
    engine would answer with a defensive close.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, f"expired-{case}")
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    mid = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=93000.0)
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_120_000, sl_price=95000.0)
    gates: dict[str, bool] = {}

    async def race() -> object:
        first_out = asyncio.Event()
        decided = asyncio.Event()

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            gate = rest_module._TIMESTAMP_RETRY_GATE.get()
            assert gate is not None
            if (body or {}).get('stopLoss') == '93000':
                first_out.set()
                await asyncio.wait_for(decided.wait(), 5)
                gates['vetoed'] = gate()
                raise BybitAPIError("invalid request timestamp", ret_code=10002)
            gates['newer'] = gate()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive():
            try:
                return await plugin.modify_exit(old, mid)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive())
        await asyncio.wait_for(first_out.wait(), 5)
        now[0] += 1_000
        if case == 'overtaken':
            await plugin.modify_exit(mid, new)
        else:
            plugin._venue_proved_bare(0)
            plugin._forget_protection(trading_stop_key(0))
        decided.set()
        return await first

    first = asyncio.run(race())
    assert gates == ({'newer': True, 'vetoed': False} if case == 'overtaken'
                     else {'vetoed': False})
    assert not (isinstance(first, BracketAttachAfterFillRejectedError) and first.qty > 0)


def __test_bybit_cancelled_takeover_drops_the_put_backs_deferred_to_it__(tmp_path, monkeypatch):
    """A takeover whose attach is cancelled leaves no put-back deferred to it behind.

    ``Trail-X`` stands at 90,000. A modify to 93,000 supersedes its row and
    a second modify to 95,000 (another dispatch id) supersedes the 93,000
    row while that write is out. The first modify is refused: its put-back
    waits for the second's outcome. The second's attach is then cancelled
    (its outcome unknown): nothing puts the rows back, and nothing of the
    deferral stays behind.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "cancelled-takeover")
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    mid = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=93000.0)
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_120_000, sl_price=95000.0)

    async def race() -> object:
        second_out = asyncio.Event()
        never = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await second_out.wait()
                now[0] += 500
                raise BybitAPIError("params error", ret_code=10001)
            second_out.set()
            await never.wait()
            return {}

        monkeypatch.setattr(plugin, '_call', call)
        first = asyncio.create_task(plugin.modify_exit(old, mid))
        await asyncio.sleep(0)
        now[0] += 1_000
        second = asyncio.create_task(plugin.modify_exit(mid, new))
        await first
        assert plugin._netting_deferred_put_backs
        second.cancel()
        with pytest.raises(asyncio.CancelledError):
            await second
        return None

    asyncio.run(race())
    assert plugin._netting_deferred_put_backs == {}
    assert plugin._netting_attaches_out == {}


def __test_helper_takeover_chain_race(plugin, monkeypatch, now, second_ends) -> tuple:
    """``Trail-X`` at 90,000 superseded by a 93,000 and a 95,000 modify under other dispatch ids.

    The 93,000 write is refused while the 95,000 one is out, so its
    put-back waits for the 95,000 write; that write then ends as
    ``second_ends`` raises (with every later request failing on the
    transport). Returns the 90,000 row, its levels, the 95,000 envelope and
    what the 95,000 modify raised.
    """
    __test_helper_inline_market_lookups(monkeypatch)
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    base = _active_netting_ownership_rows(plugin)[0]
    base_levels = plugin._sent_owner_levels(base, plugin._market)
    now[0] += 600_000
    mid = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=93000.0)
    new = _trail_exit_envelope(bar_ts_ms=1_752_600_120_000, sl_price=95000.0)

    async def race() -> BaseException | None:
        second_out = asyncio.Event()
        first_refused = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if first_refused.is_set() and sent[0] >= 2:
                now[0] += 2_000
                raise BybitConnectionError("network down")
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await second_out.wait()
                now[0] += 500
                raise BybitAPIError("params error", ret_code=10001)
            second_out.set()
            await first_refused.wait()
            raise second_ends()

        monkeypatch.setattr(plugin, '_call', call)
        first = asyncio.create_task(plugin.modify_exit(old, mid))
        await asyncio.sleep(0)
        now[0] += 1_000
        second = asyncio.create_task(plugin.modify_exit(mid, new))
        await first
        assert plugin._netting_deferred_put_backs
        first_refused.set()
        try:
            await second
        except BaseException as exc:  # noqa: BLE001 - the caller judges the ending
            return exc
        return None

    return base, base_levels, new, asyncio.run(race())


def __test_helper_view_of_the_90000_stop(plugin, read_ms: int,
                                         read_mono: float | None = None) -> None:
    """A position snapshot read at ``read_ms`` showing the ``Trail-X`` stop at 90,000.

    ``read_mono`` is the monotonic clock at the read's start; the clock's
    current reading by default.
    """
    plugin._observe_position_rows(
        [_position_row(size='0.002', side='Buy', takeProfit='110000', stopLoss='90000',
                       trailingStop='5')],
        plugin._market, read_started_at=read_ms / 1000,
        read_started_mono=plugin_module.monotonic() if read_mono is None else read_mono)


def __test_helper_assert_given_back(plugin, base, base_levels, replaced: str,
                                    read_ms: int) -> None:
    """``Trail-X``'s 90,000 stop owns the position from the snapshot on; nothing of the past is erased."""
    rows = _active_netting_ownership_rows(plugin)
    assert [row.client_order_id for row in rows] == [base.client_order_id]
    assert bracket_stood_since_ms(rows[0]) >= read_ms
    assert plugin._owner_layer_levels(0) == base_levels
    records = plugin._bracket_handover_records()
    assert len(records) == 2
    assert all(record['until_ms'] >= read_ms for record in records.values())
    assert any(write.answered_ms is None for write in trading_stop_writes(
        plugin._trading_stop_write_records().get('0')))
    row = plugin.store_ctx.get_order(replaced)
    assert row is not None and bracket_stood_until_ms(row) >= read_ms


@pytest.mark.parametrize(('read_after_ms', 'given_back'), [
    (VENUE_CLOCK_LEAD_MAX_MS + VENUE_CLOCK_TRAIL_MAX_MS, True),
    (VENUE_CLOCK_LEAD_MAX_MS, False),
])
def __test_bybit_snapshot_after_a_restart_gives_the_stop_back_over_a_crashed_takeover_chain__(
        tmp_path, monkeypatch, read_after_ms, given_back):
    """A snapshot showing the stop a crashed takeover chain replaced gives the position back to it.

    The 93,000 modify is refused while the 95,000 one is out, so its
    put-back waits for the 95,000 write, and the process dies with that
    write in flight. After the restart the 95,000 re-drive is refused too:
    that says nothing of the write the crash cut short, which may have
    landed, so its row stays as that write left it. A position snapshot read
    once that write can no longer reach the venue (the earlier process
    signed nothing after the restart) shows the 90,000 stop and none of the
    replacements' levels: that stop stands now and no replacement's does.
    The 90,000 exit owns the position from then on, the owner layer asks for
    its levels and the handovers end, while the crashed write stays in the
    history (it may have stood before the snapshot). A snapshot read while
    a write the earlier process signed could still land changes nothing.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    __test_helper_pin_monotonic(monkeypatch, now)
    plugin, store, identity = __test_helper_open_probe_run(
        tmp_path, f"crashed-takeover-chain-{given_back}")

    class ProcessDied(BaseException):
        """The process ended with a request in flight."""

    base, base_levels, new, ended = __test_helper_takeover_chain_race(
        plugin, monkeypatch, now, ProcessDied)
    assert isinstance(ended, ProcessDied)
    fresh = __test_helper_restart(plugin, store, identity)
    now[0] += 3_000
    fresh._process_started_ms = now[0]
    fresh._process_started_mono = plugin_module.monotonic()

    async def refused(endpoint, params=None, *, method='get', body=None, auth=False):
        if endpoint == '/v5/position/trading-stop':
            raise BybitAPIError("params error", ret_code=10001)
        return {}

    monkeypatch.setattr(fresh, '_call', refused)
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(fresh.execute_exit(new))
    [crashed] = _active_netting_ownership_rows(fresh)
    crashed_levels = fresh._sent_owner_levels(crashed, fresh._market)
    assert crashed.client_order_id != base.client_order_id
    assert fresh._owner_layer_levels(0) == crashed_levels

    signed_by = max(fresh._process_started_ms,
                    int(fresh._protection_writes[trading_stop_key(0)][1] * 1000))
    read_ms = signed_by + read_after_ms
    now[0] = read_ms
    __test_helper_view_of_the_90000_stop(fresh, read_ms)

    if given_back:
        __test_helper_assert_given_back(fresh, base, base_levels, crashed.client_order_id,
                                        read_ms)
        return
    assert [row.client_order_id for row in _active_netting_ownership_rows(fresh)] \
        == [crashed.client_order_id]
    assert fresh._owner_layer_levels(0) == crashed_levels
    assert [record['until_ms'] for record in fresh._bracket_handover_records().values()] \
        == [None, None]


@pytest.mark.parametrize('read_from', ['last_settlement', 'first_send', 'wall_stepped',
                                       'wall_stepped_back_in_read'])
def __test_bybit_snapshot_gives_the_stop_back_over_a_takeover_chain_of_unknown_outcome__(
        tmp_path, monkeypatch, read_from):
    """A snapshot showing the stop a takeover chain of unknown outcome replaced gives the position back to it.

    The 93,000 modify is refused while the 95,000 one is out; the 95,000
    write, its readback and its resend all fail, so its outcome stays
    unknown and nothing is put back. A position snapshot read once the
    resend can no longer reach the venue shows the 90,000 stop and none of
    the replacements' levels: the 90,000 exit owns the position from then
    on, while the write of unknown outcome stays in the history. The resend
    left after the write's first send: a snapshot read the venue clock
    bound after that first send changes nothing. Nor does one whose read
    the wall clock dates that late only because it stepped forward
    (``wall_stepped``): no time passed, and the resend may still land. Nor
    does it when the wall clock steps back while that read is out
    (``wall_stepped_back_in_read``): the read started before the bound
    passed, however late it ends.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    stepped = __test_helper_pin_monotonic(monkeypatch, now)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, f"unknown-takeover-chain-{read_from}")
    plugin._process_started_ms = now[0]
    plugin._process_started_mono = plugin_module.monotonic()
    base, base_levels, _new, ended = __test_helper_takeover_chain_race(
        plugin, monkeypatch, now, lambda: BybitAPIError("Server Timeout", ret_code=10000))
    assert isinstance(ended, BracketAttachAfterFillRejectedError)
    assert plugin._netting_deferred_put_backs == {}
    [unknown] = _active_netting_ownership_rows(plugin)
    assert unknown.client_order_id != base.client_order_id

    bound = VENUE_CLOCK_LEAD_MAX_MS + VENUE_CLOCK_TRAIL_MAX_MS
    if read_from == 'first_send':
        read_ms = max(write.last_sent_ms for write in trading_stop_writes(
            plugin._trading_stop_write_records().get('0')) if write.answered_ms is None) + bound
    else:
        read_ms = int(plugin._protection_writes[trading_stop_key(0)][1] * 1000) + bound
    if read_from in ('wall_stepped', 'wall_stepped_back_in_read'):
        stepped[0] += max(0, read_ms - now[0])
    now[0] = max(now[0], read_ms)
    read_mono = plugin_module.monotonic()
    if read_from == 'wall_stepped_back_in_read':
        # While the read is out, the time the forward step skipped passes and
        # the wall clock steps back by as much: it shows the read's start
        # again, and the monotonic clock the full bound since the settlement.
        stepped[0] = 0
    __test_helper_view_of_the_90000_stop(plugin, read_ms, read_mono)

    if read_from == 'last_settlement':
        __test_helper_assert_given_back(plugin, base, base_levels, unknown.client_order_id,
                                        read_ms)
        return
    assert [row.client_order_id for row in _active_netting_ownership_rows(plugin)] \
        == [unknown.client_order_id]


def __test_bybit_two_refused_identical_attaches_put_back_the_state_before_both__(
        tmp_path, monkeypatch):
    """Two identical dispatches of a fresh exit, both refused, the earlier one first.

    Neither write took effect: no ownership row of the exit stays live,
    though the later attach found the row the earlier one wrote.
    """
    __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "both-refused")
    envelope = _trail_exit_envelope()

    async def race() -> list:
        later_out = asyncio.Event()
        refused = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await later_out.wait()
                refused.set()
                raise BybitAPIError("params error", ret_code=10001)
            later_out.set()
            await refused.wait()
            raise BybitAPIError("params error", ret_code=10001)

        monkeypatch.setattr(plugin, '_call', call)

        async def drive():
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive())
        await asyncio.sleep(0)
        second = asyncio.create_task(drive())
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    assert isinstance(second, BracketAttachAfterFillRejectedError)
    assert _active_netting_ownership_rows(plugin) == []
    assert plugin._netting_attaches_out == {}
    assert plugin._netting_attach_rollbacks == {}


def __test_bybit_refused_attach_keeps_the_row_a_later_attach_of_unknown_outcome_wrote__(
        tmp_path, monkeypatch):
    """Two identical dispatches of a fresh exit: the later one ends of unknown outcome, then the earlier one is refused.

    The later write, its readback and its retry all fail on the transport:
    the venue may carry its stop. The earlier write's refusal arriving
    afterwards must not put back the state before both, so the ownership row
    stays live.
    """
    __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, "unknown-then-refused")
    envelope = _trail_exit_envelope()

    async def race() -> list:
        later_done = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                raise BybitConnectionError("HTTP 503")
            sent[0] += 1
            if sent[0] == 1:
                await later_done.wait()
                raise BybitAPIError("params error", ret_code=10001)
            raise BybitConnectionError("HTTP 503")

        monkeypatch.setattr(plugin, '_call', call)

        async def drive(done: asyncio.Event | None = None):
            try:
                return await plugin.execute_exit(envelope)
            except BracketAttachAfterFillRejectedError as exc:
                return exc
            finally:
                if done is not None:
                    done.set()

        first = asyncio.create_task(drive())
        await asyncio.sleep(0)
        second = asyncio.create_task(drive(later_done))
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    assert isinstance(second, BracketAttachAfterFillRejectedError)
    assert second.qty == 0.002
    assert len(_active_netting_ownership_rows(plugin)) == 1
    assert plugin._netting_attaches_out == {}
    assert plugin._netting_attach_landed == {}
    assert plugin._netting_attach_rollbacks == {}


def __test_bybit_refused_modify_sent_in_the_millisecond_of_the_attach_keeps_the_old_levels__(
        tmp_path, monkeypatch):
    """A modify the venue refused, sent in the same millisecond as the attach it modifies.

    The attach landed before the modify left: it is no later write of the
    row, so the refusal puts the row and the owner layer back on the
    attach's levels.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    sent_ms = now[0] + 1_000
    monkeypatch.setattr(execution_module, 'epoch_time', lambda: (sent_ms + 0.5) / 1000)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "same-ms-refused-modify")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    plugin._responses.append(BybitAPIError("params error", ret_code=10001))

    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(_trail_exit_envelope(),
                                       _trail_exit_envelope(sl_price=93000.0)))

    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_SL) == 90000.0
    assert plugin._owner_layer_levels(0)[1] == 90000.0


def __test_bybit_late_refusal_of_a_modify_keeps_the_levels_an_identical_retry_landed__(
        tmp_path, monkeypatch):
    """Two identical modifies of a stop from 90,000 to 95,000: the later one lands, then the earlier one is refused.

    The venue carries 95,000: the ownership row and the owner layer keep
    it, so the next merged write of the position sends 95,000, not the
    stop the refused modify replaced.
    """
    __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "refused-modify-after-retry")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    coid = _active_netting_ownership_rows(plugin)[0].client_order_id

    async def race() -> list:
        landed = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await landed.wait()
                raise BybitAPIError("params error", ret_code=10001)
            landed.set()
            return {}

        monkeypatch.setattr(plugin, '_call', call)

        async def drive():
            try:
                return await plugin.modify_exit(_trail_exit_envelope(),
                                                _trail_exit_envelope(sl_price=95000.0))
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive())
        await asyncio.sleep(0)
        second = asyncio.create_task(drive())
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    assert not isinstance(second, BaseException)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_SL) == 95000.0
    assert plugin._owner_layer_levels(0)[1] == 95000.0


def __test_bybit_refused_later_modify_gives_way_to_the_earlier_one_landing_after_it__(
        tmp_path, monkeypatch):
    """Two modifies of a 90,000 stop out at once: to 95,000 refused first, then to 93,000 landing.

    The 93,000 modify left first and the venue carries it: once it lands,
    the ownership row and the owner layer hold 93,000, not the 95,000 the
    refused modify wrote.
    """
    __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "later-modify-refused-first")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    coid = _active_netting_ownership_rows(plugin)[0].client_order_id

    async def race() -> list:
        refused = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await refused.wait()
                return {}
            refused.set()
            raise BybitAPIError("params error", ret_code=10001)

        monkeypatch.setattr(plugin, '_call', call)

        async def drive(sl_price: float):
            try:
                return await plugin.modify_exit(_trail_exit_envelope(),
                                                _trail_exit_envelope(sl_price=sl_price))
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive(93000.0))
        await asyncio.sleep(0)
        second = asyncio.create_task(drive(95000.0))
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    assert isinstance(second, BracketAttachAfterFillRejectedError)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_SL) == 93000.0
    assert plugin._owner_layer_levels(0)[1] == 93000.0
    assert plugin._netting_attaches_out == {}
    assert plugin._netting_attach_landed == {}
    assert plugin._netting_attach_rollbacks == {}


def __test_bybit_refused_later_modify_keeps_the_guard_record_of_the_earlier_one_landing__(
        tmp_path, monkeypatch):
    """Two modifies of a 90,000 stop out at once: to 95,000 refused first, then to 93,000 landing.

    The refused modify's rows are put back once the 93,000 modify landed,
    after the protection guard journalled that landing on the row: the
    journalled guard record keeps 93,000 confirmed with nothing unresolved,
    so a restart accepts no return to 90,000 as the run's own.
    """
    __test_helper_pin_clocks(monkeypatch)
    __test_helper_inline_market_lookups(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "later-modify-refused-guard-record")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    coid = _active_netting_ownership_rows(plugin)[0].client_order_id

    async def race() -> list:
        refused = asyncio.Event()
        sent = [0]

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            if endpoint != '/v5/position/trading-stop':
                return {}
            sent[0] += 1
            if sent[0] == 1:
                await refused.wait()
                return {}
            refused.set()
            raise BybitAPIError("params error", ret_code=10001)

        monkeypatch.setattr(plugin, '_call', call)

        async def drive(sl_price: float):
            try:
                return await plugin.modify_exit(_trail_exit_envelope(),
                                                _trail_exit_envelope(sl_price=sl_price))
            except BracketAttachAfterFillRejectedError as exc:
                return exc

        first = asyncio.create_task(drive(93000.0))
        await asyncio.sleep(0)
        second = asyncio.create_task(drive(95000.0))
        return await asyncio.gather(first, second)

    first, second = asyncio.run(race())
    assert not isinstance(first, BaseException)
    assert isinstance(second, BracketAttachAfterFillRejectedError)
    records = [(row.extras or {}).get(POSITION_PROTECTION_LEVELS_EXTRA)
               for row in plugin.store_ctx.iter_live_orders()]
    records = [record for record in records if record is not None]
    assert len(records) == 1
    record = records[0]
    writes = {gen: ProtectionLevels.from_list(levels) for gen, levels in record['writes']}
    assert writes[record['confirmed']].stop == 93000.0
    assert record['unresolved'] == []


def __test_helper_window_drain(fires: list[dict]):
    """A stand-in for the execution-history read returning the ``fires`` inside the window it is asked for."""

    async def drain(_market, start_ms: int, end_ms: int) -> tuple[list[dict], bool]:
        return [fire for fire in fires if start_ms <= int(fire['execTime']) <= end_ms], True

    return drain


def __test_helper_record_verdicts(plugin, monkeypatch) -> list[bool]:
    """Collect the ``ambiguous`` flag of every execution judged as no own order's."""
    entered: list[bool] = []
    monkeypatch.setattr(plugin, '_note_external_execution',
                        lambda _entry, _market, *, ambiguous: entered.append(ambiguous))
    return entered


def __test_helper_crashed_superseding_dispatch(tmp_path, monkeypatch, name: str):
    """A run whose process ended with a superseding dispatch's write in flight.

    The exit ``Trail-X`` stood as take-profit, stop-loss and trailing stop
    under one dispatch id; a write under another id superseded its row (the
    hand-over of :data:`~pynecore_bybit.helpers.BRACKET_HANDOVERS_EVENT`) and
    dropped the stop-loss. The core's own modify keeps the exit's pinned
    dispatch anchor and re-attaches the same row instead; this models only
    the plugin's ``supersedes`` hand-over. Returns ``(fresh plugin, old
    row)``, the fresh plugin a restarted process on the same run.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, name)
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first_coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    now[0] += 600_000

    class ProcessDied(BaseException):
        """The process ended with a request in flight."""

    async def died(*_args, **_kwargs):
        raise ProcessDied()

    monkeypatch.setattr(plugin, '_call', died)
    with pytest.raises(ProcessDied):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=None)))
    released = plugin.store_ctx.get_order(first_coid)
    assert released is not None and released.closed_ts_ms is not None
    return __test_helper_restart(plugin, store, identity), released


def __test_bybit_restart_adoption_reads_the_old_stop_fire_of_a_modify_in_flight_at_a_crash__(
        tmp_path, monkeypatch):
    """A fire of the stop a modify was replacing when the process died is the run's own.

    The core's modify re-attaches the exit's own row; the process died with
    that write in flight, so the row declares the new levels (no stop-loss)
    while the venue may still carry the old ones. A stop-loss fire stamped
    before the write left, never booked before the crash, is read by the
    restart adoption as the run's own; one stamped after it left may be the
    old stop's or none, and is left to the venue snapshot clamp.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, "same-anchor-crash")
    plugin.store_ctx.upsert_order(
        'entry-1', symbol='BTCUSDT', side='buy', qty=0.002, filled_qty=0.002,
        state='confirmed', intent_key='entry-1', pine_entry_id='Long',
        extras={'kind': ENTRY_KIND_POSITION})
    plugin._responses.append({})
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000

    class ProcessDied(BaseException):
        """The process ended with a request in flight."""

    async def died(*_args, **_kwargs):
        raise ProcessDied()

    monkeypatch.setattr(plugin, '_call', died)
    with pytest.raises(ProcessDied):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(sl_price=None)))
    sent_ms = __test_helper_attach_writes(
        plugin, _active_netting_ownership_rows(plugin)[0])[-1].sent_ms
    fresh = __test_helper_restart(plugin, store, identity)
    before = __test_helper_netting_stop_fire('before', sent_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1)
    after = __test_helper_netting_stop_fire('after', sent_ms + 30_000)
    now[0] += 600_000

    monkeypatch.setattr(fresh, '_drain_deriv_exec_window',
                        __test_helper_window_drain([before, after]))

    assert asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0])) == [before]


@pytest.mark.parametrize(('stamped', 'verdict'), [
    ('before_send', 'owned'),
    ('after_send', 'ambiguous'),
])
def __test_bybit_modify_old_stop_fire_while_the_replacement_is_in_flight_is_never_external__(
        tmp_path, monkeypatch, stamped, verdict):
    """The stop a modify replaces is never external while the venue may still carry it.

    The core's modify re-attaches the exit's own row (same dispatch anchor):
    the row declares the new levels before the write leaves, and the venue
    carries the old stop until it takes that write. A fire of the stop-loss
    field the re-attach drops, delivered while the write is in flight:
    stamped before the write left (beyond the venue clock bound) it is the
    exit's own; stamped after, it may be the old stop's or one set since the
    venue took the write, so it is ambiguous, never external.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, f"net-modify-in-flight-{stamped}")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    original_call = plugin._call
    entered = __test_helper_record_verdicts(plugin, monkeypatch)
    fired: list[list] = []

    async def call(endpoint, params=None, *, method='get', body=None, auth=False):
        if endpoint == '/v5/position/trading-stop' and not fired:
            row = _active_netting_ownership_rows(plugin)[0]
            sent_ms = __test_helper_attach_writes(plugin, row)[-1].sent_ms
            exec_ms = (sent_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1
                       if stamped == 'before_send' else sent_ms + 1_000)
            fired.append(plugin._translate_executions({
                'topic': 'execution', 'data': [__test_helper_netting_stop_fire('fire', exec_ms)],
            }, plugin._market))
        return await original_call(endpoint, params, method=method, body=body, auth=auth)

    monkeypatch.setattr(plugin, '_call', call)
    asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(sl_price=None)))

    owned = verdict == 'owned'
    assert [[(event.pine_id, event.from_entry, event.leg_type) for event in events]
            for events in fired] == (
        [[('Trail-X', 'Long', LegType.STOP_LOSS)]] if owned else [[]])
    assert entered == ([] if owned else [True])


def __test_bybit_modify_of_unknown_outcome_keeps_the_old_stop_until_released__(
        tmp_path, monkeypatch):
    """A re-attach of unknown outcome keeps the old stop's fires from external until its row ends.

    The core's modify re-attaches the exit's own row; its write may or may
    not have reached the venue, so the venue may still carry the old stop:
    its fire, delivered after the escalation, is ambiguous, not external.
    The cancel's clear the venue confirms releases the row: a fire within
    the venue clock bound after the clear's answer is still ambiguous, one
    past the bound is not the exit's.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[
        {},
        BybitAPIError("Server Timeout", ret_code=10000),
        BybitConnectionError("network down"),   # readback
        BybitConnectionError("network down"),   # bounded retry
        {},                                     # the cancel's clear
    ])
    _attach_store(plugin, tmp_path, "net-modify-unknown")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    now[0] += 600_000
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(sl_price=None)))
    row = _active_netting_ownership_rows(plugin)[0]
    writes = __test_helper_attach_writes(plugin, row)
    assert row.client_order_id == coid and writes[-1].answered_ms is None
    entered = __test_helper_record_verdicts(plugin, monkeypatch)
    now[0] += 60_000

    pending = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('pending', writes[-1].sent_ms + 5_000), plugin._market)
    assert pending == [] and entered == [True]

    assert __test_helper_cancel_trail_exit(plugin) is True
    released = plugin.store_ctx.get_order(coid)
    assert released is not None and released.closed_ts_ms is not None
    clear = __test_helper_position_writes(plugin)[-1]
    assert clear.owners == () and clear.answered_ms is not None
    now[0] += 600_000

    inside = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('inside', clear.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1),
        plugin._market)
    past = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('past', clear.answered_ms + VENUE_CLOCK_LEAD_MAX_MS),
        plugin._market)
    assert inside == [] and past == []
    assert entered == [True, True, False]


def __test_bybit_not_modified_clear_settles_an_earlier_clear_of_unknown_outcome__(
        tmp_path, monkeypatch):
    """A clear answered "not modified" proves the position bare, settling an earlier clear of unknown outcome.

    ``Trail-X``'s cancel sent a clear whose outcome is unknown (a server
    timeout); the retried cancel's clear is answered "not modified": by
    then the venue carried no trading stop. That clear stays in the
    position's history, answered, so the earlier clear no longer keeps
    every later fire open: a stop-loss fire within the venue clock bound
    of the answer may have executed before the venue took either clear and
    is ``Trail-X``'s, one past it is no exit's.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "not-modified-settles")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    plugin._responses.append(BybitAPIError("Server Timeout", ret_code=10000))
    with pytest.raises(OrderDispositionUnknownError):
        __test_helper_cancel_trail_exit(plugin)
    unknown = __test_helper_position_writes(plugin)[-1]
    assert unknown.fields == (False, False, False) and unknown.answered_ms is None
    now[0] += 600_000
    plugin._responses.append(BybitAPIError("not modified", ret_code=34040))
    assert __test_helper_cancel_trail_exit(plugin, bar_ts_ms=1_752_600_180_000) is True
    settling = __test_helper_position_writes(plugin)[-1]
    assert settling.write_id != unknown.write_id
    assert (settling.fields, settling.owners) == ((False, False, False), ())
    assert settling.answered_ms is not None
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    inside = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'inside', settling.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1), plugin._market)
    past = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'past', settling.answered_ms + VENUE_CLOCK_LEAD_MAX_MS), plugin._market)

    assert [(event.pine_id, event.leg_type) for event in inside] == [
        ('Trail-X', LegType.STOP_LOSS)]
    assert past == []
    assert entered == [False]


@pytest.mark.parametrize('proof', ['zero_position_modify', 'flat_view', 'flipped_view',
                                   'flat_sweep'])
def __test_bybit_every_proof_of_a_bare_position_ends_the_runs_stop__(
        tmp_path, monkeypatch, proof):
    """A position the venue proved bare carries none of the run's stops, its exit's row live or not.

    A modify refused on a zero position, a view of the position flat or on
    the other side, and the flat sweep each prove the venue took the
    position's trading stop off. The position's history records it as an
    answered entry putting no field on it: a stop-loss fire within the
    venue clock bound of the proof may have executed before and is
    ``Trail-X``'s, one past it is no exit's, never ambiguous.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, f"bare-proof-{proof}")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    if proof == 'zero_position_modify':
        plugin._responses.append(BybitAPIError("can not set tp/sl/ts for zero position",
                                               ret_code=10001))
        with pytest.raises(BracketAttachAfterFillRejectedError):
            asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(tp_price=111000.0)))
    elif proof == 'flat_sweep':
        plugin._ingest_position_sizes([_position_row()])
        plugin._close_entry_rows_when_flat(plugin._market)
    else:
        plugin._observe_position_rows(
            [_position_row() if proof == 'flat_view'
             else _position_row(size='0.002', side='Sell')],
            plugin._market, read_started_at=None)
    bare = __test_helper_position_writes(plugin)[-1]
    assert (bare.fields, bare.owners) == ((False, False, False), ())
    assert bare.answered_ms is not None
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    inside = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'inside', bare.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1), plugin._market)
    past = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'past', bare.answered_ms + VENUE_CLOCK_LEAD_MAX_MS), plugin._market)

    assert [(event.pine_id, event.leg_type) for event in inside] == [
        ('Trail-X', LegType.STOP_LOSS)]
    assert past == []
    assert entered == [False]


def __test_bybit_superseding_dispatch_restart_adoption_reads_a_fire_of_a_pending_handover__(
        tmp_path, monkeypatch):
    """A handover a crash left pending keeps the old stop the run's own after the restart.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The process ended with the replacement's write in flight. A fire of the
    old stop stamped before that write left, never booked before the crash,
    is the run's own: the restart adoption reads it, on the stop-loss field
    only the old stop carried. One stamped after the write left may be
    another stop's, and is left to the venue snapshot clamp.
    """
    fresh, released = __test_helper_crashed_superseding_dispatch(
        tmp_path, monkeypatch, "handover-crash")
    assert released.closed_ts_ms is not None
    before = __test_helper_netting_stop_fire(
        'before', released.closed_ts_ms - VENUE_CLOCK_TRAIL_MAX_MS - 30_000)
    after = __test_helper_netting_stop_fire('after', released.closed_ts_ms + 30_000)

    monkeypatch.setattr(fresh, '_drain_deriv_exec_window',
                        __test_helper_window_drain([before, after]))

    assert asyncio.run(fresh._unbooked_venue_stop_executions(
        fresh._market, released.closed_ts_ms + 60_000)) == [before]


@pytest.mark.parametrize(('view', 'settled'), [
    ('replacement', True),
    ('flat', True),
    ('old', False),
])
def __test_bybit_superseding_dispatch_venue_view_settles_a_pending_stop_handover__(
        tmp_path, monkeypatch, view, settled):
    """A position view settles a handover a crash left pending, unless it shows the old stop.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The view shows what the venue carries: the replacement's levels prove its
    write landed, and a flat position carries no stop at all. A view still
    showing the old levels proves nothing ended, and the handover stays
    pending.
    """
    fresh, released = __test_helper_crashed_superseding_dispatch(
        tmp_path, monkeypatch, f"handover-view-{view}")
    rows = {
        'replacement': [_position_row(size='0.002', side='Buy', takeProfit='110000',
                                      stopLoss='0', trailingStop='5')],
        'flat': [_position_row()],
        'old': [_position_row(size='0.002', side='Buy', takeProfit='110000',
                              stopLoss='90000', trailingStop='5')],
    }[view]

    fresh._observe_position_rows(rows, fresh._market, read_started_at=None)

    record = __test_helper_handover_record(fresh, released.client_order_id)
    assert (record['until_ms'] is not None) is settled


@pytest.mark.parametrize(('exec_offset_ms', 'verdict'), [
    (-VENUE_CLOCK_TRAIL_MAX_MS - 1, 'owned'),
    (-VENUE_CLOCK_TRAIL_MAX_MS, 'owned'),
    (None, 'ambiguous'),
    (VENUE_CLOCK_LEAD_MAX_MS * 100, 'ambiguous'),
])
def __test_bybit_superseding_dispatch_fire_of_a_stop_with_a_pending_handover_by_the_clock_bound__(
        tmp_path, monkeypatch, exec_offset_ms, verdict):
    """A pending handover owns a fire surely only before its replacement's write may have landed.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The superseded row was released right before the replacement's write
    left, and the venue may take that write at any venue time from its
    journalled send minus ``VENUE_CLOCK_TRAIL_MAX_MS`` on, for as long as the
    handover is pending. A fire before the release is the exit's own, as it
    was when judged the moment it executed: the superseded row stood then,
    and the venue carried its stop-loss or, having taken the replacement's
    write early, none. One after the release (the present included, and one
    stamped after the present by a leading venue clock) is ambiguous, never
    external.

    :param exec_offset_ms: The fire's ``execTime`` relative to the
        replacement's journalled send; ``None`` for the present.
    """
    fresh, released = __test_helper_crashed_superseding_dispatch(
        tmp_path, monkeypatch, "handover-pending-bound")
    assert released.closed_ts_ms is not None
    replacement = __test_helper_position_writes(fresh)[-1]
    assert replacement.answered_ms is None and replacement.sent_ms >= released.closed_ts_ms
    entered = __test_helper_record_verdicts(fresh, monkeypatch)
    now_ms = int(execution_module.epoch_time() * 1000)
    exec_ms = now_ms if exec_offset_ms is None else replacement.sent_ms + exec_offset_ms

    events = fresh._backfill_one_execution(
        __test_helper_netting_stop_fire('fire', exec_ms), fresh._market)

    owned = verdict == 'owned'
    assert [event.pine_id for event in events] == (['Trail-X'] if owned else [])
    assert entered == ([] if owned else [True])


@pytest.mark.parametrize('proof', ['clear_on_flat', 'flipped_view', 'flat_sweep'])
def __test_bybit_superseding_dispatch_every_proof_of_a_flat_position_settles_a_pending_handover__(
        tmp_path, monkeypatch, proof):
    """The venue takes a position's trading stop off when the position closes or flips.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    A clear the venue refuses on a zero position, a view of the one-way
    position on the other side, and the flat sweep's venue view each prove
    the old stop gone, whether or not a view of the flat leg was ever seen.
    """
    fresh, released = __test_helper_crashed_superseding_dispatch(
        tmp_path, monkeypatch, f"handover-flat-{proof}")
    market = fresh._market
    started_ms = int(execution_module.epoch_time() * 1000)
    if proof == 'clear_on_flat':
        fresh._responses.append(BybitAPIError(
            "can not set tp/sl/ts for zero position", ret_code=10001))
        assert asyncio.run(fresh.execute_cancel(DispatchEnvelope(
            intent=CancelIntent(pine_id='Trail-X', symbol='BTCUSDT', from_entry='Long'),
            run_tag='t3st', bar_ts_ms=1_752_600_120_000, coid_max_len=36,
        ))) is True
    elif proof == 'flipped_view':
        fresh._observe_position_rows([_position_row(size='0.002', side='Sell')], market,
                                     read_started_at=None)
    else:
        fresh._ingest_position_sizes([_position_row()])
        fresh._close_entry_rows_when_flat(market)
    ended_ms = int(execution_module.epoch_time() * 1000)

    record = __test_helper_handover_record(fresh, released.client_order_id)
    assert record['until_ms'] is not None
    assert started_ms <= record['until_ms'] <= ended_ms


def __test_bybit_superseding_dispatch_run_leaving_a_shared_position_settles_no_handover__(
        tmp_path, monkeypatch):
    """The run's own share ending, or a new one starting, proves nothing of the venue's stop.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The venue takes a trading stop off only when the position closes or
    flips. When exposure the run does not own keeps the position open, the
    run forgetting the stop it guarded (its share is gone) writes nothing to
    the venue, and the old stop stands on: its handover stays pending. So
    does it when the run opens a new share on the same, still open, position.
    """
    fresh, released = __test_helper_crashed_superseding_dispatch(
        tmp_path, monkeypatch, "handover-foreign-kept")
    market = fresh._market

    fresh._forget_protection('trading-stop:0')
    fresh._note_share_start({'seq': '7', 'execTime': str(int(
        execution_module.epoch_time() * 1000))}, {0: 0.0}, {0: 0.002}, market)

    record = __test_helper_handover_record(fresh, released.client_order_id)
    assert record['until_ms'] is None


def __test_helper_attached_netting_stop(tmp_path, monkeypatch, name: str):
    """A run whose exit ``Trail-X`` attached take-profit, stop-loss and trailing stop.

    Returns ``(plugin, row, clock)``: the row is the exit's ownership row as
    the landed attach left it.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, name)
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    row = _active_netting_ownership_rows(plugin)[0]
    return plugin, row, now


@pytest.mark.parametrize(('origin', 'verdict'), [
    ('none', 'owned'),
    ('unproven', 'ambiguous'),
    ('unproven_replaced', 'owned'),
    ('unproven_replaced_at_share_start', 'ambiguous'),
])
def __test_bybit_stop_fire_in_the_band_of_its_attach_by_the_stop_it_may_have_replaced__(
        tmp_path, monkeypatch, origin, verdict):
    """A fire between an attach's writing and its answer is the exit's unless another stop may have stood.

    The venue may take the attach any time up to its answer (plus the venue
    clock bound), and until then it carries the position's stop before the
    attach. With nothing else on the position that is the exit's own fast
    fire. A stop of unproven origin the position carried when the run's
    share joined it may still have stood: ambiguous. Once an own write the
    venue took after the share started replaced it before this attach, it
    cannot have; a write sent within the venue clock bound of the share's
    start (a venue time) may have been taken before it, and proves nothing.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}, {}])
    _attach_store(plugin, tmp_path, f"attach-band-{origin}")
    if origin != 'none':
        plugin._share_start[0] = (1, now[0])
        plugin.store_ctx.log_event('trading_stop_origin_unproven', payload={
            'position_idx': 0, 'seq': 1, 'side': 'buy', 'levels': [None, 89000.0, None]})
    if origin.startswith('unproven_replaced'):
        # An earlier exit's attach the venue took, cancelled since.
        if origin == 'unproven_replaced':
            now[0] += 60_000
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(pine_id='Trail-Y')))
        asyncio.run(plugin.execute_cancel(DispatchEnvelope(
            intent=CancelIntent(pine_id='Trail-Y', symbol='BTCUSDT', from_entry='Long'),
            run_tag='t3st', bar_ts_ms=1_752_600_060_000, coid_max_len=36,
        )))
        now[0] += 60_000
    asyncio.run(plugin.execute_exit(_trail_exit_envelope(
        pine_id='Trail-X', sl_price=None, bar_ts_ms=1_752_600_120_000)))
    row = next(row for row in _active_netting_ownership_rows(plugin)
               if row.pine_entry_id == 'Trail-X')
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fast', bracket_stood_since_ms(row) + 1, stop_type='TrailingStop'), plugin._market)

    owned = verdict == 'owned'
    assert [event.pine_id for event in events] == (['Trail-X'] if owned else [])
    assert entered == ([] if owned else [True])


def __test_helper_position_writes(plugin, idx: int = 0) -> list:
    """The journalled trading-stop writes of position ``idx``, oldest first."""
    return trading_stop_writes(plugin.store_ctx.keyed_events_for_run_id(
        TRADING_STOP_WRITES_EVENT).get(str(idx)))


def __test_helper_attach_writes(plugin, row) -> list:
    """The journalled writes putting the bracket of ownership ``row``'s lifetime on the venue."""
    key = bracket_lifetime_key(row)
    return [write for write in __test_helper_position_writes(
        plugin, int((row.extras or {})[EXTRAS_KEY_BRACKET_OWN_LEG_ID])) if key in write.owners]


def __test_bybit_landed_attach_records_when_it_was_answered__(tmp_path, monkeypatch):
    """A landed attach records its answer; an answered re-attach of the same fields joins it.

    The answer bounds the time the venue may still have carried the stop the
    attach replaced. A re-attach of the live row (the core's modify) putting
    the same fields on changes no field the venue carried: once answered it
    joins the first write's entry, which keeps the first send and answer and
    takes the later send as its last.
    """
    plugin, row, now = __test_helper_attached_netting_stop(
        tmp_path, monkeypatch, "attach-answered")
    writes = __test_helper_attach_writes(plugin, row)
    assert len(writes) == 1 and writes[0].fields == (True, True, True)
    answered = writes[0].answered_ms
    assert answered is not None
    assert bracket_stood_since_ms(row) <= writes[0].sent_ms <= answered <= now[0]
    now[0] += 60_000
    plugin._responses.append({})
    asyncio.run(plugin.execute_exit(_trail_exit_envelope(sl_price=89000.0)))

    again = _active_netting_ownership_rows(plugin)[0]
    assert again.client_order_id == row.client_order_id
    joined = __test_helper_attach_writes(plugin, again)
    assert [(write.write_id, write.sent_ms, write.answered_ms, write.fields)
            for write in joined] == [(writes[0].write_id, writes[0].sent_ms, answered,
                                      (True, True, True))]
    assert joined[0].last_sent_ms > writes[0].last_sent_ms


@pytest.mark.parametrize('stop_type', ['TrailingStop', 'StopLoss'])
def __test_bybit_stop_fill_just_after_a_modify_landed__(tmp_path, monkeypatch, stop_type):
    """A fire within the venue clock bound after a modify landed is the old or the new stop's.

    The core's modify re-attaches the exit's own row. On a field both writes
    carry the fire is the exit's either way, and booked as its own. On the
    stop-loss field only the old write carried, it is the old stop's or no
    stop of the exit's: with nothing else on the position that may carry a
    stop-loss, it is the exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, f"net-modify-landed-{stop_type}")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(sl_price=None)))
    answered_ms = __test_helper_attach_writes(
        plugin, _active_netting_ownership_rows(plugin)[0])[-1].answered_ms
    assert isinstance(answered_ms, int)
    entered = __test_helper_record_verdicts(plugin, monkeypatch)
    now[0] += 600_000

    events = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('after', answered_ms + 1, stop_type=stop_type),
        plugin._market)

    assert [event.pine_id for event in events] == ['Trail-X']
    assert entered == []


def __test_bybit_stop_fill_just_before_a_modify_left_is_the_old_stops__(tmp_path, monkeypatch):
    """A fire just before a modify's write left, within the clock bound, is the exit's on a field both carry.

    The old stop stood when it executed, or the re-attach of the same exit
    already did: on the trailing stop both carry, the fire is booked as the
    exit's own, not ambiguous.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, "net-modify-before-write")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    now[0] += 600_000
    asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(sl_price=None)))
    sent_ms = __test_helper_attach_writes(
        plugin, _active_netting_ownership_rows(plugin)[0])[-1].sent_ms
    now[0] += 600_000

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'before', sent_ms - 1, stop_type='TrailingStop'), plugin._market)

    assert [(event.pine_id, event.fill_qty) for event in events] == [
        ('Trail-X', pytest.approx(0.002))]


def __test_bybit_stop_fill_after_a_modify_put_the_dropped_stop_loss_back_is_the_exits__(
        tmp_path, monkeypatch):
    """A stop-loss a modify dropped and the next one put back is the exit's again once that landed.

    Two modifies the core sends re-attach the exit's own row: the first drops
    the stop-loss, the second puts it back. A stop-loss fire once the venue
    surely took the second one is the exit's own, booked once.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}, {}])
    _attach_store(plugin, tmp_path, "net-modify-sl-back")
    first = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(first))
    now[0] += 600_000
    second = _trail_exit_envelope(sl_price=None)
    asyncio.run(plugin.modify_exit(first, second))
    now[0] += 1_000
    asyncio.run(plugin.modify_exit(second, _trail_exit_envelope(sl_price=91000.0)))
    answered_ms = __test_helper_attach_writes(
        plugin, _active_netting_ownership_rows(plugin)[0])[-1].answered_ms
    assert isinstance(answered_ms, int)
    now[0] += 600_000

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'back', answered_ms + VENUE_CLOCK_LEAD_MAX_MS + 1), plugin._market)

    assert [(event.pine_id, event.fill_qty) for event in events] == [
        ('Trail-X', pytest.approx(0.002))]


def __test_bybit_superseding_dispatch_landed_stands_when_its_handover_cannot_be_settled__(
        tmp_path, monkeypatch, caplog):
    """A replacement the venue took is the exit's attach whatever the handover's journal write does.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The handover's settlement fails to journal after the venue took the
    replacement: the attach still returns its legs, the failure is logged,
    and the handover, still pending, is settled by a later proof (here a
    flat view).
    """
    __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, "net-modify-settle-fails")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    first_coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    settle = plugin._settle_bracket_handovers

    def failing_settle(idx, carried, **kwargs):
        if carried is not None:
            raise sqlite3.OperationalError("disk I/O error")
        settle(idx, carried, **kwargs)

    monkeypatch.setattr(plugin, '_settle_bracket_handovers', failing_settle)
    with caplog.at_level(logging.ERROR, logger='pynecore_bybit.execution'):
        legs = asyncio.run(plugin.modify_exit(old, _trail_exit_envelope(
            bar_ts_ms=1_752_600_060_000, sl_price=None)))

    assert len(legs) == 2
    assert 'could not be settled' in caplog.text
    assert __test_helper_handover_record(plugin, first_coid)['until_ms'] is None

    plugin._observe_position_rows([_position_row()], plugin._market, read_started_at=None)

    assert __test_helper_handover_record(plugin, first_coid)['until_ms'] is not None


def __test_helper_cancel_trail_exit(plugin, pine_id: str = 'Trail-X',
                                    bar_ts_ms: int = 1_752_600_120_000, from_entry: str = 'Long'):
    """Cancel the netting trail exit ``pine_id`` of the ``from_entry`` entry."""
    return asyncio.run(plugin.execute_cancel(DispatchEnvelope(
        intent=CancelIntent(pine_id=pine_id, symbol='BTCUSDT', from_entry=from_entry),
        run_tag='t3st', bar_ts_ms=bar_ts_ms, coid_max_len=36,
    )))


@pytest.mark.parametrize('mode', ['hedge', 'netting'])
def __test_bybit_stop_fire_of_an_exit_id_reused_after_a_restart_is_the_exits__(
        tmp_path, monkeypatch, mode):
    """A row of an earlier process with the same id never hides the live row's bracket.

    The ownership id of an exit is stable (per exit and leg on hedge, per
    dispatch on netting, which a restart re-dispatches): the exit's row of
    an earlier process, released long ago, and the live row the restarted
    process wrote under the same id are two brackets. The live one's fire,
    long after its attach, is the exit's own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, f"reused-id-{mode}")
    if mode == 'hedge':
        plugin._position_mode = POSITION_MODE_HEDGE
        _seed_bracket_ownership(plugin)
        update_bracket_ownership_state(
            plugin.store_ctx, coid='attach-s:2',
            new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
    else:
        plugin._responses.extend([{}, {}])
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
        assert __test_helper_cancel_trail_exit(plugin) is True
    now[0] += 3_600_000
    fresh = __test_helper_restart(plugin, store, identity)
    if mode == 'hedge':
        fresh._position_mode = POSITION_MODE_HEDGE
        _seed_bracket_ownership(fresh)
        fire = _venue_stop_execution(execTime=str(now[0] + 3_600_000))
        expected = [('S-X', 'S')]
    else:
        fresh._responses.append({})
        asyncio.run(fresh.execute_exit(_trail_exit_envelope()))
        fire = __test_helper_netting_stop_fire('fire', now[0] + 3_600_000)
        expected = [('Trail-X', 'Long')]
    now[0] += 7_200_000
    entered = __test_helper_record_verdicts(fresh, monkeypatch)

    events = fresh._backfill_one_execution(fire, fresh._market)

    assert [(event.pine_id, event.from_entry) for event in events] == expected
    assert entered == []


@pytest.mark.parametrize('outcome', ['zero_position', 'refused', 'quarantined'])
def __test_bybit_stop_fire_before_a_clear_that_removed_nothing_is_the_exits__(
        tmp_path, monkeypatch, outcome):
    """A clear that cannot have taken the bracket off leaves no write of it in the position's history.

    The exit's stop fired just before its cancel's clear left. A clear the
    venue answers with a zero position (the stop already closed it), refuses,
    or the quarantine keeps from leaving, removed nothing: the bracket stood
    until the stop fired, so the fire, processed late, is the exit's own
    stop-loss, never ambiguous. After a refused or kept-back clear the row
    stays live, and a later clear that lands ends the bracket.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, f"clear-removed-nothing-{outcome}")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    now[0] += 600_000
    fired_ms = now[0]
    now[0] += 300
    plugin._responses.append({
        'zero_position': BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001),
        'refused': BybitAPIError("params error: tp/sl/ts invalid", ret_code=10001),
        'quarantined': VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    }[outcome])
    if outcome == 'zero_position':
        assert __test_helper_cancel_trail_exit(plugin) is True
    else:
        with pytest.raises((ExchangeOrderRejectedError, VenueWritesQuarantinedError)):
            __test_helper_cancel_trail_exit(plugin)
        now[0] += 60_000
        plugin._responses.append({})
        assert __test_helper_cancel_trail_exit(plugin, bar_ts_ms=1_752_600_180_000) is True
    released = plugin.store_ctx.get_order(coid)
    assert released is not None and released.closed_ts_ms is not None
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('fired', fired_ms), plugin._market)

    assert [(event.pine_id, event.leg_type) for event in events] == [
        ('Trail-X', LegType.STOP_LOSS)]
    assert entered == []


def __test_helper_trading_stop_writes(plugin) -> list[tuple[str, str, str]]:
    """The ``(takeProfit, stopLoss, trailingStop)`` of every trading-stop write, in order.

    The last one is what the venue carries once it took them all.
    """
    return [(body['takeProfit'], body['stopLoss'], body['trailingStop'])
            for endpoint, _params, body in plugin.calls
            if endpoint == '/v5/position/trading-stop']


def __test_helper_trail_y(**overrides) -> DispatchEnvelope:
    """A second netting trail exit ``Trail-Y`` of the ``Long`` entry."""
    values = dict(pine_id='Trail-Y', tp_price=120000.0, sl_price=95000.0, trail_offset=80.0,
                  bar_ts_ms=1_752_600_060_000)
    values.update(overrides)
    return _trail_exit_envelope(**values)


class _StatefulTradingStopVenue:
    """The venue of one one-way position, answering the plugin's REST calls from its state.

    Stands in for the fake's canned ``responses`` (it serves their ``pop``):
    a trading-stop write replaces the position's whole trading stop; it is
    refused when the position is flat, when a take-profit or stop-loss is on
    the wrong side of the last price for the side held, and as "not modified"
    when it changes nothing. An order create is accepted. A flip of the
    position drops its trading stop.
    """

    def __init__(self, plugin, *, side: str = 'Buy', price: float = 100000.0):
        self.plugin = plugin
        self.side = side
        self.price = price
        self.carried = ('0', '0', '0')
        self.orders = 0

    def __len__(self) -> int:
        return 1

    def flip(self) -> None:
        """The position flipped to the other side, its trading stop gone with the old side."""
        self.side = 'Sell' if self.side == 'Buy' else 'Buy'
        self.carried = ('0', '0', '0')

    def pop(self, _index: int = 0) -> dict:
        endpoint, _params, body = self.plugin.calls[-1]
        if endpoint == '/v5/order/create':
            self.orders += 1
            return {'orderId': f"venue-order-{self.orders}"}
        assert endpoint == '/v5/position/trading-stop', f"Unexpected REST call: {endpoint}"
        levels = (body['takeProfit'], body['stopLoss'], body['trailingStop'])
        held_long = self.side == 'Buy'
        for name, level, crossed in (
                ('TakeProfit', float(levels[0]), lambda price: price <= self.price),
                ('StopLoss', float(levels[1]), lambda price: price >= self.price)):
            if level and (crossed(level) if held_long else not crossed(level)):
                raise BybitAPIError(
                    f"{name}:{int(level * 10000)} set for {self.side} position should "
                    f"{'higher' if (name == 'TakeProfit') == held_long else 'lower'} than "
                    f"base_price:{int(self.price * 10000)}??LastPrice", ret_code=10001)
        if levels == self.carried:
            raise BybitAPIError("not modified", ret_code=34040)
        self.carried = levels
        return {}


#: The trading-stop writes the plugin sent for each sequence of
#: :func:`__test_bybit_netting_exit_removals_write_what_they_always_wrote__`
#: before the attribution journalled them (taken from a run of the committed
#: plugin against the same stateful venue).
__test_helper_HEAD_REMOVAL_WRITES = {
    'two_cancel_last_writer': [('110000', '90000', '5'), ('120000', '95000', '8'),
                               ('0', '0', '0')],
    'two_cancel_other': [('110000', '90000', '5'), ('120000', '95000', '8'), ('0', '0', '0')],
    'two_cancel_all': [('110000', '90000', '5'), ('120000', '95000', '8'), ('0', '0', '0'),
                       ('0', '0', '0')],
    'three_cancel_last_writer': [('110000', '90000', '5'), ('120000', '95000', '8'),
                                 ('130000', '85000', '7'), ('0', '0', '0')],
    'three_cancel_other': [('110000', '90000', '5'), ('120000', '95000', '8'),
                           ('130000', '85000', '7'), ('0', '0', '0')],
    'three_cancel_all': [('110000', '90000', '5'), ('120000', '95000', '8'),
                         ('130000', '85000', '7'), ('0', '0', '0'), ('0', '0', '0'),
                         ('0', '0', '0')],
    'two_drop_trail_last_writer': [('110000', '90000', '5'), ('120000', '95000', '8'),
                                   ('0', '0', '0')],
    'two_drop_trail_other': [('110000', '90000', '5'), ('120000', '95000', '8'),
                             ('0', '0', '0')],
    'modified_last_cancel': [('110000', '90000', '5'), ('120000', '95000', '8'),
                             ('110000', '93000', '5'), ('0', '0', '0')],
    'flip_cancel_last_writer': [('120000', '95000', '8'), ('110000', '90000', '5'),
                                ('0', '0', '0')],
    'flip_cancel_all': [('120000', '95000', '8'), ('110000', '90000', '5'), ('0', '0', '0'),
                        ('0', '0', '0')],
    'restart_cancel_other': [('110000', '90000', '5'), ('120000', '95000', '8'),
                             ('0', '0', '0')],
    'restart_drop_trail_other': [('110000', '90000', '5'), ('120000', '95000', '8'),
                                 ('0', '0', '0')],
    'restart_cancel_all': [('110000', '90000', '5'), ('120000', '95000', '8'), ('0', '0', '0'),
                           ('0', '0', '0')],
}


@pytest.mark.parametrize('sequence', [
    'two_cancel_last_writer', 'two_cancel_other', 'two_cancel_all',
    'three_cancel_last_writer', 'three_cancel_other', 'three_cancel_all',
    'two_drop_trail_last_writer', 'two_drop_trail_other', 'modified_last_cancel',
    'flip_cancel_last_writer', 'flip_cancel_all',
    'restart_cancel_other', 'restart_drop_trail_other', 'restart_cancel_all',
])
def __test_bybit_netting_exit_removals_write_what_they_always_wrote__(tmp_path, sequence):
    """The trading-stop writes of several netting trail exits' attaches, modifies and removals.

    Pinned to the writes the plugin sent before the bracket-ownership
    attribution journalled them: the attribution reads the writes and never
    changes them. A cancel or a trail-dropping modify clears the position's
    trading stop whatever other exit stays live, after a flip and after a
    restart included.
    """
    shapes = {
        'X': {},
        'Y': dict(pine_id='Trail-Y', tp_price=120000.0, sl_price=95000.0, trail_offset=80.0,
                  bar_ts_ms=1_752_600_060_000),
        'Z': dict(pine_id='Trail-Z', tp_price=130000.0, sl_price=85000.0, trail_offset=70.0,
                  bar_ts_ms=1_752_600_240_000),
    }
    current = {exit_id: _trail_exit_envelope(**shape) for exit_id, shape in shapes.items()}
    steps = {
        'two_cancel_last_writer': 'X Y -Y',
        'two_cancel_other': 'X Y -X',
        'two_cancel_all': 'X Y -X -Y',
        'three_cancel_last_writer': 'X Y Z -Z',
        'three_cancel_other': 'X Y Z -Y',
        'three_cancel_all': 'X Y Z -Y -Z -X',
        'two_drop_trail_last_writer': 'X Y ~Y',
        'two_drop_trail_other': 'X Y ~X',
        'modified_last_cancel': 'X Y *X -X',
        'flip_cancel_last_writer': 'Y X flip -X',
        'flip_cancel_all': 'Y X flip -X -Y',
        'restart_cancel_other': 'X Y restart -X',
        'restart_drop_trail_other': 'X Y restart ~X',
        'restart_cancel_all': 'X Y restart -Y -X',
    }[sequence].split()
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, f"removal-writes-{sequence}")
    venue = _StatefulTradingStopVenue(plugin)
    plugin._responses = venue
    writes: list[tuple[str, str, str]] = []
    for step in steps:
        exit_id = step[-1]
        if step == 'flip':
            venue.flip()
        elif step == 'restart':
            writes.extend(__test_helper_trading_stop_writes(plugin))
            plugin = __test_helper_restart(plugin, store, identity)
            venue.plugin = plugin
            plugin._responses = venue
        elif step.startswith('-'):
            assert __test_helper_cancel_trail_exit(plugin, pine_id=f"Trail-{exit_id}") is True
        elif step.startswith('~'):
            dropped = _trail_exit_envelope(**{**shapes[exit_id], 'trail_price': None,
                                              'trail_offset': None})
            asyncio.run(plugin.modify_exit(current[exit_id], dropped))
            current[exit_id] = dropped
        elif step.startswith('*'):
            tighter = _trail_exit_envelope(sl_price=93000.0)
            asyncio.run(plugin.modify_exit(current[exit_id], tighter))
            current[exit_id] = tighter
        else:
            asyncio.run(plugin.execute_exit(current[exit_id]))
    writes.extend(__test_helper_trading_stop_writes(plugin))

    assert writes == __test_helper_HEAD_REMOVAL_WRITES[sequence]


def __test_helper_answer_trading_stop_after(plugin, monkeypatch, now: list[int],
                                            ms: int = 300) -> None:
    """Let the venue answer every trading-stop write ``ms`` after it left."""
    original_call = plugin._call

    async def call(endpoint, params=None, *, method='get', body=None, auth=False):
        result = await original_call(endpoint, params, method=method, body=body, auth=auth)
        if endpoint == '/v5/position/trading-stop':
            now[0] += ms
        return result

    monkeypatch.setattr(plugin, '_call', call)


def __test_helper_stop_loss_modify(tmp_path, monkeypatch, name: str, *, mode: str, change: str,
                                   beside_y: bool = False):
    """An exit's stop-loss dropped or put back by a modify, the venue answering 300 ms later.

    The netting exit ``Trail-X`` is modified the way the core sends it (its
    pinned dispatch anchor: the same row re-attached in place); the hedge
    exit ``S-X`` the way the one-way emulator amends its leg (the same row
    written again, then the amend). ``'add'`` drops the stop-loss ten
    minutes before. ``beside_y`` attaches the netting trail exit ``Trail-Y``
    (with a stop-loss) right after the first write. Returns ``(plugin, fire,
    sent_ms, last_ms)``: the journalled send of the modify's write and the
    last venue time it may not have been taken by
    (:func:`__test_helper_write_offset_ms`); ``fire(exec_ms)`` builds the
    exit's stop-loss execution.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    if mode == 'hedge':
        plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, name)

    def write(sl: bool) -> None:
        if mode == 'hedge':
            __test_helper_hedge_attach(plugin, sl_price=1887.0 if sl else None)
            return
        plugin._responses.append({})
        new = _trail_exit_envelope(**({} if sl else {'sl_price': None}))
        if write.current is not None:
            asyncio.run(plugin.modify_exit(write.current, new))
        else:
            asyncio.run(plugin.execute_exit(new))
        write.current = new

    write.current = None
    write(True)
    if beside_y:
        plugin._responses.append({})
        asyncio.run(plugin.execute_exit(__test_helper_trail_y()))
    if change == 'add':
        now[0] += 600_000
        write(False)
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    write(change == 'add')
    row = [row for row in _active_netting_ownership_rows(plugin)
           if row.pine_entry_id != 'Trail-Y'][0]
    last = __test_helper_attach_writes(plugin, row)[-1]
    assert last.fields[1] is (change == 'add') and last.answered_ms is not None
    assert last.answered_ms - last.sent_ms >= 300

    def fire(exec_ms: int) -> dict:
        if mode == 'hedge':
            return _venue_stop_execution(
                execId='fire', orderId='venue-fire', stopOrderType='StopLoss', side='Buy',
                execQty='0.02', closedSize='0.02', execTime=str(exec_ms))
        return __test_helper_netting_stop_fire('fire', exec_ms)

    return plugin, fire, last.sent_ms, last.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1


#: Where a fire around a write lands: before the venue can have taken it,
#: at both ends of the band the venue may have taken it in, and once it
#: surely took it.
__test_helper_WRITE_OFFSETS = ('before', 'band_start', 'band_end', 'after')


def __test_helper_write_offset_ms(at: str, sent_ms: int, last_ms: int) -> int:
    """The ``execTime`` of a fire at ``at`` (:data:`__test_helper_WRITE_OFFSETS`) around a write.

    :param sent_ms: The write's journalled send (local clock): the venue took
        it no earlier than :data:`~pynecore_bybit.helpers.VENUE_CLOCK_TRAIL_MAX_MS`
        before.
    :param last_ms: The last venue time it may not have been taken by.
    """
    return {'before': sent_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1,
            'band_start': sent_ms - VENUE_CLOCK_TRAIL_MAX_MS + 1,
            'band_end': last_ms,
            'after': last_ms + 1}[at]


@pytest.mark.parametrize('at', __test_helper_WRITE_OFFSETS)
@pytest.mark.parametrize('change', ['drop', 'add'])
@pytest.mark.parametrize('mode', ['netting', 'hedge'])
def __test_bybit_stop_loss_fire_around_a_modify_changing_it_is_the_exits_when_alone__(
        tmp_path, monkeypatch, mode, change, at):
    """A stop-loss fire around a modify that drops the stop-loss or puts it back.

    Before the venue can have taken the write, the position carried what
    the exit wrote before; once it surely took it, what the write put on.
    In the band between, it carried the exit's stop-loss for some venue
    clock offsets and none for the others: with no native fail-safe stop,
    no stop of unproven origin and no other exit's bracket that may carry a
    stop-loss there, the fire can only be the exit's own stop-loss. A drop
    the venue surely took leaves the fire no stop of the exit's.
    """
    plugin, fire, sent_ms, last_ms = __test_helper_stop_loss_modify(
        tmp_path, monkeypatch, f"sl-modify-{mode}-{change}-{at}", mode=mode, change=change)
    owned = not (change == 'drop' and at == 'after' or change == 'add' and at == 'before')
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(
        fire(__test_helper_write_offset_ms(at, sent_ms, last_ms)), plugin._market)

    exit_id = 'S-X' if mode == 'hedge' else 'Trail-X'
    assert [(event.pine_id, event.leg_type) for event in events] == (
        [(exit_id, LegType.STOP_LOSS)] if owned else [])
    assert entered == ([] if owned else [False])


def __test_helper_other_stop(plugin, monkeypatch, carrier: str, since_ms: int) -> None:
    """Put something beside the run's own stops on the netting position that may carry a stop-loss.

    ``'failsafe'`` / ``'unproven'`` make the check say so;
    ``'failsafe_journalled'`` journals a native fail-safe stop of the
    ``Long`` entry standing since ``since_ms``, and ``'unproven_journalled'``
    a stop of unproven origin the position carried when the run's share
    joined it at ``since_ms``, both read by the real detection.
    """
    if carrier == 'failsafe':
        monkeypatch.setattr(plugin, '_failsafe_stop_may_stand', lambda *_args: True)
    elif carrier == 'unproven':
        monkeypatch.setattr(plugin, '_unproven_stop_may_stand', lambda *_args: True)
    elif carrier == 'failsafe_journalled':
        plugin.store_ctx.replace_keyed_events(failsafe_module.NATIVE_FAILSAFE_STOPS_EVENT, {
            '0:entry-1': {'idx': 0, 'ref': 'entry-1', 'side': 'buy', 'from_entry': 'Long',
                          'intervals': [[since_ms, None, 85000.0, None, 'SL-part', True]]}})
    elif carrier == 'unproven_journalled':
        plugin._share_start[0] = (1, since_ms)
        plugin.store_ctx.log_event('trading_stop_origin_unproven', payload={
            'position_idx': 0, 'seq': 1, 'side': 'buy', 'levels': [None, 89000.0, None]})


@pytest.mark.parametrize('carrier', ['other_exit', 'failsafe', 'unproven', 'failsafe_journalled',
                                     'unproven_journalled'])
@pytest.mark.parametrize('change', ['drop', 'add'])
def __test_bybit_stop_loss_fire_around_a_modify_changing_it_is_ambiguous_beside_another_stop__(
        tmp_path, monkeypatch, change, carrier):
    """A stop-loss fire in the band of such a modify, with something else that may carry a stop-loss.

    A native fail-safe stop or a stop of unproven origin may be what fired
    where the exit's own was off the venue: the fire is ambiguous. With
    another live exit standing, the fire before the write landed was the
    shared stop of both exits, and a slice covering one of them is no split.
    """
    plugin, fire, sent_ms, _last_ms = __test_helper_stop_loss_modify(
        tmp_path, monkeypatch, f"sl-modify-beside-{change}-{carrier}", mode='netting',
        change=change, beside_y=carrier == 'other_exit')
    __test_helper_other_stop(plugin, monkeypatch, carrier, sent_ms - 1)
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(fire(sent_ms + 1), plugin._market)

    assert events == []
    assert entered == [True]


def __test_helper_proven_clock_fire(tmp_path, monkeypatch, name: str, *, change: str,
                                    after_answer_ms: int, hook=None,
                                    started_after_answer_ms: int | None = None):
    """A stop-loss fire ``after_answer_ms`` after the answer of a modify changing it, judged with ``hook``.

    The netting exit ``Trail-X``'s modify drops the stop-loss or puts it back
    (:func:`__test_helper_stop_loss_modify`), and a stop of unproven origin
    may carry a stop-loss beside it: inside the write's band the fire is
    ambiguous. ``hook`` stands in for the core's clock bound
    (``venue_clock_bound_ms``; ``None`` leaves it unwired). The fire is
    delivered two seconds after it executed. The process started with the
    fixture, or ``started_after_answer_ms`` after the write's answer (the
    write was then an earlier process's). Returns ``(events, entered, asked,
    exec_ms)``: the attribution's ``(pine_id, leg_type)`` events, the
    ``ambiguous`` flags of executions it judged no own order's, and the spans
    the hook was asked for.
    """
    plugin, fire, sent_ms, last_ms = __test_helper_stop_loss_modify(
        tmp_path, monkeypatch, name, mode='netting', change=change)
    __test_helper_other_stop(plugin, monkeypatch, 'unproven', sent_ms - 1)
    answered_ms = last_ms - VENUE_CLOCK_LEAD_MAX_MS + 1
    exec_ms = answered_ms + after_answer_ms
    for module in (events_module, failsafe_module):
        monkeypatch.setattr(module, 'epoch_time', lambda: (exec_ms + 2_000) / 1000)
    plugin._process_started_ms = (_VENUE_STOP_EPOCH_MS if started_after_answer_ms is None
                                  else answered_ms + started_after_answer_ms)
    asked: list[tuple[int, int]] = []
    if hook is not None:
        def bound(from_ms: int, to_ms: int) -> int | None:
            asked.append((from_ms, to_ms))
            return hook(from_ms, to_ms)

        plugin.venue_clock_bound_ms = bound
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(fire(exec_ms), plugin._market)

    return [(event.pine_id, event.leg_type) for event in events], entered, asked, exec_ms


@pytest.mark.parametrize('after_answer_ms', [2_000, 5_000])
@pytest.mark.parametrize('change', ['drop', 'add'])
def __test_bybit_stop_fire_seconds_after_a_write_is_ambiguous_without_a_clock_bound__(
        tmp_path, monkeypatch, change, after_answer_ms):
    """Without the core's clock bound a fire seconds after a write's answer lies in its band.

    The venue may lead the local clock by up to the wide lead bound, so it
    may not have taken the write yet: beside a stop of unproven origin the
    fire is ambiguous.
    """
    events, entered, _asked, _exec_ms = __test_helper_proven_clock_fire(
        tmp_path, monkeypatch, f"clock-unwired-{change}-{after_answer_ms}", change=change,
        after_answer_ms=after_answer_ms)

    assert events == []
    assert entered == [True]


@pytest.mark.parametrize('after_answer_ms', [2_000, 5_000])
@pytest.mark.parametrize('change', ['drop', 'add'])
def __test_bybit_stop_fire_seconds_after_a_write_is_decided_on_a_proven_clock__(
        tmp_path, monkeypatch, change, after_answer_ms):
    """With the clock proven within 650 ms, the venue surely took the write by its answer plus 650 ms.

    A fire two to five seconds after the answer is past the write's band:
    after a drop it is no stop of the exit's (external), after a put-back
    the exit's own. The hook is asked for every local moment the fire's
    ``execTime`` can stand for by the wide bounds: ``execTime`` minus the
    lead bound to ``execTime`` plus the trail bound.
    """
    events, entered, asked, exec_ms = __test_helper_proven_clock_fire(
        tmp_path, monkeypatch, f"clock-proven-{change}-{after_answer_ms}", change=change,
        after_answer_ms=after_answer_ms, hook=lambda _from_ms, _to_ms: 650)

    if change == 'add':
        assert events == [('Trail-X', LegType.STOP_LOSS)]
        assert entered == []
    else:
        assert events == []
        assert entered == [False]
    assert asked
    assert set(asked) == {(exec_ms - VENUE_CLOCK_LEAD_MAX_MS, exec_ms + VENUE_CLOCK_TRAIL_MAX_MS)}


@pytest.mark.parametrize('after_answer_ms', [1, 300, 649])
@pytest.mark.parametrize('change', ['drop', 'add'])
def __test_bybit_stop_fire_within_the_proven_bound_of_a_write_stays_ambiguous__(
        tmp_path, monkeypatch, change, after_answer_ms):
    """A fire less than the proven bound after the write's answer may still predate its taking.

    The venue took the write no later than its answer plus the 650 ms bound.
    """
    events, entered, asked, _exec_ms = __test_helper_proven_clock_fire(
        tmp_path, monkeypatch, f"clock-within-{change}-{after_answer_ms}", change=change,
        after_answer_ms=after_answer_ms, hook=lambda _from_ms, _to_ms: 650)

    assert asked
    assert events == []
    assert entered == [True]


@pytest.mark.parametrize('started_after_answer_ms', [1, 2_000, -12_000])
@pytest.mark.parametrize('change', ['drop', 'add'])
def __test_bybit_stop_fire_after_an_earlier_process_write_keeps_the_wide_bounds__(
        tmp_path, monkeypatch, change, started_after_answer_ms):
    """A write an earlier process of the run made is judged with the wide bounds.

    The core proves the clock for this process only; the journal does not
    say which process made a write, so a fire whose local span starts
    before this process could have made it keeps the wide bounds: the hook
    is not asked, and the fire stays in the write's band. An earlier
    process's instant can lie up to the wide trail plus lead bound past this
    process's start by the local clock: a span starting within that
    (``-12_000``: the process started twelve seconds before the answer,
    the span seven seconds before it) keeps them too.
    """
    events, entered, asked, _exec_ms = __test_helper_proven_clock_fire(
        tmp_path, monkeypatch, f"clock-earlier-{change}-{started_after_answer_ms}",
        change=change, after_answer_ms=3_000, hook=lambda _from_ms, _to_ms: 650,
        started_after_answer_ms=started_after_answer_ms)

    assert asked == []
    assert events == []
    assert entered == [True]


@pytest.mark.parametrize('change', ['drop', 'add'])
def __test_bybit_stop_fire_keeps_todays_verdict_when_the_span_is_not_proven__(
        tmp_path, monkeypatch, change):
    """A hook answering ``None`` for the fire's span leaves the wide bounds: the fire stays ambiguous."""
    events, entered, asked, _exec_ms = __test_helper_proven_clock_fire(
        tmp_path, monkeypatch, f"clock-unproven-{change}", change=change,
        after_answer_ms=3_000, hook=lambda _from_ms, _to_ms: None)

    assert asked
    assert events == []
    assert entered == [True]


def __test_bybit_stop_fire_decided_by_elimination_keeps_its_verdict_on_a_proven_clock__(
        tmp_path, monkeypatch):
    """A fire the wide bounds decide keeps that verdict with the clock bound.

    At the end of a stop-loss drop's band the wide bounds leave two readings:
    the venue had not taken the drop (the exit's stop-loss fired) or it had
    (no stop of the run's carried a stop-loss, and nothing else can have).
    The second is impossible, so the fire is the exit's. With the clock
    proven within 650 ms only the impossible reading is left: the bound
    decides nothing here, and the wide verdict stands.
    """
    plugin, fire, sent_ms, last_ms = __test_helper_stop_loss_modify(
        tmp_path, monkeypatch, "clock-elimination", mode='netting', change='drop')
    plugin.venue_clock_bound_ms = lambda _from_ms, _to_ms: 650
    plugin._process_started_ms = 0
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(
        fire(__test_helper_write_offset_ms('band_end', sent_ms, last_ms)), plugin._market)

    assert [(event.pine_id, event.leg_type) for event in events] == [
        ('Trail-X', LegType.STOP_LOSS)]
    assert entered == []


def __test_bybit_stop_fire_impossible_on_a_proven_clock_stays_ambiguous__(tmp_path, monkeypatch):
    """A fire the proven bounds leave nothing to carry stays ambiguous, not external.

    The exit puts its stop-loss back with a write sent at ``s``; a native
    fail-safe stop stands from ``s - 1 ms``. A stop-loss fire stamped 950 ms
    before ``s`` lies in the write's wide band, beside the fail-safe's: the
    wide bounds leave it ambiguous. With the clock proven within 650 ms the
    venue had not taken the write, the exit had no stop-loss on, and the
    fail-safe did not stand yet: no stop can have fired. The bound decides
    nothing then.
    """
    plugin, fire, sent_ms, _last_ms = __test_helper_stop_loss_modify(
        tmp_path, monkeypatch, "clock-impossible", mode='netting', change='add')
    __test_helper_other_stop(plugin, monkeypatch, 'failsafe_journalled', sent_ms - 1)
    exec_ms = sent_ms - 950
    for module in (events_module, failsafe_module):
        monkeypatch.setattr(module, 'epoch_time', lambda: (exec_ms + 200) / 1000)
    plugin._process_started_ms = 0
    entry = fire(exec_ms)
    verdicts = []
    for hook in (None, lambda _from_ms, _to_ms: 650):
        plugin.venue_clock_bound_ms = hook
        verdicts.append(plugin._venue_stop_verdict(
            entry, plugin._market, 'sell', LegType.STOP_LOSS, exec_ms,
            plugin._bracket_ownership_rows()))

    assert [(verdict.booking, verdict.note) for verdict in verdicts] == [
        (((), True, None), 'band'), (((), True, None), 'band')]


@pytest.mark.parametrize(('mode', 'change', 'carrier'), [
    ('netting', 'drop', None), ('netting', 'add', None), ('hedge', 'drop', None),
    ('hedge', 'add', None), ('netting', 'drop', 'failsafe_journalled'),
    ('netting', 'add', 'unproven_journalled'),
])
def __test_bybit_a_proven_clock_never_changes_a_definite_stop_verdict__(
        tmp_path, monkeypatch, mode, change, carrier):
    """Over fires around a modify's send and answer, the clock bound changes no definite verdict.

    The bound may only decide a fire the wide bounds leave ambiguous.
    """
    plugin, fire, sent_ms, last_ms = __test_helper_stop_loss_modify(
        tmp_path, monkeypatch, f"clock-grid-{mode}-{change}-{carrier}", mode=mode,
        change=change)
    if carrier is not None:
        __test_helper_other_stop(plugin, monkeypatch, carrier, sent_ms - 1)
    answered_ms = last_ms - VENUE_CLOCK_LEAD_MAX_MS + 1
    plugin._process_started_ms = 0
    deltas = (-10_001, -1_001, -1_000, -651, -650, -1, 0, 1, 649, 650, 651, 2_000, 9_999,
              10_000, 10_001)
    decided = 0
    for anchor in (sent_ms, answered_ms):
        for delta in deltas:
            exec_ms = anchor + delta
            entry = fire(exec_ms)
            side = str(entry['side']).lower()
            for module in (events_module, failsafe_module):
                monkeypatch.setattr(module, 'epoch_time',
                                    lambda now_ms=exec_ms + 200: now_ms / 1000)
            verdicts = []
            for hook in (None, lambda _from_ms, _to_ms: 650):
                plugin.venue_clock_bound_ms = hook
                verdicts.append(plugin._venue_stop_verdict(
                    entry, plugin._market, side, LegType.STOP_LOSS, exec_ms,
                    plugin._bracket_ownership_rows()))
            wide, narrow = verdicts
            if not wide.ambiguous:
                decided += 1
                assert (narrow.booking, narrow.note) == (wide.booking, wide.note), (
                    anchor - sent_ms, delta, wide, narrow)
    assert decided


@pytest.mark.parametrize(('bound', 'may_stand'), [(None, True), (650, False)])
def __test_bybit_unproven_stop_is_gone_after_a_write_on_a_proven_clock__(
        tmp_path, monkeypatch, bound, may_stand):
    """A write sent 800 ms after the run's share started replaced a stop of unproven origin on a proven clock.

    By the wide trail bound the venue may have taken the write before the
    share started (800 ms is within 1 s), so the unproven stop may still
    stand; with the clock proven within 650 ms it took it after, and the
    write's answer is far enough before the fire.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, f"unproven-proven-{bound}")
    plugin._process_started_ms = _VENUE_STOP_EPOCH_MS
    start_ms = now[0] + 600_000
    __test_helper_other_stop(plugin, monkeypatch, 'unproven_journalled', start_ms)
    write = TradingStopWrite(1, start_ms + 800, start_ms + 1_100, (False, True, False),
                             start_ms + 800, ())
    plugin.store_ctx.replace_keyed_events(TRADING_STOP_WRITES_EVENT, {
        '0': {'idx': 0, 'writes': [write.as_list()]}})
    exec_ms = start_ms + 4_000
    monkeypatch.setattr(events_module, 'epoch_time', lambda: (exec_ms + 2_000) / 1000)
    plugin.venue_clock_bound_ms = lambda _from_ms, _to_ms: bound

    assert plugin._unproven_stop_may_stand(0, exec_ms, True) is may_stand


@pytest.mark.parametrize('at', __test_helper_WRITE_OFFSETS)
def __test_bybit_stop_fire_around_an_exits_cancel_is_its_own_when_alone__(
        tmp_path, monkeypatch, at):
    """A stop-loss fire around the clear of a cancelled netting exit's trading stop.

    Before the venue can have taken the clear the position carried the
    exit's stop. From the clear's send to the venue clock bound after its
    answer it carried it for some venue clock offsets and nothing for the
    others: with no other stop that may carry a stop-loss there, the fire
    is the exit's own. After that bound it is no stop of the exit's.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, f"cancel-band-{at}")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    assert __test_helper_cancel_trail_exit(plugin) is True
    released = plugin.store_ctx.get_order(coid)
    assert released is not None and released.closed_ts_ms is not None
    clear = __test_helper_position_writes(plugin)[-1]
    assert clear.fields == (False, False, False) and clear.owners == ()
    assert clear.answered_ms is not None and clear.answered_ms - clear.sent_ms >= 300
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', __test_helper_write_offset_ms(
            at, clear.sent_ms, clear.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1)),
        plugin._market)

    owned = at != 'after'
    assert [(event.pine_id, event.leg_type) for event in events] == (
        [('Trail-X', LegType.STOP_LOSS)] if owned else [])
    assert entered == ([] if owned else [False])


@pytest.mark.parametrize('carrier', ['failsafe', 'unproven', 'failsafe_journalled',
                                     'unproven_journalled'])
def __test_bybit_stop_fire_around_an_exits_cancel_is_ambiguous_beside_another_stop__(
        tmp_path, monkeypatch, carrier):
    """A fire inside the clear's band, with a fail-safe or unproven stop that may carry a stop-loss."""
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, f"cancel-band-beside-{carrier}")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 600_000
    sent_ms = now[0]
    assert __test_helper_cancel_trail_exit(plugin) is True
    __test_helper_other_stop(plugin, monkeypatch, carrier, sent_ms - 1)
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('fire', sent_ms + 1), plugin._market)

    assert events == []
    assert entered == [True]


@pytest.mark.parametrize(('at', 'verdict'), [('band', 'ambiguous'), ('after', 'external')])
def __test_bybit_netting_cancel_takes_the_staying_exits_stop_off_too__(
        tmp_path, monkeypatch, at, verdict):
    """The clear of a cancelled exit takes every live exit's levels off the position.

    ``Trail-Y`` stays live, but the position's one trading stop is clear once
    the venue took the cancel of ``Trail-X``: a stop-loss fire after that is
    no stop of ``Trail-Y``'s, and one in the clear's band may be either
    exit's or none.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}, {}])
    _attach_store(plugin, tmp_path, f"cancel-staying-{at}")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    asyncio.run(plugin.execute_exit(__test_helper_trail_y()))
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    sent_ms = now[0]
    assert __test_helper_cancel_trail_exit(plugin) is True
    answered_ms = now[0]
    assert [row.pine_entry_id for row in _active_netting_ownership_rows(plugin)] == ['Trail-Y']
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', sent_ms + 1 if at == 'band' else answered_ms + VENUE_CLOCK_LEAD_MAX_MS + 1),
        plugin._market)

    assert events == []
    assert entered == [verdict == 'ambiguous']


def __test_bybit_refused_first_attach_leaves_no_write_record__(tmp_path, monkeypatch):
    """A first attach the venue refused leaves nothing in the record of the bracket's writes."""
    __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[
        BybitAPIError("params error: tp/sl/ts invalid", ret_code=10001)])
    _attach_store(plugin, tmp_path, "net-refused-first-attach-record")
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))

    assert __test_helper_position_writes(plugin) == []


def __test_bybit_position_write_history_keeps_every_write_a_late_fire_may_need__(
        tmp_path, monkeypatch):
    """A position's journalled writes are left out only once no late fire can have stood on them.

    A fired stop's execution can be delivered up to the retention late. A
    write stays while it may be what the venue carried at some time inside
    that reach, answered or not: the newest one the venue surely took before
    it began, and every write after that one. The writes before that one go,
    however many there were.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}] * 41)
    _attach_store(plugin, tmp_path, "position-write-retention")
    old = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(old))
    for sl_price in [None, 90000.0] * 20:
        now[0] += 60_000
        new = _trail_exit_envelope(sl_price=sl_price)
        asyncio.run(plugin.modify_exit(old, new))
        old = new
    written = __test_helper_position_writes(plugin)
    assert len(written) == 41
    now[0] += 8 * 86_400_000
    plugin._responses.append({})

    asyncio.run(plugin.execute_exit(__test_helper_trail_y()))

    kept = __test_helper_position_writes(plugin)
    assert kept[:-1] == written[-1:]
    assert kept[-1].owners != written[-1].owners


def __test_bybit_landed_attach_stands_when_its_write_record_cannot_be_read__(
        tmp_path, monkeypatch, caplog):
    """The venue took the attach: a journal read failing afterwards never makes it look failed."""
    __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}])
    _attach_store(plugin, tmp_path, "net-landed-record-read-fails")
    store = plugin.store_ctx
    read = store.keyed_events_for_run_id
    landed: list[bool] = []
    original_call = plugin._call

    async def call(endpoint, params=None, *, method='get', body=None, auth=False):
        result = await original_call(endpoint, params, method=method, body=body, auth=auth)
        landed.append(endpoint == '/v5/position/trading-stop')
        return result

    def failing_read(kind):
        if landed:
            raise sqlite3.OperationalError("disk I/O error")
        return read(kind)

    monkeypatch.setattr(plugin, '_call', call)
    monkeypatch.setattr(store, 'keyed_events_for_run_id', failing_read)
    with caplog.at_level(logging.ERROR):
        legs = asyncio.run(plugin.execute_exit(_trail_exit_envelope()))

    assert len(legs) >= 1
    assert 'disk I/O error' in caplog.text


def __test_bybit_two_writes_of_one_bracket_in_one_millisecond_stay_apart__(
        tmp_path, monkeypatch):
    """Two writes of one bracket sent in the same millisecond are answered and dropped apart.

    Each write has its own id in the record: dropping the one that never
    took effect leaves the other, and answering that one answers it alone.
    """
    plugin, row, _now = __test_helper_attached_netting_stop(
        tmp_path, monkeypatch, "same-ms-writes")
    attached = __test_helper_attach_writes(plugin, row)
    monkeypatch.setattr(execution_module, 'epoch_time', lambda: 1_752_700_000.0)
    first = plugin._open_trading_stop_write(0, (True, True, True), [row])
    second = plugin._open_trading_stop_write(0, (True, True, True), [row])
    assert first is not None and second is not None and first != second

    plugin._drop_trading_stop_write(first)
    plugin._answer_trading_stop_write(second)

    writes = __test_helper_attach_writes(plugin, row)
    assert [(write.write_id, write.sent_ms, write.answered_ms, write.last_sent_ms)
            for write in writes] == [(attached[0].write_id, attached[0].sent_ms,
                                      attached[0].answered_ms, 1_752_700_000_000)]


def __test_bybit_restart_adoption_reads_no_history_before_the_runs_held_exposure__(
        tmp_path, monkeypatch):
    """The restart adoption reads fired stops only as far back as they can matter.

    A fire can only close exposure the journal still holds, which a live
    entry row created before it carries: the read never reaches back to a
    bracket released before the oldest such row, however old.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, "adoption-window-bound")
    plugin._responses.extend([{}, {}])
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert __test_helper_cancel_trail_exit(plugin) is True
    now[0] += 30 * 86_400_000
    entry_ms = now[0]
    plugin.store_ctx.upsert_order(
        'entry-1', symbol='BTCUSDT', side='buy', qty=0.002, filled_qty=0.002,
        state='confirmed', intent_key='entry-1', pine_entry_id='Long',
        extras={'kind': ENTRY_KIND_POSITION})
    plugin._responses.append({})
    asyncio.run(plugin.execute_exit(_trail_exit_envelope(bar_ts_ms=1_752_600_120_000)))
    now[0] += 600_000
    fresh = __test_helper_restart(plugin, store, identity)
    starts: list[int] = []

    async def drain(_market, start_ms, _end_ms):
        starts.append(start_ms)
        return [], True

    monkeypatch.setattr(fresh, '_drain_deriv_exec_window', drain)
    asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0]))

    assert starts and min(starts) >= entry_ms - EXECUTION_SINCE_SKEW_MS


def __test_bybit_pyramid_split_after_a_quantity_modify_uses_the_quantity_standing_at_the_fire__(
        tmp_path, monkeypatch):
    """A modify that changed an exit's quantity long ago does not make later splits ambiguous.

    Two pyramid exits share the netting stop; the first one's modify kept its
    levels and raised its quantity. An hour later the shared stop fires for
    both: only the replacement's lifetime can hold that fire, so the split
    gives each exit the quantity it stands for then.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}, {}])
    _attach_store(plugin, tmp_path, "net-pyramid-qty-modify")
    first = _trail_exit_envelope(pine_id='X1', from_entry='L1')
    asyncio.run(plugin.execute_exit(first))
    asyncio.run(plugin.execute_exit(_trail_exit_envelope(pine_id='X2', from_entry='L2')))
    now[0] += 60_000
    asyncio.run(plugin.modify_exit(first, _trail_exit_envelope(
        pine_id='X1', from_entry='L1', qty=0.003)))
    now[0] += 3_600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(_venue_stop_execution(
        execId='pyramid', orderId='venue-pyramid', stopOrderType='StopLoss', side='Sell',
        execQty='0.005', closedSize='0.005', execTime=str(now[0])), plugin._market)

    assert [(event.pine_id, event.fill_qty) for event in events] == [
        ('X1', pytest.approx(0.003)), ('X2', pytest.approx(0.002))]
    assert entered == []


def __test_bybit_superseding_dispatch_fire_after_a_restored_superseded_stop_ended__(
        tmp_path, monkeypatch):
    """A superseded row put back released keeps the end its bracket really had.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The exit's stop-loss was dropped by a modify the venue took; a later
    modify back to the first stop's dispatch was refused, which closes the
    first row again. A stop-loss fire after the venue took the first modify
    may be the first stop's only within the venue clock bound, and no stop of
    the exit's otherwise: with nothing else on the position that may carry a
    stop-loss it is the exit's own, and with the fail-safe stop that may,
    ambiguous.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, "net-restored-released-end")
    first = _trail_exit_envelope()
    asyncio.run(plugin.execute_exit(first))
    first_coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    now[0] += 600_000
    second = _trail_exit_envelope(bar_ts_ms=1_752_600_060_000, sl_price=None)
    asyncio.run(plugin.modify_exit(first, second))
    until_ms = __test_helper_handover_record(plugin, first_coid)['until_ms']
    assert isinstance(until_ms, int)
    now[0] += 5_000
    plugin._responses.append(BybitAPIError("params error: tp/sl/ts invalid", ret_code=10001))
    with pytest.raises(BracketAttachAfterFillRejectedError):
        asyncio.run(plugin.modify_exit(second, first))
    restored = plugin.store_ctx.get_order(first_coid)
    assert restored is not None and restored.closed_ts_ms is not None
    assert restored.closed_ts_ms > until_ms + 5_000
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    fire = __test_helper_netting_stop_fire('after', until_ms + 1_000)

    events = plugin._backfill_one_execution(fire, plugin._market)

    assert [(event.pine_id, event.leg_type) for event in events] == [
        ('Trail-X', LegType.STOP_LOSS)]
    assert entered == []
    monkeypatch.setattr(plugin, '_failsafe_stop_may_stand', lambda *_args: True)
    assert plugin._attribute_venue_bracket_execution(
        {**fire, 'execId': 'after-2', 'orderId': 'venue-after-2'}, plugin._market) == ([], True)


def __test_bybit_superseding_dispatch_fire_without_exec_time_on_a_pending_handover__(
        tmp_path, monkeypatch):
    """A fire without a readable ``execTime`` of a stop whose handover is pending is ambiguous.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The venue may or may not have taken the replacement's write: without the
    execution's time nothing places it before that, so it is never booked to
    the exit with certainty, and never read as external either.
    """
    fresh, _released = __test_helper_crashed_superseding_dispatch(
        tmp_path, monkeypatch, "handover-no-exec-time")
    entered = __test_helper_record_verdicts(fresh, monkeypatch)

    events = fresh._backfill_one_execution(
        __test_helper_netting_stop_fire('timeless', 0), fresh._market)

    assert events == []
    assert entered == [True]


@pytest.mark.parametrize('proof', ['attach_flat', 'clear_flat', 'flat_sweep'])
def __test_bybit_superseding_dispatch_proven_flat_stands_when_its_settle_fails__(
        tmp_path, monkeypatch, caplog, proof):
    """A position the venue proved flat is acted on whatever the handover's journal write does.

    The replacement is a superseding dispatch (a write under another
    dispatch id taking the exit's row over), the plugin's ``supersedes``
    hand-over; the core's own modify keeps the pinned dispatch anchor and
    re-attaches the same row instead.

    The settle of a pending handover fails to journal: the attach still
    reports the moot exit, the clear still completes and the flat sweep
    still closes the entry rows; the failure is logged, the handover stays
    pending for a later proof.
    """
    fresh, released = __test_helper_crashed_superseding_dispatch(
        tmp_path, monkeypatch, f"flat-settle-fails-{proof}")

    def failing_settle(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(fresh, '_settle_bracket_handovers', failing_settle)
    zero = BybitAPIError("can not set tp/sl/ts for zero position", ret_code=10001)
    with caplog.at_level(logging.ERROR, logger='pynecore_bybit.execution'):
        if proof == 'attach_flat':
            fresh._responses.append(zero)
            with pytest.raises(BracketAttachAfterFillRejectedError) as raised:
                asyncio.run(fresh.execute_exit(_trail_exit_envelope(
                    bar_ts_ms=1_752_600_120_000)))
            assert raised.value.qty == 0.0
        elif proof == 'clear_flat':
            fresh._responses.append(zero)
            assert __test_helper_cancel_trail_exit(fresh) is True
        else:
            fresh.store_ctx.upsert_order(
                'entry-1', symbol='BTCUSDT', side='buy', qty=0.002, filled_qty=0.002,
                state='confirmed', intent_key='entry-1', pine_entry_id='Long',
                extras={'kind': ENTRY_KIND_POSITION})
            fresh._ingest_position_sizes([_position_row()])
            fresh._close_entry_rows_when_flat(fresh._market)
            entry = fresh.store_ctx.get_order('entry-1')
            assert entry is not None and entry.closed_ts_ms is not None

    assert 'could not be settled' in caplog.text
    assert __test_helper_handover_record(fresh, released.client_order_id)['until_ms'] is None


def __test_helper_hedge_attach(plugin, *, exit_id: str = 'S-X', from_entry: str = 'S',
                               attach_coid: str = 'attach-s', qty: float = 0.02,
                               sl_price: float | None = 1887.0) -> None:
    """Persist and amend a hedge exit's bracket on the short leg (``positionIdx`` 2).

    The way the core's one-way emulator writes it: the ownership row first
    (the same row again on a modify), then the leg's amend.
    """
    from pynecore.core.broker.store_helpers import create_bracket_ownership_row
    create_bracket_ownership_row(
        plugin.store_ctx, coid=f"{attach_coid}:2", symbol=f"{plugin._market.symbol}.P",
        side='buy', qty=qty, intent_key=f"{exit_id}\x00{from_entry}", pine_entry_id=exit_id,
        from_entry=from_entry, leg_id='2', attach_coid=attach_coid,
        tp_price=1879.0, sl_price=sl_price, trail_price=None, trail_offset=None)
    plugin._responses.append({})
    asyncio.run(plugin.amend_bracket('BTCUSDT', '2', side='buy', tp_price=1879.0,
                                     sl_price=sl_price, trail_offset=None, qty=qty,
                                     coid=attach_coid))


def __test_bybit_hedge_amend_whose_layers_cannot_be_journalled_leaves_no_write_record__(
        tmp_path, monkeypatch):
    """A hedge amend that never left (its layers' journal write failed) leaves no record behind.

    The layers are written before the write is journalled, as the request's
    first step: when they fail the request is never sent, as before the
    journal held writes, and no write of it stays journalled.
    """
    __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "hedge-amend-layers-fail")
    persist = plugin._persist_trading_stop_layers

    def failing_persist(_idx):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(plugin, '_persist_trading_stop_layers', failing_persist)
    with pytest.raises(sqlite3.OperationalError):
        __test_helper_hedge_attach(plugin)
    monkeypatch.setattr(plugin, '_persist_trading_stop_layers', persist)

    assert __test_helper_position_writes(plugin, 2) == []
    assert [call[0] for call in plugin.calls] == []


def __test_helper_unjournalled_attach_then_stop_loss_modifies(
        tmp_path, monkeypatch, name: str, how: str):
    """A netting exit attached without a journalled write, then its stop-loss dropped and put back.

    ``how``: ``'upgrade'``, the attach sent by the plugin before the journal
    held writes (no write recorded at all), or ``'journal_failed'``, the
    attach's journal write failing (the write is sent all the same). The
    modifies are the core's (the same row re-attached) and journalled, each
    answered 300 ms after it left. Returns ``(plugin, drop)``: ``drop`` the
    journalled write that took the stop-loss off.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}, {}])
    _attach_store(plugin, tmp_path, name)
    store = plugin.store_ctx
    replace = store.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == TRADING_STOP_WRITES_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    with monkeypatch.context() as unjournalled:
        if how == 'upgrade':
            unjournalled.setattr(plugin, '_open_trading_stop_write', lambda *_args: None)
        else:
            unjournalled.setattr(store, 'replace_keyed_events', failing_replace)
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    assert __test_helper_position_writes(plugin) == []
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(), _trail_exit_envelope(sl_price=None)))
    drop = __test_helper_position_writes(plugin)[-1]
    now[0] += 600_000
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(sl_price=None), _trail_exit_envelope()))
    now[0] += 600_000
    return plugin, drop


@pytest.mark.parametrize('at', ['in_trail', 'pre_send', 'flight', 'post_answer', 'lead_in'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_stop_loss_fire_around_a_drop_after_an_unjournalled_attach_is_the_exits__(
        tmp_path, monkeypatch, how, at):
    """The stop-loss of an attach the history does not show still stood until a drop landed.

    The attach put the stop-loss on the venue without a journalled write;
    the drop's write is the lifetime's first journalled one. Until the venue
    surely took the drop, it may still have carried the attach's stop-loss:
    a fire around the drop is the exit's own when nothing else can have
    carried a stop-loss, never external.
    """
    plugin, drop = __test_helper_unjournalled_attach_then_stop_loss_modifies(
        tmp_path, monkeypatch, f"unjournalled-attach-{how}-{at}", how)
    assert drop.answered_ms is not None and not drop.fields[1]
    exec_ms = {'in_trail': drop.sent_ms - VENUE_CLOCK_TRAIL_MAX_MS + 1,
               'pre_send': drop.sent_ms - 1,
               'flight': drop.sent_ms + 150,
               'post_answer': drop.answered_ms + 1,
               'lead_in': drop.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1}[at]
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(
        __test_helper_netting_stop_fire('fire', exec_ms), plugin._market)

    assert [(event.pine_id, event.leg_type) for event in events] == [
        ('Trail-X', LegType.STOP_LOSS)]
    assert entered == []


def __test_helper_unjournalled_exit_writes(tmp_path, monkeypatch, name: str, how: str, steps,
                                           *, held: bool = False):
    """Netting writes of ``Trail-X`` and ``Trail-Y`` the history does not show, then a journalled one.

    ``how``: ``'upgrade'``, the writes sent by the plugin before the journal
    held writes (then a restart), or ``'journal_failed'``, their journal
    writes failing (sent all the same). ``steps`` run in that span, each ten
    minutes after the one before, every write answered 300 ms after it left:
    ``'aX'`` attaches ``Trail-X`` with its stop-loss, ``'dX'`` is the core's
    modify dropping it, ``'cX'`` its cancel (a clear). ``held`` journals the
    run's filled ``Long`` entry first, so the run holds the position the
    stops protect. Returns ``(plugin, store, identity, now, shapes)`` with
    the span's last write answered.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, name)
    if held:
        plugin.store_ctx.upsert_order(
            'entry-Long', symbol='BTCUSDT', side='buy', qty=0.004, filled_qty=0.004,
            state='confirmed', intent_key='entry-Long', pine_entry_id='Long',
            extras={'kind': ENTRY_KIND_POSITION})
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    shapes = {'X': {}, 'Y': dict(pine_id='Trail-Y', tp_price=120000.0, sl_price=95000.0,
                                 trail_offset=80.0, bar_ts_ms=1_752_600_060_000)}
    replace = plugin.store_ctx.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == TRADING_STOP_WRITES_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    with monkeypatch.context() as unjournalled:
        if how == 'upgrade':
            unjournalled.setattr(plugin, '_open_trading_stop_write', lambda *_args: None)
        else:
            unjournalled.setattr(plugin.store_ctx, 'replace_keyed_events', failing_replace)
        for step in steps:
            kind, shape = step[0], shapes[step[1]]
            plugin._responses.append({})
            if kind == 'a':
                asyncio.run(plugin.execute_exit(_trail_exit_envelope(**shape)))
            elif kind == 'd':
                asyncio.run(plugin.modify_exit(_trail_exit_envelope(**shape), _trail_exit_envelope(
                    **{**shape, 'sl_price': None})))
            else:
                assert __test_helper_cancel_trail_exit(plugin, pine_id=f"Trail-{step[1]}") is True
            now[0] += 600_000
    assert __test_helper_position_writes(plugin) == []
    if how == 'upgrade':
        plugin = __test_helper_restart(plugin, store, identity)
        __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    return plugin, store, identity, now, shapes


@pytest.mark.parametrize('delivery', ['late', 'adoption'])
@pytest.mark.parametrize('lead_ms', [VENUE_CLOCK_TRAIL_MAX_MS - 1, 1])
@pytest.mark.parametrize('steps', [['aX'], ['aX', 'aY'], ['aX', 'dX'], ['aX', 'aY', 'dX']])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_stop_fire_before_an_unjournalled_rows_writing_is_ambiguous_after_its_drop__(
        tmp_path, monkeypatch, how, steps, lead_ms, delivery):
    """A fire within the trail bound before a row's writing the journal does not show is ambiguous.

    ``Trail-X`` attached with its stop-loss before the journal held writes
    (``steps``, with ``Trail-Y`` attached after it, and the stop-loss dropped
    there too). The position's first journalled write is ``Trail-X``'s
    modify dropping the stop-loss (moving the take-profit when it was
    dropped already): neither the journal nor the row shows the stop-loss
    the attach put on. A stop-loss fire stamped within the venue clock trail
    bound before ``Trail-X``'s row was written came from its stop only if
    the venue clock trailed: it claims nothing and is left to the reconcile,
    never external, also when it is delivered after the drop.
    """
    plugin, store, identity, now, _shapes = __test_helper_unjournalled_exit_writes(
        tmp_path, monkeypatch,
        f"unjournalled-writing-band-{how}-{'-'.join(steps)}-{lead_ms}-{delivery}", how, steps)
    row = next(row for row in _active_netting_ownership_rows(plugin)
               if row.pine_entry_id == 'Trail-X')
    since = bracket_stood_since_ms(row)
    plugin._responses.append({})
    if 'dX' in steps:
        asyncio.run(plugin.modify_exit(_trail_exit_envelope(sl_price=None), _trail_exit_envelope(
            sl_price=None, tp_price=111000.0)))
    else:
        asyncio.run(plugin.modify_exit(_trail_exit_envelope(),
                                       _trail_exit_envelope(sl_price=None)))
    assert not __test_helper_position_writes(plugin)[-1].fields[1]
    now[0] += 600_000
    fire = __test_helper_netting_stop_fire('fire', since - lead_ms)
    if delivery == 'adoption':
        fresh = __test_helper_restart(plugin, store, identity)
        monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fire]))

        assert asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0])) == []
        assert fresh._attribute_venue_bracket_execution(fire, fresh._market) == ([], True)
        return
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    assert plugin._backfill_one_execution(fire, plugin._market) == []
    assert entered == [True]


@pytest.mark.parametrize('delivery', ['live', 'late', 'adoption'])
@pytest.mark.parametrize('at', ['landed', 'halfway', 'before_second'])
@pytest.mark.parametrize('first', ['X', 'Y'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_stop_loss_fire_after_an_unjournalled_drop_of_another_exit_is_no_exits__(
        tmp_path, monkeypatch, how, first, at, delivery):
    """A stop-loss fire after a write the history does not show took the stop-loss off is no exit's.

    ``Trail-X`` and ``Trail-Y`` both put a stop-loss on the position; one
    exit's modify dropped its own, replacing the position's whole trading
    stop, before the journal held the writes. The other exit's stop-loss
    stood no more although its row still declared one until its own
    journalled modify dropped it. A fire between the two drops is the run's
    in no delivery.
    """
    second = 'Y' if first == 'X' else 'X'
    plugin, store, identity, now, shapes = __test_helper_unjournalled_exit_writes(
        tmp_path, monkeypatch, f"unjournalled-drop-{how}-{first}-{at}-{delivery}", how,
        ['aX', 'aY', f"d{first}"])
    landed_ms = now[0] - 600_000 + 300
    plugin._responses.append({})
    shape = shapes[second]
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(**shape),
                                   _trail_exit_envelope(**{**shape, 'sl_price': None})))
    drop = __test_helper_position_writes(plugin)[-1]
    assert not drop.fields[1]
    exec_ms = {'landed': landed_ms + VENUE_CLOCK_LEAD_MAX_MS,
               'halfway': (landed_ms + drop.sent_ms) // 2,
               'before_second': drop.sent_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1}[at]
    fire = __test_helper_netting_stop_fire('fire', exec_ms)
    now[0] += 600_000
    if delivery == 'adoption':
        fresh = __test_helper_restart(plugin, store, identity)
        monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fire]))

        assert asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0])) == []
        assert fresh._attribute_venue_bracket_execution(fire, fresh._market) == ([], False)
        return
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    if delivery == 'live':
        events = plugin._translate_executions({'topic': 'execution', 'data': [fire]},
                                              plugin._market)
    else:
        events = plugin._backfill_one_execution(fire, plugin._market)

    assert events == []
    assert entered == [False]


@pytest.mark.parametrize('first', ['X', 'Y'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_stop_loss_fire_after_an_unjournalled_drop_of_another_exit_is_the_failsafes__(
        tmp_path, monkeypatch, how, first):
    """With a native fail-safe stop standing, that fire is the fail-safe's, never the other exit's."""
    second = 'Y' if first == 'X' else 'X'
    plugin, _store, _identity, now, shapes = __test_helper_unjournalled_exit_writes(
        tmp_path, monkeypatch, f"unjournalled-drop-failsafe-{how}-{first}", how,
        ['aX', 'aY', f"d{first}"])
    landed_ms = now[0] - 600_000 + 300
    plugin._responses.append({})
    shape = shapes[second]
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(**shape),
                                   _trail_exit_envelope(**{**shape, 'sl_price': None})))
    drop = __test_helper_position_writes(plugin)[-1]
    __test_helper_other_stop(plugin, monkeypatch, 'failsafe_journalled', 1_752_600_000_000)
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', (landed_ms + drop.sent_ms) // 2), plugin._market)

    assert [(event.pine_id, event.from_entry, event.leg_type) for event in events] == [
        ('SL-part', 'Long', LegType.STOP_LOSS)]
    assert entered == []


@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_stop_loss_fire_after_an_unjournalled_clear_is_not_the_remaining_exits__(
        tmp_path, monkeypatch, how):
    """A fire after a clear the history does not show is not the exit still live.

    ``Trail-X`` and ``Trail-Y`` attached, then ``Trail-Y``'s cancel cleared
    the position's trading stop before the journal held the writes: the
    venue carried nothing of the run, although ``Trail-X``'s row still
    declares its stop-loss. A stop-loss fire before ``Trail-X``'s first
    journalled write (a modify of its take-profit) is not ``Trail-X``'s.
    """
    plugin, _store, _identity, now, _shapes = __test_helper_unjournalled_exit_writes(
        tmp_path, monkeypatch, f"unjournalled-clear-{how}", how, ['aX', 'aY', 'cY'], held=True)
    cleared_ms = now[0] - 600_000 + 300
    plugin._responses.append({})
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(),
                                   _trail_exit_envelope(tp_price=111000.0)))
    modify = __test_helper_position_writes(plugin)[-1]
    assert modify.fields == (True, True, True)
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', (cleared_ms + modify.sent_ms) // 2), plugin._market)

    assert events == []
    assert entered == [False]


@pytest.mark.parametrize('at', ['pre_send', 'flight', 'post_answer', 'lead_in'])
def __test_bybit_hedge_stop_loss_fire_around_a_drop_after_an_unjournalled_amend_is_the_exits__(
        tmp_path, monkeypatch, at):
    """A hedge leg's stop-loss from an amend the history does not show stood until a drop landed.

    The run holds the short leg (its filled entry row keeps the guard's
    record of the leg's trading stop). ``X``'s first amend left before the
    journal held writes; its modify dropping the stop-loss is its first
    journalled write and knew the leg carried ``X``'s stop-loss. A fire
    around the drop is ``X``'s own.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, f"hedge-unjournalled-amend-{at}")
    plugin.store_ctx.upsert_order(
        'entry-S', symbol='BTCUSDT', side='sell', qty=0.02, filled_qty=0.02, state='confirmed',
        intent_key='entry-S', pine_entry_id='S', extras={'kind': ENTRY_KIND_POSITION})
    with monkeypatch.context() as unjournalled:
        unjournalled.setattr(plugin, '_open_trading_stop_write', lambda *_args: None)
        __test_helper_hedge_attach(plugin, exit_id='X', from_entry='S', attach_coid='attach-x')
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    __test_helper_hedge_attach(plugin, exit_id='X', from_entry='S', attach_coid='attach-x',
                               sl_price=None)
    drop = __test_helper_position_writes(plugin, 2)[-1]
    assert drop.answered_ms is not None and not drop.fields[1]
    exec_ms = {'pre_send': drop.sent_ms - 1, 'flight': drop.sent_ms + 150,
               'post_answer': drop.answered_ms + 1,
               'lead_in': drop.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1}[at]
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(_venue_stop_execution(
        execId='fire', orderId='venue-fire', stopOrderType='StopLoss', side='Buy',
        execQty='0.02', closedSize='0.02', execTime=str(exec_ms)), plugin._market)

    assert [(event.pine_id, event.leg_type) for event in events] == [('X', LegType.STOP_LOSS)]
    assert entered == []


@pytest.mark.parametrize('delivery', ['live', 'late'])
@pytest.mark.parametrize('at', ['start_band', 'attach_band'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_second_exits_attach_band_stays_split_after_it_drops_its_stop_loss__(
        tmp_path, monkeypatch, how, at, delivery):
    """The exit the first journalled write attaches has no past before that write.

    ``Trail-X`` attached without a journalled write; ``Trail-Y``'s attach is
    the position's first journalled write, and its modify drops its
    stop-loss ten minutes later. A stop-loss fire while ``Trail-Y``'s attach
    was in flight, processed after the drop, is still the run's stop split
    between both exits: ``Trail-Y`` declared its stop-loss then, and nothing
    of it stood before its attach that could have lacked it. One just
    before ``Trail-Y``'s row was written (within the venue clock trail bound)
    is ``Trail-X``'s alone if it executed before the writing, and split if
    after: ambiguous.
    """
    plugin, _store, _identity, now, _shapes = __test_helper_unjournalled_exit_writes(
        tmp_path, monkeypatch, f"second-attach-then-drop-{how}-{at}-{delivery}", how, ['aX'])
    plugin._responses.append({})
    asyncio.run(plugin.execute_exit(__test_helper_trail_y()))
    second = next(row for row in _active_netting_ownership_rows(plugin)
                  if row.pine_entry_id == 'Trail-Y')
    attach = __test_helper_attach_writes(plugin, second)[-1]
    now[0] += 600_000
    plugin._responses.append({})
    asyncio.run(plugin.modify_exit(__test_helper_trail_y(), __test_helper_trail_y(sl_price=None)))
    now[0] += 600_000
    exec_ms = (bracket_stood_since_ms(second) - 500 if at == 'start_band'
               else attach.sent_ms + 100)
    fire = __test_helper_netting_stop_fire('fire', exec_ms) | {
        'execQty': '0.004', 'closedSize': '0.004'}
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    if delivery == 'live':
        events = plugin._translate_executions({'topic': 'execution', 'data': [fire]},
                                              plugin._market)
    else:
        events = plugin._backfill_one_execution(fire, plugin._market)

    if at == 'start_band':
        assert events == []
        assert entered == [True]
        return
    assert [(event.pine_id, event.fill_qty) for event in events] == [
        ('Trail-X', pytest.approx(0.002)), ('Trail-Y', pytest.approx(0.002))]
    assert entered == []


@pytest.mark.parametrize('at', ['start_band', 'attach_band'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_stop_fire_in_a_second_exits_attach_band_after_an_unjournalled_attach_is_split__(
        tmp_path, monkeypatch, how, at):
    """The second exit's attach band splits both exits when the first exit's attach is not in the history.

    ``Trail-X`` attached long before, without a journalled write.
    ``Trail-Y``'s journalled attach knew the position carried
    ``Trail-X``'s stop-loss when it left: a fire while its write was in
    flight is the run's stop whichever the venue carried, split between both
    exits oldest first. One just before ``Trail-Y``'s row was written (within
    the venue clock trail bound) is ``Trail-X``'s alone or split, by which
    side of the writing it executed on: ambiguous.
    """
    plugin, _store, _identity, now, _shapes = __test_helper_unjournalled_exit_writes(
        tmp_path, monkeypatch, f"unjournalled-second-attach-{how}-{at}", how, ['aX'])
    plugin._responses.append({})
    asyncio.run(plugin.execute_exit(__test_helper_trail_y()))
    second = next(row for row in _active_netting_ownership_rows(plugin)
                  if row.pine_entry_id == 'Trail-Y')
    attach = __test_helper_attach_writes(plugin, second)[-1]
    now[0] += 600_000
    exec_ms = (bracket_stood_since_ms(second) - 500 if at == 'start_band'
               else attach.sent_ms + 100)
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', exec_ms) | {'execQty': '0.004', 'closedSize': '0.004'}, plugin._market)

    if at == 'start_band':
        assert events == []
        assert entered == [True]
        return
    assert [(event.pine_id, event.fill_qty) for event in events] == [
        ('Trail-X', pytest.approx(0.002)), ('Trail-Y', pytest.approx(0.002))]
    assert entered == []


def __test_helper_short_leg(tmp_path, monkeypatch, name: str) -> SimpleNamespace:
    """The run's short hedge leg (``positionIdx`` 2) with exits of their own levels, written as the core does.

    The run holds 0.04 of the leg (its filled ``S`` entry row). Each exit
    persists its own ownership row with only its own levels, and every
    write of the leg sends the levels merged over the exits owning it (the
    highest take-profit and the lowest stop-loss of the short), each
    answered 300 ms after it left (``answers``: when). Returns the leg's
    ``plugin``, ``now`` and ``answers`` with ``attach(exit_id, tp=..., sl=...)``
    (returns when the write left), ``cancel(exit_id)``, ``restart()``,
    ``fire(kind, exec_ms)`` and ``judge(fire, delivery)``: ``(bookings as
    (exit id, leg type, quantity), external verdicts)``, a fire the adoption
    does not read back counting as external.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, name)
    plugin._position_mode = POSITION_MODE_HEDGE
    plugin.store_ctx.upsert_order(
        'entry-S', symbol='BTCUSDT', side='sell', qty=0.04, filled_qty=0.04, state='confirmed',
        intent_key='entry-S', pine_entry_id='S', extras={'kind': ENTRY_KIND_POSITION})
    leg = SimpleNamespace(plugin=plugin, now=now, answers=[], levels={})

    def hook() -> None:
        original = leg.plugin._call

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            result = await original(endpoint, params, method=method, body=body, auth=auth)
            if endpoint == '/v5/position/trading-stop':
                now[0] += 300
                leg.answers.append(now[0])
            return result

        monkeypatch.setattr(leg.plugin, '_call', call)

    def restart() -> None:
        leg.plugin = __test_helper_restart(leg.plugin, store, identity)
        leg.plugin._position_mode = POSITION_MODE_HEDGE
        hook()

    def write(coid: str) -> int:
        tps = [levels['tp'] for levels in leg.levels.values() if 'tp' in levels]
        sls = [levels['sl'] for levels in leg.levels.values() if 'sl' in levels]
        sent = now[0]
        leg.plugin._responses.append({})
        asyncio.run(leg.plugin.amend_bracket(
            'BTCUSDT', '2', side='buy', tp_price=max(tps) if tps else None,
            sl_price=min(sls) if sls else None, trail_offset=None, qty=0.02, coid=coid))
        return sent

    def attach(exit_id: str, **levels: float) -> int:
        leg.levels[exit_id] = dict(levels)
        create_bracket_ownership_row(
            leg.plugin.store_ctx, coid=f"attach-{exit_id.lower()}:2", symbol='BTCUSDT.P',
            side='buy', qty=0.02, intent_key=f"{exit_id}\x00S", pine_entry_id=exit_id,
            from_entry='S', leg_id='2', attach_coid=f"attach-{exit_id.lower()}",
            tp_price=levels.get('tp'), sl_price=levels.get('sl'), trail_price=None,
            trail_offset=None)
        return write(f"attach-{exit_id.lower()}")

    def cancel(exit_id: str) -> int:
        coid = f"attach-{exit_id.lower()}:2"
        update_bracket_ownership_state(
            leg.plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_CLEARING,
            extras_patch={EXTRAS_KEY_BRACKET_OWN_CLEAR_COID: f"clear-{exit_id.lower()}"})
        del leg.levels[exit_id]
        sent = write(f"clear-{exit_id.lower()}")
        update_bracket_ownership_state(
            leg.plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
        return sent

    def fire(kind: str, exec_ms: int) -> dict:
        return _venue_stop_execution(
            execId='fire', orderId='venue-fire',
            stopOrderType='StopLoss' if kind == 'sl' else 'TakeProfit', side='Buy',
            execQty='0.04', closedSize='0.04', execTime=str(exec_ms))

    def judge(fired: dict, delivery: str):
        now[0] += 600_000
        if delivery == 'adoption':
            fresh = __test_helper_restart(leg.plugin, store, identity)
            fresh._position_mode = POSITION_MODE_HEDGE
            monkeypatch.setattr(fresh, '_drain_deriv_exec_window',
                                __test_helper_window_drain([fired]))
            if not asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0])):
                return [], [False]
            claims, ambiguous = fresh._attribute_venue_bracket_execution(fired, fresh._market)
            return ([(pine_id, leg_type, pytest.approx(qty))
                     for pine_id, _entry, leg_type, qty in claims], [True] if ambiguous else [])
        entered = __test_helper_record_verdicts(leg.plugin, monkeypatch)
        if delivery == 'live':
            events = leg.plugin._translate_executions(
                {'topic': 'execution', 'data': [fired]}, leg.plugin._market)
        else:
            events = leg.plugin._backfill_one_execution(fired, leg.plugin._market)
        return ([(event.pine_id, event.leg_type, pytest.approx(event.fill_qty))
                 for event in events], entered)

    leg.restart, leg.attach, leg.cancel, leg.fire, leg.judge = restart, attach, cancel, fire, judge
    hook()
    return leg


@pytest.mark.parametrize('delivery', ['live', 'late', 'adoption'])
@pytest.mark.parametrize('fired', ['sl', 'tp'])
@pytest.mark.parametrize('order', ['bare_gap', 'overlap'])
def __test_bybit_hedge_fire_in_one_window_with_a_release_and_a_later_attach_is_ambiguous__(
        tmp_path, monkeypatch, order, fired, delivery):
    """A fire whose clock window holds a release and a later attach is no single reading's.

    On the short leg ``X`` and, three seconds later, ``Y`` attach (``Y`` does
    not change the merged levels); ten minutes later ``X``'s cancel lands
    ``Y``'s levels. Three seconds apart, ``Y``'s cancel clears the leg and
    ``Z`` attaches (``bare_gap``), or ``Z`` attaches before ``Y``'s cancel
    (``overlap``). A fire stamped 60 ms past the venue clock lead bound of
    ``X``'s clear, about three seconds after the last write was answered, may
    have executed while the venue carried ``Y``'s stop, nothing or the
    merged ``Y`` and ``Z`` stop, or ``Z``'s: readings that book differently,
    none of them excluded, so it is left to the reconcile. Never ``Y`` and
    ``Z`` together where ``Z``'s attach left after ``Y``'s clear: no state of
    the venue held both.
    """
    leg = __test_helper_short_leg(tmp_path, monkeypatch, f"one-window-{order}-{fired}-{delivery}")
    leg.attach('X', tp=1879.0, sl=1887.0)
    leg.now[0] += 3_000
    leg.attach('Y', tp=1870.0, sl=1890.0)
    leg.now[0] += 600_000
    leg.cancel('X')
    x_clear_answered = leg.answers[-1]
    leg.now[0] += 3_000
    if order == 'bare_gap':
        leg.cancel('Y')
        leg.now[0] += 3_000
        leg.attach('Z', tp=1860.0, sl=1895.0)
    else:
        leg.attach('Z', tp=1860.0, sl=1895.0)
        leg.now[0] += 3_000
        leg.cancel('Y')
    exec_ms = x_clear_answered + VENUE_CLOCK_LEAD_MAX_MS + 60
    assert exec_ms > leg.answers[-1]

    bookings, entered = leg.judge(leg.fire(fired, exec_ms), delivery)

    assert bookings == []
    assert entered == ([False] if delivery == 'adoption' else [True])


@pytest.mark.parametrize('delivery', ['live', 'late', 'adoption'])
@pytest.mark.parametrize('fired', ['StopLoss', 'TakeProfit'])
def __test_bybit_netting_fire_in_one_window_with_a_clear_and_a_later_attach_is_ambiguous__(
        tmp_path, monkeypatch, fired, delivery):
    """The one-way position's fire whose clock window holds a clear and a later attach is ambiguous.

    Ten minutes apart, ``Trail-X`` attaches on the long position and its
    cancel clears the trading stop, then ``Trail-Y`` attaches; ten minutes
    later ``Trail-Y``'s cancel clears it and three seconds later ``Trail-Z``
    attaches. A fire stamped five seconds after ``Trail-Y``'s clear was
    answered, past ``Trail-Z``'s answer, may have executed while the venue
    still carried ``Trail-Y``'s stop, nothing, or ``Trail-Z``'s: never
    booked to ``Trail-Y`` and ``Trail-Z`` together, nor to either alone.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(
        tmp_path, f"netting-one-window-{fired}-{delivery}")
    plugin.store_ctx.upsert_order(
        'entry-Long', symbol='BTCUSDT', side='buy', qty=0.006, filled_qty=0.006,
        state='confirmed', intent_key='entry-Long', pine_entry_id='Long',
        extras={'kind': ENTRY_KIND_POSITION})
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    answers: list[int] = []

    def attach(exit_id: str) -> None:
        plugin._responses.append({})
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(
            **__test_helper_GRID_NETTING[exit_id],
            bar_ts_ms=1_752_600_000_000 + 60_000 * 'XYZ'.index(exit_id))))
        answers.append(now[0])

    def cancel(exit_id: str) -> None:
        plugin._responses.append({})
        assert __test_helper_cancel_trail_exit(plugin, pine_id=f"Trail-{exit_id}") is True
        answers.append(now[0])

    attach('X')
    now[0] += 600_000
    cancel('X')
    now[0] += 600_000
    attach('Y')
    now[0] += 600_000
    cancel('Y')
    y_clear_answered = answers[-1]
    now[0] += 3_000
    attach('Z')
    exec_ms = y_clear_answered + 5_000
    assert answers[-1] < exec_ms < y_clear_answered + VENUE_CLOCK_LEAD_MAX_MS
    fire = __test_helper_netting_stop_fire('fire', exec_ms, stop_type=fired) | {
        'execQty': '0.006', 'closedSize': '0.006'}
    now[0] += 600_000
    if delivery == 'adoption':
        fresh = __test_helper_restart(plugin, store, identity)
        monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fire]))

        assert asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0])) == []
        assert fresh._attribute_venue_bracket_execution(fire, fresh._market) == ([], True)
        return
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    if delivery == 'live':
        events = plugin._translate_executions({'topic': 'execution', 'data': [fire]},
                                              plugin._market)
    else:
        events = plugin._backfill_one_execution(fire, plugin._market)

    assert events == []
    assert entered == [True]


#: The bookings of :func:`__test_bybit_hedge_exits_of_different_fields_are_booked_by_their_own_fields__`,
#: by ``(shape, fired field, when)``: taken from a run of the committed plugin
#: (the same for a fresh run and after a restart, for every delivery);
#: ``None`` is a fire booked as no exit's, not ambiguous.
__test_helper_SPLIT_FIELDS_BOOKINGS = {
    ('tp_sl', 'sl', 'long_after'): [('Y', 0.04)],
    ('tp_sl', 'sl', 'modify_x'): [('Y', 0.04)],
    ('tp_sl', 'sl', 'modify_y'): [('Y', 0.04)],
    ('tp_sl', 'sl', 'cancel_x'): [('Y', 0.04)],
    ('tp_sl', 'sl', 'cancel_y'): None,
    ('tp_sl', 'tp', 'long_after'): [('X', 0.04)],
    ('tp_sl', 'tp', 'modify_x'): [('X', 0.04)],
    ('tp_sl', 'tp', 'modify_y'): [('X', 0.04)],
    ('tp_sl', 'tp', 'cancel_x'): None,
    ('tp_sl', 'tp', 'cancel_y'): [('X', 0.04)],
    ('sl_tp', 'sl', 'long_after'): [('X', 0.04)],
    ('sl_tp', 'sl', 'modify_x'): [('X', 0.04)],
    ('sl_tp', 'sl', 'modify_y'): [('X', 0.04)],
    ('sl_tp', 'sl', 'cancel_x'): None,
    ('sl_tp', 'sl', 'cancel_y'): [('X', 0.04)],
    ('sl_tp', 'tp', 'long_after'): [('Y', 0.04)],
    ('sl_tp', 'tp', 'modify_x'): [('Y', 0.04)],
    ('sl_tp', 'tp', 'modify_y'): [('Y', 0.04)],
    ('sl_tp', 'tp', 'cancel_x'): [('Y', 0.04)],
    ('sl_tp', 'tp', 'cancel_y'): None,
    ('both_tp', 'sl', 'long_after'): [('X', 0.04)],
    ('both_tp', 'sl', 'modify_x'): [('X', 0.04)],
    ('both_tp', 'sl', 'modify_y'): [('X', 0.04)],
    ('both_tp', 'sl', 'cancel_x'): None,
    ('both_tp', 'sl', 'cancel_y'): [('X', 0.04)],
    ('both_tp', 'tp', 'long_after'): [('X', 0.02), ('Y', 0.02)],
    ('both_tp', 'tp', 'modify_x'): [('X', 0.02), ('Y', 0.02)],
    ('both_tp', 'tp', 'modify_y'): [('X', 0.02), ('Y', 0.02)],
    ('both_tp', 'tp', 'cancel_x'): [('Y', 0.04)],
    ('both_tp', 'tp', 'cancel_y'): [('X', 0.04)],
}


@pytest.mark.parametrize('delivery', ['live', 'late', 'adoption'])
@pytest.mark.parametrize('restart', [False, True])
@pytest.mark.parametrize('when', ['long_after', 'modify_x', 'modify_y', 'cancel_x', 'cancel_y'])
@pytest.mark.parametrize('fired', ['sl', 'tp'])
@pytest.mark.parametrize('shape', ['tp_sl', 'sl_tp', 'both_tp'])
def __test_bybit_hedge_exits_of_different_fields_are_booked_by_their_own_fields__(
        tmp_path, monkeypatch, shape, fired, when, restart, delivery):
    """A hedge leg's fire belongs to the exits whose own levels put the fired field on.

    Two exits of the short leg declare different fields: ``tp_sl``, ``X``
    a take-profit only and ``Y`` a stop-loss only; ``sl_tp`` the mirror;
    ``both_tp``, ``X`` both and ``Y`` a take-profit only. Every write of the
    leg carries the merge of both, so its fields say nothing of which exit
    asked for which: a fire long after the attaches, in the flight of a
    modify of either exit, or after either exit's cancel, in a fresh run
    and after a restart, is booked exactly as the committed plugin booked
    it, never to an exit for a field it did not declare.
    """
    leg = __test_helper_short_leg(
        tmp_path, monkeypatch, f"split-fields-{shape}-{fired}-{when}-{restart}-{delivery}")
    own = {'tp_sl': ({'tp': 1879.0}, {'sl': 1887.0}), 'sl_tp': ({'sl': 1887.0}, {'tp': 1879.0}),
           'both_tp': ({'tp': 1879.0, 'sl': 1887.0}, {'tp': 1879.0})}[shape]
    leg.attach('X', **own[0])
    leg.now[0] += 60_000
    leg.attach('Y', **own[1])
    leg.now[0] += 600_000
    if restart:
        leg.restart()
    if when == 'long_after':
        leg.now[0] += 3_600_000
        exec_ms = leg.now[0]
    elif when.startswith('modify'):
        exit_id = when[-1].upper()
        moved = {name: level + (1.0 if name == 'sl' else -1.0)
                 for name, level in leg.levels[exit_id].items()}
        exec_ms = leg.attach(exit_id, **moved) + 150
    else:
        leg.cancel(when[-1].upper())
        leg.now[0] += 3_600_000
        exec_ms = leg.now[0]
    leg_type = LegType.STOP_LOSS if fired == 'sl' else LegType.TAKE_PROFIT
    expected = __test_helper_SPLIT_FIELDS_BOOKINGS[(shape, fired, when)]

    bookings, entered = leg.judge(leg.fire(fired, exec_ms), delivery)

    if expected is None:
        assert (bookings, entered) == ([], [False])
    else:
        assert (bookings, entered) == (
            [(exit_id, leg_type, pytest.approx(qty)) for exit_id, qty in expected], [])


@pytest.mark.parametrize('delivery', ['live', 'late', 'adoption'])
@pytest.mark.parametrize('at', ['after_x', 'halfway', 'before_y'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_hedge_stop_loss_fire_before_an_exit_declared_one_is_no_exits__(
        tmp_path, monkeypatch, how, at, delivery):
    """A hedge leg's stop-loss fire from before any exit put one on is no exit's.

    Before the journal held the writes (``how``), ``X`` attached a
    take-profit only, then ``Y`` a stop-loss only; ``Y``'s journalled
    modify knows the leg carried both exits' levels. A stop-loss fire while
    the leg carried ``X``'s take-profit alone is not ``X``'s: it never
    declared a stop-loss, whatever the merged write after it carried.
    """
    leg = __test_helper_short_leg(tmp_path, monkeypatch, f"hedge-tp-only-{how}-{at}-{delivery}")
    replace = leg.plugin.store_ctx.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == TRADING_STOP_WRITES_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    with monkeypatch.context() as unjournalled:
        if how == 'upgrade':
            unjournalled.setattr(leg.plugin, '_open_trading_stop_write', lambda *_args: None)
        else:
            unjournalled.setattr(leg.plugin.store_ctx, 'replace_keyed_events', failing_replace)
        leg.attach('X', tp=1879.0)
        x_answered = leg.answers[-1]
        leg.now[0] += 600_000
        y_since = leg.now[0]
        leg.attach('Y', sl=1887.0)
        leg.now[0] += 600_000
    if how == 'upgrade':
        leg.restart()
    leg.attach('Y', sl=1888.0)
    exec_ms = {'after_x': x_answered + VENUE_CLOCK_LEAD_MAX_MS,
               'halfway': (x_answered + y_since) // 2,
               'before_y': y_since - VENUE_CLOCK_TRAIL_MAX_MS - 1}[at]

    assert leg.judge(leg.fire('sl', exec_ms), delivery) == ([], [False])


@pytest.mark.parametrize('delivery', ['late', 'adoption'])
@pytest.mark.parametrize(('at', 'fired'), [
    ('x_writing', 'sl'), ('x_writing', 'trail'), ('y_writing', 'tp'), ('y_writing', 'trail'),
])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_hedge_fire_before_an_unjournalled_writing_is_judged_by_the_fields_it_could_put_on__(
        tmp_path, monkeypatch, how, at, fired, delivery):
    """Only a field the row may have put on makes a fire before its unjournalled writing ambiguous.

    Before the journal held the writes (``how``), ``X`` attached a
    take-profit only, then ``Y`` a stop-loss only; ``Y``'s journalled modify
    records each exit's own levels. Within the venue clock trail bound before
    ``X``'s writing a stop-loss or trailing-stop fire is no exit's: ``X``
    put neither on in any record of its levels, and no exit of the leg ever
    declared a trailing stop. Before ``Y``'s writing a take-profit fire is
    ``X``'s on either side of it (``Y`` never declared one), a trailing-stop
    fire no exit's.
    """
    leg = __test_helper_short_leg(
        tmp_path, monkeypatch, f"hedge-writing-band-{how}-{at}-{fired}-{delivery}")
    replace = leg.plugin.store_ctx.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == TRADING_STOP_WRITES_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    with monkeypatch.context() as unjournalled:
        if how == 'upgrade':
            unjournalled.setattr(leg.plugin, '_open_trading_stop_write', lambda *_args: None)
        else:
            unjournalled.setattr(leg.plugin.store_ctx, 'replace_keyed_events', failing_replace)
        x_sent = leg.attach('X', tp=1879.0)
        leg.now[0] += 600_000
        y_sent = leg.attach('Y', sl=1887.0)
        leg.now[0] += 600_000
    if how == 'upgrade':
        leg.restart()
    leg.attach('Y', sl=1888.0)
    exec_ms = (x_sent if at == 'x_writing' else y_sent) - VENUE_CLOCK_TRAIL_MAX_MS + 1
    fire = (leg.fire(fired, exec_ms) if fired != 'trail' else _venue_stop_execution(
        execId='fire', orderId='venue-fire', stopOrderType='TrailingStop', side='Buy',
        execQty='0.04', closedSize='0.04', execTime=str(exec_ms)))

    bookings, entered = leg.judge(fire, delivery)

    if fired == 'tp':
        assert (bookings, entered) == ([('X', LegType.TAKE_PROFIT, pytest.approx(0.04))], [])
    else:
        assert (bookings, entered) == ([], [False])


@pytest.mark.parametrize('delivery', ['late', 'adoption'])
@pytest.mark.parametrize('fired', ['StopLoss', 'TakeProfit'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
def __test_bybit_netting_fire_before_an_unjournalled_writing_of_an_exit_without_the_field_is_ambiguous__(
        tmp_path, monkeypatch, how, fired, delivery):
    """On the one-way position the levels an unjournalled writing put on are not known for any field.

    ``Trail-X`` attached a take-profit and a trailing stop, no stop-loss,
    before the journal held the writes; its modify moving the take-profit is
    the position's first journalled write. Its row, the write and the
    position's prior state show no stop-loss, as they would after an
    unjournalled modify that dropped one: the one-way position's records hold
    the whole stop the last writing exit sent, never an exit's levels at
    its attach. A fire within the venue clock trail bound before the row's
    writing, of the take-profit it declares or of the stop-loss it may have
    put on then, claims nothing and is left to the reconcile.
    """
    plugin, store, identity, now, _shapes = __test_helper_unjournalled_exit_writes(
        tmp_path, monkeypatch, f"netting-writing-band-{how}-{fired}-{delivery}", how, [])
    with monkeypatch.context() as unjournalled:
        if how == 'upgrade':
            unjournalled.setattr(plugin, '_open_trading_stop_write', lambda *_args: None)
        else:
            replace = plugin.store_ctx.replace_keyed_events

            def failing_replace(kind, values, *, removed=()):
                if kind == TRADING_STOP_WRITES_EVENT:
                    raise sqlite3.OperationalError("disk I/O error")
                return replace(kind, values, removed=removed)

            unjournalled.setattr(plugin.store_ctx, 'replace_keyed_events', failing_replace)
        plugin._responses.append({})
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(sl_price=None)))
    now[0] += 600_000
    if how == 'upgrade':
        plugin = __test_helper_restart(plugin, store, identity)
        __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    row = _active_netting_ownership_rows(plugin)[0]
    since = bracket_stood_since_ms(row)
    plugin._responses.append({})
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(sl_price=None), _trail_exit_envelope(
        sl_price=None, tp_price=111000.0)))
    assert len(__test_helper_position_writes(plugin)) == 1
    now[0] += 600_000
    fire = __test_helper_netting_stop_fire('fire', since - VENUE_CLOCK_TRAIL_MAX_MS + 1,
                                           stop_type=fired)
    if delivery == 'adoption':
        fresh = __test_helper_restart(plugin, store, identity)
        monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fire]))

        assert asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0])) == []
        assert fresh._attribute_venue_bracket_execution(fire, fresh._market) == ([], True)
        return
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    assert plugin._backfill_one_execution(fire, plugin._market) == []
    assert entered == [True]


#: The bookings of :func:`__test_bybit_stop_fire_around_an_unjournalled_removal_follows_what_stood_before__`,
#: by ``(sequence, offset)``: ``None`` external, ``'ambiguous'`` neither booked nor external,
#: ``'band'`` ambiguous because the fire lies within the venue clock bound of
#: a release the journal does not show the write of (not read back by the
#: restart adoption). Inside the band the committed plugin's bookings; after
#: it the committed plugin booked the exit too, whose stop-loss the venue no
#: longer carried.
__test_helper_UNJOURNALLED_REMOVAL_BOOKINGS = {
    ('clear', 'pre_send'): 'ambiguous',
    ('clear', 'flight'): 'ambiguous',
    ('clear', 'post_answer'): 'ambiguous',
    ('clear', 'lead_in'): 'band',
    ('clear', 'after'): None,
    ('drop', 'pre_send'): 'Trail-X',
    ('drop', 'flight'): 'Trail-X',
    ('drop', 'post_answer'): 'Trail-X',
    ('drop', 'lead_in'): 'Trail-X',
    ('drop', 'after'): None,
}


@pytest.mark.parametrize('delivery', ['late', 'adoption'])
@pytest.mark.parametrize('at', ['pre_send', 'flight', 'post_answer', 'lead_in', 'after'])
@pytest.mark.parametrize('how', ['upgrade', 'journal_failed'])
@pytest.mark.parametrize('sequence', ['clear', 'drop'])
def __test_bybit_stop_fire_around_an_unjournalled_removal_follows_what_stood_before__(
        tmp_path, monkeypatch, sequence, how, at, delivery):
    """A stop-loss fire in the band of the last write before the journal held writes.

    ``clear``: ``Trail-X`` and ``Trail-Y`` attached, ``Trail-X``'s cancel
    cleared the position; ``drop``: ``Trail-X``'s modify dropped its
    stop-loss. Then the journal held the writes (``how``) and ``Trail-Y``'s
    (``clear``) or ``Trail-X``'s (``drop``, putting the stop-loss back)
    modify knew what that last write left on the position, and when the
    venue answered it, but not when it left. Until the venue surely took it
    the stop-losses the exits' writes put on before may still have stood:
    a fire there is judged as the journalled writes are (the run's, or
    ambiguous between both exits while both stood). After that bound the
    position carried no stop-loss of the run's.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(
        tmp_path, f"unjournalled-removal-{sequence}-{how}-{at}-{delivery}")
    plugin.store_ctx.upsert_order(
        'entry-Long', symbol='BTCUSDT', side='buy', qty=0.004, filled_qty=0.004,
        state='confirmed', intent_key='entry-Long', pine_entry_id='Long',
        extras={'kind': ENTRY_KIND_POSITION})
    answers: list[int] = []

    def hook(target) -> None:
        original = target._call

        async def call(endpoint, params=None, *, method='get', body=None, auth=False):
            result = await original(endpoint, params, method=method, body=body, auth=auth)
            if endpoint == '/v5/position/trading-stop':
                now[0] += 300
                answers.append(now[0])
            return result

        monkeypatch.setattr(target, '_call', call)

    hook(plugin)
    replace = plugin.store_ctx.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == TRADING_STOP_WRITES_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    y = dict(pine_id='Trail-Y', tp_price=120000.0, sl_price=95000.0, trail_offset=80.0,
             bar_ts_ms=1_752_600_060_000)
    with monkeypatch.context() as unjournalled:
        if how == 'upgrade':
            unjournalled.setattr(plugin, '_open_trading_stop_write', lambda *_args: None)
        else:
            unjournalled.setattr(plugin.store_ctx, 'replace_keyed_events', failing_replace)
        plugin._responses.append({})
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
        now[0] += 600_000
        if sequence == 'clear':
            plugin._responses.append({})
            asyncio.run(plugin.execute_exit(_trail_exit_envelope(**y)))
            now[0] += 600_000
        sent = now[0]
        plugin._responses.append({})
        if sequence == 'clear':
            assert __test_helper_cancel_trail_exit(plugin) is True
        else:
            asyncio.run(plugin.modify_exit(_trail_exit_envelope(),
                                           _trail_exit_envelope(sl_price=None)))
        answered = answers[-1]
        now[0] += 600_000
    if how == 'upgrade':
        plugin = __test_helper_restart(plugin, store, identity)
        hook(plugin)
    plugin._responses.append({})
    if sequence == 'clear':
        asyncio.run(plugin.modify_exit(_trail_exit_envelope(**y),
                                       _trail_exit_envelope(**{**y, 'sl_price': 95500.0})))
    else:
        asyncio.run(plugin.modify_exit(_trail_exit_envelope(sl_price=None),
                                       _trail_exit_envelope()))
    assert __test_helper_position_writes(plugin)[0].prior is not None
    exec_ms = {'pre_send': sent - 1, 'flight': sent + 150, 'post_answer': answered + 1,
               'lead_in': answered + VENUE_CLOCK_LEAD_MAX_MS - 1,
               'after': answered + VENUE_CLOCK_LEAD_MAX_MS + 60_000}[at]
    fire = __test_helper_netting_stop_fire('fire', exec_ms)
    expected = __test_helper_UNJOURNALLED_REMOVAL_BOOKINGS[(sequence, at)]
    now[0] += 600_000
    if delivery == 'adoption':
        fresh = __test_helper_restart(plugin, store, identity)
        monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fire]))
        unbooked = asyncio.run(fresh._unbooked_venue_stop_executions(fresh._market, now[0]))
        claims, ambiguous = fresh._attribute_venue_bracket_execution(fire, fresh._market)
        verdict = ([pine_id for pine_id, _entry, _leg, _qty in claims], ambiguous, bool(unbooked))
    else:
        entered = __test_helper_record_verdicts(plugin, monkeypatch)
        events = plugin._backfill_one_execution(fire, plugin._market)
        verdict = ([event.pine_id for event in events], entered == [True], entered != [False])

    assert verdict == {None: ([], False, False), 'ambiguous': ([], True, True),
                       'band': ([], True, delivery == 'late')}.get(
        expected, ([expected], False, True))


#: The netting trail exits of the differential grid
#: (:func:`__test_bybit_stop_fires_long_after_each_write_are_booked_as_the_committed_plugin_did__`).
__test_helper_GRID_NETTING = {
    'X': dict(pine_id='Trail-X', tp_price=110000.0, sl_price=90000.0, trail_offset=50.0),
    'Y': dict(pine_id='Trail-Y', tp_price=120000.0, sl_price=95000.0, trail_offset=80.0),
    'Z': dict(pine_id='Trail-Z', tp_price=130000.0, sl_price=85000.0, trail_offset=70.0),
}

#: The hedge exits' own levels of the differential grid, by shape: ``X``'s, ``Y``'s.
__test_helper_GRID_HEDGE = {
    'both': ({'tp': 1879.0, 'sl': 1887.0}, {'tp': 1878.0, 'sl': 1888.0}),
    'tp_sl': ({'tp': 1879.0}, {'sl': 1887.0}),
    'both_tp': ({'tp': 1879.0, 'sl': 1887.0}, {'tp': 1878.0}),
}


def __test_helper_grid_cells() -> list[str]:
    """Every cell of the differential grid, as ``mode:config:ops:stop type``.

    Netting: ``Trail-X`` and ``Trail-Y`` attached in either order, then up
    to two writes of ``m`` (a modify moving the take-profit), ``d`` (one
    dropping the stop-loss), ``s`` (one putting it back), ``t`` (one dropping
    the trail: a clear, then order legs) or ``c`` (a cancel) of either;
    and ``Trail-X``, ``Trail-Y``, ``Trail-Z`` with up to one such write. Hedge:
    two exits of the short leg (``both``, ``tp_sl``, ``both_tp`` own levels; of
    one entry or of two), then up to two of ``m``, ``d``, ``s`` or ``c``. A
    stop-loss, take-profit (and on netting trailing-stop) fire of each.
    """
    out: list[tuple[str, str, tuple[str, ...]]] = []

    def valid(state: dict, op: str) -> bool:
        kind, exit_id = op[0], op[1]
        shape = state.get(exit_id)
        if not isinstance(shape, dict):
            return False
        if shape.get('orders'):
            return kind == 'c'
        if kind == 'd':
            return shape.get('sl') is not None
        if kind == 's':
            return shape.get('sl') is None and shape.get('sl0') is not None
        if kind == 't':
            return shape.get('trail') is not None
        return True

    def applied(state: dict, op: str) -> dict:
        kind, exit_id = op[0], op[1]
        state = {key: dict(value) if isinstance(value, dict) else value
                 for key, value in state.items()}
        shape = state[exit_id]
        if kind == 'c':
            state[exit_id] = 'cancelled'
        elif kind == 'd':
            shape['sl'] = None
        elif kind == 's':
            shape['sl'] = shape['sl0']
        elif kind == 't':
            shape['trail'] = None
            shape['orders'] = True
        return state

    def walk(ops: list[str], state: dict, pool: list[str], depth: int, mode: str,
             config: str) -> None:
        out.append((mode, config, tuple(ops)))
        if depth:
            for op in pool:
                if valid(state, op):
                    walk(ops + [op], applied(state, op), pool, depth - 1, mode, config)

    def netting(exits: str) -> dict:
        return {exit_id: {'sl': __test_helper_GRID_NETTING[exit_id]['sl_price'],
                          'sl0': __test_helper_GRID_NETTING[exit_id]['sl_price'],
                          'trail': __test_helper_GRID_NETTING[exit_id]['trail_offset']}
                for exit_id in exits}

    for order in ('XY', 'YX'):
        walk([], netting('XY'), [kind + exit_id for exit_id in 'XY' for kind in 'mdstc'], 2,
             'net', order)
    walk([], netting('XYZ'), [kind + exit_id for exit_id in 'XYZ' for kind in 'mdstc'], 1,
         'net', 'XYZ')
    for shape, (x, y) in __test_helper_GRID_HEDGE.items():
        for entries in ('one', 'two'):
            walk([], {'X': {'sl': x.get('sl'), 'sl0': x.get('sl')},
                      'Y': {'sl': y.get('sl'), 'sl0': y.get('sl')}},
                 [kind + exit_id for exit_id in 'XY' for kind in 'mdsc'], 2, 'hedge',
                 f"{shape}/{entries}")
    return [f"{mode}:{config}:{'_'.join(ops) or '-'}:{kind}" for mode, config, ops in out
            for kind in (('StopLoss', 'TakeProfit', 'TrailingStop') if mode == 'net'
                         else ('StopLoss', 'TakeProfit'))]


class _GridVenue:
    """The venue of the differential grid: every trading-stop write taken, every order created."""

    def __init__(self, plugin):
        self.plugin = plugin
        self.orders = 0

    def __len__(self) -> int:
        return 1

    def append(self, _value) -> None:
        """Canned answers are not used: the venue answers every call itself."""

    def pop(self, _index: int = 0) -> dict:
        if self.plugin.calls[-1][0] == '/v5/order/create':
            self.orders += 1
            return {'orderId': f"venue-order-{self.orders}"}
        return {}


def __test_helper_grid_run(tmp_path, monkeypatch, cell: str) -> str:
    """Run one cell of the differential grid; the fire's bookings as ``exit=quantity`` words.

    Every write is answered 300 ms after it left, ten minutes apart; the
    fire is stamped an hour after the last write (outside every venue clock
    band) for the whole position the live exits hold, and backfilled ten
    minutes later. ``'external'`` / ``'ambiguous'`` when no exit is booked.
    """
    mode, config, ops_text, kind = cell.split(':')
    ops = [] if ops_text == '-' else ops_text.split('_')
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, 'grid')
    plugin._responses = _GridVenue(plugin)
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    live: dict[str, bool] = {}
    if mode == 'net':
        unit = 0.002
        plugin.store_ctx.upsert_order(
            'entry-Long', symbol='BTCUSDT', side='buy', qty=0.006, filled_qty=0.006,
            state='confirmed', intent_key='entry-Long', pine_entry_id='Long',
            extras={'kind': ENTRY_KIND_POSITION})
        current: dict[str, DispatchEnvelope] = {}
        for exit_id in config:
            envelope = _trail_exit_envelope(
                **__test_helper_GRID_NETTING[exit_id],
                bar_ts_ms=1_752_600_000_000 + 60_000 * 'XYZ'.index(exit_id))
            asyncio.run(plugin.execute_exit(envelope))
            current[exit_id] = envelope
            live[exit_id] = True
            now[0] += 600_000
        for op in ops:
            kind_op, exit_id = op[0], op[1]
            old = current[exit_id]
            intent = old.intent
            assert isinstance(intent, ExitIntent)
            values = dict(pine_id=intent.pine_id, tp_price=intent.tp_price,
                          sl_price=intent.sl_price, trail_price=intent.trail_price,
                          trail_offset=intent.trail_offset, bar_ts_ms=old.bar_ts_ms)
            if kind_op == 'c':
                assert asyncio.run(plugin.execute_cancel(DispatchEnvelope(
                    intent=CancelIntent(pine_id=intent.pine_id, symbol='BTCUSDT',
                                        from_entry='Long'),
                    run_tag='t3st', bar_ts_ms=old.bar_ts_ms + 1, coid_max_len=36))) is True
                live.pop(exit_id)
            else:
                if kind_op == 'm':
                    values['tp_price'] = (intent.tp_price or 0.0) + 1000.0
                elif kind_op == 'd':
                    values['sl_price'] = None
                elif kind_op == 's':
                    values['sl_price'] = __test_helper_GRID_NETTING[exit_id]['sl_price']
                elif kind_op == 't':
                    values['trail_price'] = None
                    values['trail_offset'] = None
                new = _trail_exit_envelope(**values)
                asyncio.run(plugin.modify_exit(old, new))
                current[exit_id] = new
            now[0] += 600_000
        side = 'Sell'
    else:
        plugin._position_mode = POSITION_MODE_HEDGE
        shape, entries = config.split('/')
        unit = 0.02
        levels = {'X': dict(__test_helper_GRID_HEDGE[shape][0]),
                  'Y': dict(__test_helper_GRID_HEDGE[shape][1])}
        froms = {'X': 'S', 'Y': 'S' if entries == 'one' else 'S2'}
        for name in ({'S'} if entries == 'one' else {'S', 'S2'}):
            qty = 0.04 if entries == 'one' else 0.02
            plugin.store_ctx.upsert_order(
                f"entry-{name}", symbol='BTCUSDT', side='sell', qty=qty, filled_qty=qty,
                state='confirmed', intent_key=f"entry-{name}", pine_entry_id=name,
                extras={'kind': ENTRY_KIND_POSITION})

        def persist(exit_id: str) -> None:
            own = levels[exit_id]
            create_bracket_ownership_row(
                plugin.store_ctx, coid=f"attach-{exit_id.lower()}:2", symbol='BTCUSDT.P',
                side='buy', qty=unit, intent_key=f"{exit_id}\\x00{froms[exit_id]}",
                pine_entry_id=exit_id, from_entry=froms[exit_id], leg_id='2',
                attach_coid=f"attach-{exit_id.lower()}", tp_price=own.get('tp'),
                sl_price=own.get('sl'), trail_price=None, trail_offset=None)

        def write(coid: str) -> None:
            tps = [own['tp'] for exit_id, own in levels.items()
                   if exit_id in live and own.get('tp') is not None]
            sls = [own['sl'] for exit_id, own in levels.items()
                   if exit_id in live and own.get('sl') is not None]
            asyncio.run(plugin.amend_bracket(
                'BTCUSDT', '2', side='buy', tp_price=max(tps) if tps else None,
                sl_price=min(sls) if sls else None, trail_offset=None, qty=unit, coid=coid))

        for exit_id in 'XY':
            live[exit_id] = True
            persist(exit_id)
            write(f"attach-{exit_id.lower()}")
            now[0] += 600_000
        for op in ops:
            kind_op, exit_id = op[0], op[1]
            if kind_op == 'c':
                coid = f"attach-{exit_id.lower()}:2"
                update_bracket_ownership_state(
                    plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_CLEARING,
                    extras_patch={EXTRAS_KEY_BRACKET_OWN_CLEAR_COID: f"clear-{exit_id.lower()}"})
                live.pop(exit_id)
                write(f"clear-{exit_id.lower()}")
                update_bracket_ownership_state(
                    plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_RELEASED,
                    close_row=True)
            else:
                own = levels[exit_id]
                if kind_op == 'm':
                    for name in list(own):
                        if own[name] is not None:
                            own[name] += 1.0 if name == 'sl' else -1.0
                elif kind_op == 'd':
                    own['sl'] = None
                elif kind_op == 's':
                    own['sl'] = __test_helper_GRID_HEDGE[shape][0 if exit_id == 'X' else 1]['sl']
                persist(exit_id)
                write(f"attach-{exit_id.lower()}")
            now[0] += 600_000
        side = 'Buy'
    now[0] += 3_600_000
    qty = repr(round(unit * max(1, len(live)), 6))
    fire = _venue_stop_execution(execId='fire', orderId='venue-fire', stopOrderType=kind,
                                 side=side, execQty=qty, closedSize=qty, execTime=str(now[0]))
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)
    events = plugin._backfill_one_execution(fire, plugin._market)
    booked = sorted(f"{event.pine_id}={round(event.fill_qty, 6)}" for event in events)
    if booked:
        return ' '.join(booked)
    return 'ambiguous' if entered == [True] else 'external'


#: What the committed plugin booked for every cell of
#: :func:`__test_helper_grid_cells` (taken from a run of it on the same grid).
__test_helper_GRID_HEAD = {
    'net:XY:-:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_mX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_dX:StopLoss': 'Trail-Y=0.004',
    'net:XY:mX_dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_tX:StopLoss': 'Trail-Y=0.004',
    'net:XY:mX_tX:TakeProfit': 'Trail-Y=0.004',
    'net:XY:mX_tX:TrailingStop': 'Trail-Y=0.004',
    'net:XY:mX_cX:StopLoss': 'Trail-Y=0.002',
    'net:XY:mX_cX:TakeProfit': 'Trail-Y=0.002',
    'net:XY:mX_cX:TrailingStop': 'Trail-Y=0.002',
    'net:XY:mX_mY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_dY:StopLoss': 'Trail-X=0.004',
    'net:XY:mX_dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mX_tY:StopLoss': 'Trail-X=0.004',
    'net:XY:mX_tY:TakeProfit': 'Trail-X=0.004',
    'net:XY:mX_tY:TrailingStop': 'Trail-X=0.004',
    'net:XY:mX_cY:StopLoss': 'Trail-X=0.002',
    'net:XY:mX_cY:TakeProfit': 'Trail-X=0.002',
    'net:XY:mX_cY:TrailingStop': 'Trail-X=0.002',
    'net:XY:dX:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_mX:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_sX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_sX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_sX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_tX:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_tX:TakeProfit': 'Trail-Y=0.004',
    'net:XY:dX_tX:TrailingStop': 'Trail-Y=0.004',
    'net:XY:dX_cX:StopLoss': 'Trail-Y=0.002',
    'net:XY:dX_cX:TakeProfit': 'Trail-Y=0.002',
    'net:XY:dX_cX:TrailingStop': 'Trail-Y=0.002',
    'net:XY:dX_mY:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_dY:StopLoss': 'external',
    'net:XY:dX_dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_tY:StopLoss': 'external',
    'net:XY:dX_tY:TakeProfit': 'Trail-X=0.004',
    'net:XY:dX_tY:TrailingStop': 'Trail-X=0.004',
    'net:XY:dX_cY:StopLoss': 'external',
    'net:XY:dX_cY:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:TrailingStop': 'Trail-X=0.002',
    'net:XY:tX:StopLoss': 'Trail-Y=0.004',
    'net:XY:tX:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tX:TrailingStop': 'Trail-Y=0.004',
    'net:XY:tX_cX:StopLoss': 'Trail-Y=0.002',
    'net:XY:tX_cX:TakeProfit': 'Trail-Y=0.002',
    'net:XY:tX_cX:TrailingStop': 'Trail-Y=0.002',
    'net:XY:tX_mY:StopLoss': 'Trail-Y=0.004',
    'net:XY:tX_mY:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tX_mY:TrailingStop': 'Trail-Y=0.004',
    'net:XY:tX_dY:StopLoss': 'external',
    'net:XY:tX_dY:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tX_dY:TrailingStop': 'Trail-Y=0.004',
    'net:XY:tX_tY:StopLoss': 'external',
    'net:XY:tX_tY:TakeProfit': 'external',
    'net:XY:tX_tY:TrailingStop': 'external',
    'net:XY:tX_cY:StopLoss': 'external',
    'net:XY:tX_cY:TakeProfit': 'external',
    'net:XY:tX_cY:TrailingStop': 'external',
    'net:XY:cX:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX:TrailingStop': 'Trail-Y=0.002',
    'net:XY:cX_mY:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX_mY:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX_mY:TrailingStop': 'Trail-Y=0.002',
    'net:XY:cX_dY:StopLoss': 'external',
    'net:XY:cX_dY:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX_dY:TrailingStop': 'Trail-Y=0.002',
    'net:XY:cX_tY:StopLoss': 'external',
    'net:XY:cX_tY:TakeProfit': 'external',
    'net:XY:cX_tY:TrailingStop': 'external',
    'net:XY:cX_cY:StopLoss': 'external',
    'net:XY:cX_cY:TakeProfit': 'external',
    'net:XY:cX_cY:TrailingStop': 'external',
    'net:XY:mY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_mX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_dX:StopLoss': 'Trail-Y=0.004',
    'net:XY:mY_dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_tX:StopLoss': 'Trail-Y=0.004',
    'net:XY:mY_tX:TakeProfit': 'Trail-Y=0.004',
    'net:XY:mY_tX:TrailingStop': 'Trail-Y=0.004',
    'net:XY:mY_cX:StopLoss': 'Trail-Y=0.002',
    'net:XY:mY_cX:TakeProfit': 'Trail-Y=0.002',
    'net:XY:mY_cX:TrailingStop': 'Trail-Y=0.002',
    'net:XY:mY_mY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_dY:StopLoss': 'Trail-X=0.004',
    'net:XY:mY_dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:mY_tY:StopLoss': 'Trail-X=0.004',
    'net:XY:mY_tY:TakeProfit': 'Trail-X=0.004',
    'net:XY:mY_tY:TrailingStop': 'Trail-X=0.004',
    'net:XY:mY_cY:StopLoss': 'Trail-X=0.002',
    'net:XY:mY_cY:TakeProfit': 'Trail-X=0.002',
    'net:XY:mY_cY:TrailingStop': 'Trail-X=0.002',
    'net:XY:dY:StopLoss': 'Trail-X=0.004',
    'net:XY:dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_mX:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_dX:StopLoss': 'external',
    'net:XY:dY_dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_tX:StopLoss': 'external',
    'net:XY:dY_tX:TakeProfit': 'Trail-Y=0.004',
    'net:XY:dY_tX:TrailingStop': 'Trail-Y=0.004',
    'net:XY:dY_cX:StopLoss': 'external',
    'net:XY:dY_cX:TakeProfit': 'Trail-Y=0.002',
    'net:XY:dY_cX:TrailingStop': 'Trail-Y=0.002',
    'net:XY:dY_mY:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_sY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_sY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_sY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_tY:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_tY:TakeProfit': 'Trail-X=0.004',
    'net:XY:dY_tY:TrailingStop': 'Trail-X=0.004',
    'net:XY:dY_cY:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cY:TakeProfit': 'Trail-X=0.002',
    'net:XY:dY_cY:TrailingStop': 'Trail-X=0.002',
    'net:XY:tY:StopLoss': 'Trail-X=0.004',
    'net:XY:tY:TakeProfit': 'Trail-X=0.004',
    'net:XY:tY:TrailingStop': 'Trail-X=0.004',
    'net:XY:tY_mX:StopLoss': 'Trail-X=0.004',
    'net:XY:tY_mX:TakeProfit': 'Trail-X=0.004',
    'net:XY:tY_mX:TrailingStop': 'Trail-X=0.004',
    'net:XY:tY_dX:StopLoss': 'external',
    'net:XY:tY_dX:TakeProfit': 'Trail-X=0.004',
    'net:XY:tY_dX:TrailingStop': 'Trail-X=0.004',
    'net:XY:tY_tX:StopLoss': 'external',
    'net:XY:tY_tX:TakeProfit': 'external',
    'net:XY:tY_tX:TrailingStop': 'external',
    'net:XY:tY_cX:StopLoss': 'external',
    'net:XY:tY_cX:TakeProfit': 'external',
    'net:XY:tY_cX:TrailingStop': 'external',
    'net:XY:tY_cY:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cY:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cY:TrailingStop': 'Trail-X=0.002',
    'net:XY:cY:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:TrailingStop': 'Trail-X=0.002',
    'net:XY:cY_mX:StopLoss': 'Trail-X=0.002',
    'net:XY:cY_mX:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY_mX:TrailingStop': 'Trail-X=0.002',
    'net:XY:cY_dX:StopLoss': 'external',
    'net:XY:cY_dX:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY_dX:TrailingStop': 'Trail-X=0.002',
    'net:XY:cY_tX:StopLoss': 'external',
    'net:XY:cY_tX:TakeProfit': 'external',
    'net:XY:cY_tX:TrailingStop': 'external',
    'net:XY:cY_cX:StopLoss': 'external',
    'net:XY:cY_cX:TakeProfit': 'external',
    'net:XY:cY_cX:TrailingStop': 'external',
    'net:YX:-:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_mX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_dX:StopLoss': 'Trail-Y=0.004',
    'net:YX:mX_dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_tX:StopLoss': 'Trail-Y=0.004',
    'net:YX:mX_tX:TakeProfit': 'Trail-Y=0.004',
    'net:YX:mX_tX:TrailingStop': 'Trail-Y=0.004',
    'net:YX:mX_cX:StopLoss': 'Trail-Y=0.002',
    'net:YX:mX_cX:TakeProfit': 'Trail-Y=0.002',
    'net:YX:mX_cX:TrailingStop': 'Trail-Y=0.002',
    'net:YX:mX_mY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_dY:StopLoss': 'Trail-X=0.004',
    'net:YX:mX_dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mX_tY:StopLoss': 'Trail-X=0.004',
    'net:YX:mX_tY:TakeProfit': 'Trail-X=0.004',
    'net:YX:mX_tY:TrailingStop': 'Trail-X=0.004',
    'net:YX:mX_cY:StopLoss': 'Trail-X=0.002',
    'net:YX:mX_cY:TakeProfit': 'Trail-X=0.002',
    'net:YX:mX_cY:TrailingStop': 'Trail-X=0.002',
    'net:YX:dX:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_mX:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_sX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_sX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_sX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_tX:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_tX:TakeProfit': 'Trail-Y=0.004',
    'net:YX:dX_tX:TrailingStop': 'Trail-Y=0.004',
    'net:YX:dX_cX:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cX:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX_cX:TrailingStop': 'Trail-Y=0.002',
    'net:YX:dX_mY:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_dY:StopLoss': 'external',
    'net:YX:dX_dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_tY:StopLoss': 'external',
    'net:YX:dX_tY:TakeProfit': 'Trail-X=0.004',
    'net:YX:dX_tY:TrailingStop': 'Trail-X=0.004',
    'net:YX:dX_cY:StopLoss': 'external',
    'net:YX:dX_cY:TakeProfit': 'Trail-X=0.002',
    'net:YX:dX_cY:TrailingStop': 'Trail-X=0.002',
    'net:YX:tX:StopLoss': 'Trail-Y=0.004',
    'net:YX:tX:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tX:TrailingStop': 'Trail-Y=0.004',
    'net:YX:tX_cX:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cX:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cX:TrailingStop': 'Trail-Y=0.002',
    'net:YX:tX_mY:StopLoss': 'Trail-Y=0.004',
    'net:YX:tX_mY:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tX_mY:TrailingStop': 'Trail-Y=0.004',
    'net:YX:tX_dY:StopLoss': 'external',
    'net:YX:tX_dY:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tX_dY:TrailingStop': 'Trail-Y=0.004',
    'net:YX:tX_tY:StopLoss': 'external',
    'net:YX:tX_tY:TakeProfit': 'external',
    'net:YX:tX_tY:TrailingStop': 'external',
    'net:YX:tX_cY:StopLoss': 'external',
    'net:YX:tX_cY:TakeProfit': 'external',
    'net:YX:tX_cY:TrailingStop': 'external',
    'net:YX:cX:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:TrailingStop': 'Trail-Y=0.002',
    'net:YX:cX_mY:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_mY:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_mY:TrailingStop': 'Trail-Y=0.002',
    'net:YX:cX_dY:StopLoss': 'external',
    'net:YX:cX_dY:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_dY:TrailingStop': 'Trail-Y=0.002',
    'net:YX:cX_tY:StopLoss': 'external',
    'net:YX:cX_tY:TakeProfit': 'external',
    'net:YX:cX_tY:TrailingStop': 'external',
    'net:YX:cX_cY:StopLoss': 'external',
    'net:YX:cX_cY:TakeProfit': 'external',
    'net:YX:cX_cY:TrailingStop': 'external',
    'net:YX:mY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_mX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_dX:StopLoss': 'Trail-Y=0.004',
    'net:YX:mY_dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_tX:StopLoss': 'Trail-Y=0.004',
    'net:YX:mY_tX:TakeProfit': 'Trail-Y=0.004',
    'net:YX:mY_tX:TrailingStop': 'Trail-Y=0.004',
    'net:YX:mY_cX:StopLoss': 'Trail-Y=0.002',
    'net:YX:mY_cX:TakeProfit': 'Trail-Y=0.002',
    'net:YX:mY_cX:TrailingStop': 'Trail-Y=0.002',
    'net:YX:mY_mY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_dY:StopLoss': 'Trail-X=0.004',
    'net:YX:mY_dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:mY_tY:StopLoss': 'Trail-X=0.004',
    'net:YX:mY_tY:TakeProfit': 'Trail-X=0.004',
    'net:YX:mY_tY:TrailingStop': 'Trail-X=0.004',
    'net:YX:mY_cY:StopLoss': 'Trail-X=0.002',
    'net:YX:mY_cY:TakeProfit': 'Trail-X=0.002',
    'net:YX:mY_cY:TrailingStop': 'Trail-X=0.002',
    'net:YX:dY:StopLoss': 'Trail-X=0.004',
    'net:YX:dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_mX:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_dX:StopLoss': 'external',
    'net:YX:dY_dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_tX:StopLoss': 'external',
    'net:YX:dY_tX:TakeProfit': 'Trail-Y=0.004',
    'net:YX:dY_tX:TrailingStop': 'Trail-Y=0.004',
    'net:YX:dY_cX:StopLoss': 'external',
    'net:YX:dY_cX:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:TrailingStop': 'Trail-Y=0.002',
    'net:YX:dY_mY:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_sY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_sY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_sY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_tY:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_tY:TakeProfit': 'Trail-X=0.004',
    'net:YX:dY_tY:TrailingStop': 'Trail-X=0.004',
    'net:YX:dY_cY:StopLoss': 'Trail-X=0.002',
    'net:YX:dY_cY:TakeProfit': 'Trail-X=0.002',
    'net:YX:dY_cY:TrailingStop': 'Trail-X=0.002',
    'net:YX:tY:StopLoss': 'Trail-X=0.004',
    'net:YX:tY:TakeProfit': 'Trail-X=0.004',
    'net:YX:tY:TrailingStop': 'Trail-X=0.004',
    'net:YX:tY_mX:StopLoss': 'Trail-X=0.004',
    'net:YX:tY_mX:TakeProfit': 'Trail-X=0.004',
    'net:YX:tY_mX:TrailingStop': 'Trail-X=0.004',
    'net:YX:tY_dX:StopLoss': 'external',
    'net:YX:tY_dX:TakeProfit': 'Trail-X=0.004',
    'net:YX:tY_dX:TrailingStop': 'Trail-X=0.004',
    'net:YX:tY_tX:StopLoss': 'external',
    'net:YX:tY_tX:TakeProfit': 'external',
    'net:YX:tY_tX:TrailingStop': 'external',
    'net:YX:tY_cX:StopLoss': 'external',
    'net:YX:tY_cX:TakeProfit': 'external',
    'net:YX:tY_cX:TrailingStop': 'external',
    'net:YX:tY_cY:StopLoss': 'Trail-X=0.002',
    'net:YX:tY_cY:TakeProfit': 'Trail-X=0.002',
    'net:YX:tY_cY:TrailingStop': 'Trail-X=0.002',
    'net:YX:cY:StopLoss': 'Trail-X=0.002',
    'net:YX:cY:TakeProfit': 'Trail-X=0.002',
    'net:YX:cY:TrailingStop': 'Trail-X=0.002',
    'net:YX:cY_mX:StopLoss': 'Trail-X=0.002',
    'net:YX:cY_mX:TakeProfit': 'Trail-X=0.002',
    'net:YX:cY_mX:TrailingStop': 'Trail-X=0.002',
    'net:YX:cY_dX:StopLoss': 'external',
    'net:YX:cY_dX:TakeProfit': 'Trail-X=0.002',
    'net:YX:cY_dX:TrailingStop': 'Trail-X=0.002',
    'net:YX:cY_tX:StopLoss': 'external',
    'net:YX:cY_tX:TakeProfit': 'external',
    'net:YX:cY_tX:TrailingStop': 'external',
    'net:YX:cY_cX:StopLoss': 'external',
    'net:YX:cY_cX:TakeProfit': 'external',
    'net:YX:cY_cX:TrailingStop': 'external',
    'net:XYZ:-:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:StopLoss': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:dX:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tX:StopLoss': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:tX:TakeProfit': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:tX:TrailingStop': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:cX:StopLoss': 'Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:TakeProfit': 'Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:TrailingStop': 'Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mY:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dY:StopLoss': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:dY:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dY:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:StopLoss': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:tY:TakeProfit': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:tY:TrailingStop': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:cY:StopLoss': 'Trail-X=0.002 Trail-Z=0.002',
    'net:XYZ:cY:TakeProfit': 'Trail-X=0.002 Trail-Z=0.002',
    'net:XYZ:cY:TrailingStop': 'Trail-X=0.002 Trail-Z=0.002',
    'net:XYZ:mZ:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mZ:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mZ:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dZ:StopLoss': 'Trail-X=0.002 Trail-Y=0.004',
    'net:XYZ:dZ:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dZ:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tZ:StopLoss': 'Trail-X=0.002 Trail-Y=0.004',
    'net:XYZ:tZ:TakeProfit': 'Trail-X=0.002 Trail-Y=0.004',
    'net:XYZ:tZ:TrailingStop': 'Trail-X=0.002 Trail-Y=0.004',
    'net:XYZ:cZ:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:TrailingStop': 'Trail-X=0.002 Trail-Y=0.002',
    'hedge:both/one:-:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:-:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX_mX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX_dX:StopLoss': 'Y=0.04',
    'hedge:both/one:mX_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX_cX:StopLoss': 'Y=0.02',
    'hedge:both/one:mX_cX:TakeProfit': 'Y=0.02',
    'hedge:both/one:mX_mY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX_dY:StopLoss': 'X=0.04',
    'hedge:both/one:mX_dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX_cY:StopLoss': 'X=0.02',
    'hedge:both/one:mX_cY:TakeProfit': 'X=0.02',
    'hedge:both/one:dX:StopLoss': 'Y=0.04',
    'hedge:both/one:dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_mX:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_cX:StopLoss': 'Y=0.02',
    'hedge:both/one:dX_cX:TakeProfit': 'Y=0.02',
    'hedge:both/one:dX_mY:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_dY:StopLoss': 'external',
    'hedge:both/one:dX_dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_cY:StopLoss': 'external',
    'hedge:both/one:dX_cY:TakeProfit': 'X=0.02',
    'hedge:both/one:cX:StopLoss': 'Y=0.02',
    'hedge:both/one:cX:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_mY:StopLoss': 'Y=0.02',
    'hedge:both/one:cX_mY:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_dY:StopLoss': 'external',
    'hedge:both/one:cX_dY:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_cY:StopLoss': 'external',
    'hedge:both/one:cX_cY:TakeProfit': 'external',
    'hedge:both/one:mY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mY_mX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mY_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mY_dX:StopLoss': 'Y=0.04',
    'hedge:both/one:mY_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mY_cX:StopLoss': 'Y=0.02',
    'hedge:both/one:mY_cX:TakeProfit': 'Y=0.02',
    'hedge:both/one:mY_mY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mY_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mY_dY:StopLoss': 'X=0.04',
    'hedge:both/one:mY_dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mY_cY:StopLoss': 'X=0.02',
    'hedge:both/one:mY_cY:TakeProfit': 'X=0.02',
    'hedge:both/one:dY:StopLoss': 'X=0.04',
    'hedge:both/one:dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_mX:StopLoss': 'X=0.04',
    'hedge:both/one:dY_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_dX:StopLoss': 'external',
    'hedge:both/one:dY_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:StopLoss': 'external',
    'hedge:both/one:dY_cX:TakeProfit': 'Y=0.02',
    'hedge:both/one:dY_mY:StopLoss': 'X=0.04',
    'hedge:both/one:dY_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_sY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_sY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cY:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cY:TakeProfit': 'X=0.02',
    'hedge:both/one:cY:StopLoss': 'X=0.02',
    'hedge:both/one:cY:TakeProfit': 'X=0.02',
    'hedge:both/one:cY_mX:StopLoss': 'X=0.02',
    'hedge:both/one:cY_mX:TakeProfit': 'X=0.02',
    'hedge:both/one:cY_dX:StopLoss': 'external',
    'hedge:both/one:cY_dX:TakeProfit': 'X=0.02',
    'hedge:both/one:cY_cX:StopLoss': 'external',
    'hedge:both/one:cY_cX:TakeProfit': 'external',
    'hedge:both/two:-:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:-:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX_mX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX_dX:StopLoss': 'Y=0.04',
    'hedge:both/two:mX_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX_cX:StopLoss': 'Y=0.02',
    'hedge:both/two:mX_cX:TakeProfit': 'Y=0.02',
    'hedge:both/two:mX_mY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX_dY:StopLoss': 'X=0.04',
    'hedge:both/two:mX_dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX_cY:StopLoss': 'X=0.02',
    'hedge:both/two:mX_cY:TakeProfit': 'X=0.02',
    'hedge:both/two:dX:StopLoss': 'Y=0.04',
    'hedge:both/two:dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_mX:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_cX:StopLoss': 'Y=0.02',
    'hedge:both/two:dX_cX:TakeProfit': 'Y=0.02',
    'hedge:both/two:dX_mY:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_dY:StopLoss': 'external',
    'hedge:both/two:dX_dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_cY:StopLoss': 'external',
    'hedge:both/two:dX_cY:TakeProfit': 'X=0.02',
    'hedge:both/two:cX:StopLoss': 'Y=0.02',
    'hedge:both/two:cX:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_mY:StopLoss': 'Y=0.02',
    'hedge:both/two:cX_mY:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_dY:StopLoss': 'external',
    'hedge:both/two:cX_dY:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_cY:StopLoss': 'external',
    'hedge:both/two:cX_cY:TakeProfit': 'external',
    'hedge:both/two:mY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mY_mX:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mY_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mY_dX:StopLoss': 'Y=0.04',
    'hedge:both/two:mY_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mY_cX:StopLoss': 'Y=0.02',
    'hedge:both/two:mY_cX:TakeProfit': 'Y=0.02',
    'hedge:both/two:mY_mY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mY_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mY_dY:StopLoss': 'X=0.04',
    'hedge:both/two:mY_dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mY_cY:StopLoss': 'X=0.02',
    'hedge:both/two:mY_cY:TakeProfit': 'X=0.02',
    'hedge:both/two:dY:StopLoss': 'X=0.04',
    'hedge:both/two:dY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_mX:StopLoss': 'X=0.04',
    'hedge:both/two:dY_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_dX:StopLoss': 'external',
    'hedge:both/two:dY_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:StopLoss': 'external',
    'hedge:both/two:dY_cX:TakeProfit': 'Y=0.02',
    'hedge:both/two:dY_mY:StopLoss': 'X=0.04',
    'hedge:both/two:dY_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_sY:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_sY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cY:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cY:TakeProfit': 'X=0.02',
    'hedge:both/two:cY:StopLoss': 'X=0.02',
    'hedge:both/two:cY:TakeProfit': 'X=0.02',
    'hedge:both/two:cY_mX:StopLoss': 'X=0.02',
    'hedge:both/two:cY_mX:TakeProfit': 'X=0.02',
    'hedge:both/two:cY_dX:StopLoss': 'external',
    'hedge:both/two:cY_dX:TakeProfit': 'X=0.02',
    'hedge:both/two:cY_cX:StopLoss': 'external',
    'hedge:both/two:cY_cX:TakeProfit': 'external',
    'hedge:tp_sl/one:-:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:-:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX_mX:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX_mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX_cX:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:mX_cX:TakeProfit': 'external',
    'hedge:tp_sl/one:mX_mY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX_mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX_dY:StopLoss': 'external',
    'hedge:tp_sl/one:mX_dY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX_cY:StopLoss': 'external',
    'hedge:tp_sl/one:mX_cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_mY:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_mY:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_dY:StopLoss': 'external',
    'hedge:tp_sl/one:cX_dY:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:TakeProfit': 'external',
    'hedge:tp_sl/one:mY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mY_mX:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mY_mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mY_cX:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:mY_cX:TakeProfit': 'external',
    'hedge:tp_sl/one:mY_mY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mY_mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mY_dY:StopLoss': 'external',
    'hedge:tp_sl/one:mY_dY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mY_cY:StopLoss': 'external',
    'hedge:tp_sl/one:mY_cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY:StopLoss': 'external',
    'hedge:tp_sl/one:dY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_mX:StopLoss': 'external',
    'hedge:tp_sl/one:dY_mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:TakeProfit': 'external',
    'hedge:tp_sl/one:dY_mY:StopLoss': 'external',
    'hedge:tp_sl/one:dY_mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_sY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dY_sY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cY:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cY:StopLoss': 'external',
    'hedge:tp_sl/one:cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cY_mX:StopLoss': 'external',
    'hedge:tp_sl/one:cY_mX:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cY_cX:StopLoss': 'external',
    'hedge:tp_sl/one:cY_cX:TakeProfit': 'external',
    'hedge:tp_sl/two:-:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:-:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX_mX:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX_mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX_cX:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:mX_cX:TakeProfit': 'external',
    'hedge:tp_sl/two:mX_mY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX_mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX_dY:StopLoss': 'external',
    'hedge:tp_sl/two:mX_dY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX_cY:StopLoss': 'external',
    'hedge:tp_sl/two:mX_cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_mY:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_mY:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_dY:StopLoss': 'external',
    'hedge:tp_sl/two:cX_dY:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:TakeProfit': 'external',
    'hedge:tp_sl/two:mY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mY_mX:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mY_mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mY_cX:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:mY_cX:TakeProfit': 'external',
    'hedge:tp_sl/two:mY_mY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mY_mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mY_dY:StopLoss': 'external',
    'hedge:tp_sl/two:mY_dY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mY_cY:StopLoss': 'external',
    'hedge:tp_sl/two:mY_cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY:StopLoss': 'external',
    'hedge:tp_sl/two:dY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_mX:StopLoss': 'external',
    'hedge:tp_sl/two:dY_mX:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:TakeProfit': 'external',
    'hedge:tp_sl/two:dY_mY:StopLoss': 'external',
    'hedge:tp_sl/two:dY_mY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_sY:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dY_sY:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cY:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cY:StopLoss': 'external',
    'hedge:tp_sl/two:cY:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cY_mX:StopLoss': 'external',
    'hedge:tp_sl/two:cY_mX:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cY_cX:StopLoss': 'external',
    'hedge:tp_sl/two:cY_cX:TakeProfit': 'external',
    'hedge:both_tp/one:-:StopLoss': 'X=0.04',
    'hedge:both_tp/one:-:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX_mX:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX_dX:StopLoss': 'external',
    'hedge:both_tp/one:mX_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX_cX:StopLoss': 'external',
    'hedge:both_tp/one:mX_cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:mX_mY:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX_cY:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mX_cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX:StopLoss': 'external',
    'hedge:both_tp/one:dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_mX:StopLoss': 'external',
    'hedge:both_tp/one:dX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_cX:StopLoss': 'external',
    'hedge:both_tp/one:dX_cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:dX_mY:StopLoss': 'external',
    'hedge:both_tp/one:dX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_cY:StopLoss': 'external',
    'hedge:both_tp/one:dX_cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cX:StopLoss': 'external',
    'hedge:both_tp/one:cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:cX_mY:StopLoss': 'external',
    'hedge:both_tp/one:cX_mY:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:cX_cY:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:TakeProfit': 'external',
    'hedge:both_tp/one:mY:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mY_mX:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mY_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mY_dX:StopLoss': 'external',
    'hedge:both_tp/one:mY_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mY_cX:StopLoss': 'external',
    'hedge:both_tp/one:mY_cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:mY_mY:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mY_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mY_cY:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mY_cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cY:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cY_mX:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cY_mX:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cY_dX:StopLoss': 'external',
    'hedge:both_tp/one:cY_dX:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cY_cX:StopLoss': 'external',
    'hedge:both_tp/one:cY_cX:TakeProfit': 'external',
    'hedge:both_tp/two:-:StopLoss': 'X=0.04',
    'hedge:both_tp/two:-:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX_mX:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX_dX:StopLoss': 'external',
    'hedge:both_tp/two:mX_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX_cX:StopLoss': 'external',
    'hedge:both_tp/two:mX_cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:mX_mY:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX_cY:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mX_cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX:StopLoss': 'external',
    'hedge:both_tp/two:dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_mX:StopLoss': 'external',
    'hedge:both_tp/two:dX_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_cX:StopLoss': 'external',
    'hedge:both_tp/two:dX_cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:dX_mY:StopLoss': 'external',
    'hedge:both_tp/two:dX_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_cY:StopLoss': 'external',
    'hedge:both_tp/two:dX_cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cX:StopLoss': 'external',
    'hedge:both_tp/two:cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:cX_mY:StopLoss': 'external',
    'hedge:both_tp/two:cX_mY:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:cX_cY:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:TakeProfit': 'external',
    'hedge:both_tp/two:mY:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mY_mX:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mY_mX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mY_dX:StopLoss': 'external',
    'hedge:both_tp/two:mY_dX:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mY_cX:StopLoss': 'external',
    'hedge:both_tp/two:mY_cX:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:mY_mY:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mY_mY:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mY_cY:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mY_cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cY:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cY:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cY_mX:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cY_mX:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cY_dX:StopLoss': 'external',
    'hedge:both_tp/two:cY_dX:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cY_cX:StopLoss': 'external',
    'hedge:both_tp/two:cY_cX:TakeProfit': 'external',}

#: The cells the committed plugin booked an exit for a fire of a field the
#: venue no longer carried for the run: the position's last write before the
#: fire (another exit's modify without the field, a cancel's clear, a trail
#: drop's clear) took it off, and the fire, stamped long after the venue
#: surely took that write, is no exit's.
__test_helper_GRID_NOT_CARRIED = frozenset({
    'net:XY:mX_dX:StopLoss',
    'net:XY:mX_tX:StopLoss',
    'net:XY:mX_tX:TakeProfit',
    'net:XY:mX_tX:TrailingStop',
    'net:XY:mX_cX:StopLoss',
    'net:XY:mX_cX:TakeProfit',
    'net:XY:mX_cX:TrailingStop',
    'net:XY:mX_dY:StopLoss',
    'net:XY:mX_tY:StopLoss',
    'net:XY:mX_tY:TakeProfit',
    'net:XY:mX_tY:TrailingStop',
    'net:XY:mX_cY:StopLoss',
    'net:XY:mX_cY:TakeProfit',
    'net:XY:mX_cY:TrailingStop',
    'net:XY:dX:StopLoss',
    'net:XY:dX_mX:StopLoss',
    'net:XY:dX_tX:StopLoss',
    'net:XY:dX_tX:TakeProfit',
    'net:XY:dX_tX:TrailingStop',
    'net:XY:dX_cX:StopLoss',
    'net:XY:dX_cX:TakeProfit',
    'net:XY:dX_cX:TrailingStop',
    'net:XY:dX_tY:TakeProfit',
    'net:XY:dX_tY:TrailingStop',
    'net:XY:dX_cY:TakeProfit',
    'net:XY:dX_cY:TrailingStop',
    'net:XY:tX:StopLoss',
    'net:XY:tX:TakeProfit',
    'net:XY:tX:TrailingStop',
    'net:XY:tX_cX:StopLoss',
    'net:XY:tX_cX:TakeProfit',
    'net:XY:tX_cX:TrailingStop',
    'net:XY:cX:StopLoss',
    'net:XY:cX:TakeProfit',
    'net:XY:cX:TrailingStop',
    'net:XY:mY_dX:StopLoss',
    'net:XY:mY_tX:StopLoss',
    'net:XY:mY_tX:TakeProfit',
    'net:XY:mY_tX:TrailingStop',
    'net:XY:mY_cX:StopLoss',
    'net:XY:mY_cX:TakeProfit',
    'net:XY:mY_cX:TrailingStop',
    'net:XY:mY_dY:StopLoss',
    'net:XY:mY_tY:StopLoss',
    'net:XY:mY_tY:TakeProfit',
    'net:XY:mY_tY:TrailingStop',
    'net:XY:mY_cY:StopLoss',
    'net:XY:mY_cY:TakeProfit',
    'net:XY:mY_cY:TrailingStop',
    'net:XY:dY:StopLoss',
    'net:XY:dY_tX:TakeProfit',
    'net:XY:dY_tX:TrailingStop',
    'net:XY:dY_cX:TakeProfit',
    'net:XY:dY_cX:TrailingStop',
    'net:XY:dY_mY:StopLoss',
    'net:XY:dY_tY:StopLoss',
    'net:XY:dY_tY:TakeProfit',
    'net:XY:dY_tY:TrailingStop',
    'net:XY:dY_cY:StopLoss',
    'net:XY:dY_cY:TakeProfit',
    'net:XY:dY_cY:TrailingStop',
    'net:XY:tY:StopLoss',
    'net:XY:tY:TakeProfit',
    'net:XY:tY:TrailingStop',
    'net:XY:tY_cY:StopLoss',
    'net:XY:tY_cY:TakeProfit',
    'net:XY:tY_cY:TrailingStop',
    'net:XY:cY:StopLoss',
    'net:XY:cY:TakeProfit',
    'net:XY:cY:TrailingStop',
    'net:YX:mX_dX:StopLoss',
    'net:YX:mX_tX:StopLoss',
    'net:YX:mX_tX:TakeProfit',
    'net:YX:mX_tX:TrailingStop',
    'net:YX:mX_cX:StopLoss',
    'net:YX:mX_cX:TakeProfit',
    'net:YX:mX_cX:TrailingStop',
    'net:YX:mX_dY:StopLoss',
    'net:YX:mX_tY:StopLoss',
    'net:YX:mX_tY:TakeProfit',
    'net:YX:mX_tY:TrailingStop',
    'net:YX:mX_cY:StopLoss',
    'net:YX:mX_cY:TakeProfit',
    'net:YX:mX_cY:TrailingStop',
    'net:YX:dX:StopLoss',
    'net:YX:dX_mX:StopLoss',
    'net:YX:dX_tX:StopLoss',
    'net:YX:dX_tX:TakeProfit',
    'net:YX:dX_tX:TrailingStop',
    'net:YX:dX_cX:StopLoss',
    'net:YX:dX_cX:TakeProfit',
    'net:YX:dX_cX:TrailingStop',
    'net:YX:dX_tY:TakeProfit',
    'net:YX:dX_tY:TrailingStop',
    'net:YX:dX_cY:TakeProfit',
    'net:YX:dX_cY:TrailingStop',
    'net:YX:tX:StopLoss',
    'net:YX:tX:TakeProfit',
    'net:YX:tX:TrailingStop',
    'net:YX:tX_cX:StopLoss',
    'net:YX:tX_cX:TakeProfit',
    'net:YX:tX_cX:TrailingStop',
    'net:YX:cX:StopLoss',
    'net:YX:cX:TakeProfit',
    'net:YX:cX:TrailingStop',
    'net:YX:mY_dX:StopLoss',
    'net:YX:mY_tX:StopLoss',
    'net:YX:mY_tX:TakeProfit',
    'net:YX:mY_tX:TrailingStop',
    'net:YX:mY_cX:StopLoss',
    'net:YX:mY_cX:TakeProfit',
    'net:YX:mY_cX:TrailingStop',
    'net:YX:mY_dY:StopLoss',
    'net:YX:mY_tY:StopLoss',
    'net:YX:mY_tY:TakeProfit',
    'net:YX:mY_tY:TrailingStop',
    'net:YX:mY_cY:StopLoss',
    'net:YX:mY_cY:TakeProfit',
    'net:YX:mY_cY:TrailingStop',
    'net:YX:dY:StopLoss',
    'net:YX:dY_tX:TakeProfit',
    'net:YX:dY_tX:TrailingStop',
    'net:YX:dY_cX:TakeProfit',
    'net:YX:dY_cX:TrailingStop',
    'net:YX:dY_mY:StopLoss',
    'net:YX:dY_tY:StopLoss',
    'net:YX:dY_tY:TakeProfit',
    'net:YX:dY_tY:TrailingStop',
    'net:YX:dY_cY:StopLoss',
    'net:YX:dY_cY:TakeProfit',
    'net:YX:dY_cY:TrailingStop',
    'net:YX:tY:StopLoss',
    'net:YX:tY:TakeProfit',
    'net:YX:tY:TrailingStop',
    'net:YX:tY_cY:StopLoss',
    'net:YX:tY_cY:TakeProfit',
    'net:YX:tY_cY:TrailingStop',
    'net:YX:cY:StopLoss',
    'net:YX:cY:TakeProfit',
    'net:YX:cY:TrailingStop',
    'net:XYZ:dX:StopLoss',
    'net:XYZ:tX:StopLoss',
    'net:XYZ:tX:TakeProfit',
    'net:XYZ:tX:TrailingStop',
    'net:XYZ:cX:StopLoss',
    'net:XYZ:cX:TakeProfit',
    'net:XYZ:cX:TrailingStop',
    'net:XYZ:dY:StopLoss',
    'net:XYZ:tY:StopLoss',
    'net:XYZ:tY:TakeProfit',
    'net:XYZ:tY:TrailingStop',
    'net:XYZ:cY:StopLoss',
    'net:XYZ:cY:TakeProfit',
    'net:XYZ:cY:TrailingStop',
    'net:XYZ:dZ:StopLoss',
    'net:XYZ:tZ:StopLoss',
    'net:XYZ:tZ:TakeProfit',
    'net:XYZ:tZ:TrailingStop',
    'net:XYZ:cZ:StopLoss',
    'net:XYZ:cZ:TakeProfit',
    'net:XYZ:cZ:TrailingStop',})


@pytest.mark.parametrize('cell', __test_helper_grid_cells())
def __test_bybit_stop_fires_long_after_each_write_are_booked_as_the_committed_plugin_did__(
        tmp_path, monkeypatch, cell):
    """Out of every venue clock band, a fire is booked to the exits and quantities the committed plugin booked.

    The differential grid of :func:`__test_helper_grid_cells`: two and three
    netting trail exits, hedge exits of fixed and of changing fields, of one
    entry and of two, after every order of attaches, modifies, stop-loss
    drops and put-backs, trail drops and cancels. The attribution judges
    what the venue carried and which exit's own levels carried the fired
    field then; long after every write that is what the rows declare, so it
    books what the committed plugin booked. The one exception is
    :data:`__test_helper_GRID_NOT_CARRIED`: the committed plugin booked an
    exit there although no write of the run left the fired field on the
    position; such a fire is no exit's.
    """
    expected = ('external' if cell in __test_helper_GRID_NOT_CARRIED
                else __test_helper_GRID_HEAD[cell])

    assert __test_helper_grid_run(tmp_path, monkeypatch, cell) == expected


#: Where a fire of the in-band grid is stamped around one write
#: (:func:`__test_helper_band_run`): within the venue clock trail bound before
#: it left, a millisecond before it left (its rows already rewritten), while it
#: was in flight, a millisecond after its answer, and a millisecond inside and
#: outside the venue clock lead bound after the answer.
__test_helper_BAND_OFFSETS = ('in_trail', 'pre_send', 'flight', 'post_answer', 'lead_in',
                              'lead_out')

#: The hedge exits' own levels of the in-band grid, by shape.
__test_helper_BAND_HEDGE = {
    'both': {'X': {'tp': 1879.0, 'sl': 1887.0}, 'Y': {'tp': 1878.0, 'sl': 1888.0}},
    'tp_sl': {'X': {'tp': 1879.0}, 'Y': {'sl': 1887.0}},
    'both_tp': {'X': {'tp': 1879.0, 'sl': 1887.0}, 'Y': {'tp': 1878.0}},
    'three': {'X': {'tp': 1879.0, 'sl': 1887.0}, 'Y': {'sl': 1888.0},
              'Z': {'tp': 1878.0, 'sl': 1889.0}},
    'apart': {'X': {'tp': 1879.0, 'sl': 1887.0}, 'Y': {'tp': 1870.0, 'sl': 1890.0},
              'Z': {'tp': 1860.0, 'sl': 1895.0}},
}

#: How long after the step before it a quick step of the in-band grid runs
#: (an upper-case op of :func:`__test_helper_quick_band_sequences`): well
#: within the venue clock bounds of that step's write.
__test_helper_QUICK_STEP_MS = 3_000


def __test_helper_band_sequences() -> list[str]:
    """Every write sequence of the in-band grid, as ``mode:config:ops``.

    Netting (the trail exits of :data:`__test_helper_GRID_NETTING`): the
    exits of ``config`` attached in its order, then ``ops``, each one write:
    ``c`` a cancel, ``r`` a cancel whose clear the venue refuses, ``u`` one
    whose clear has an unknown outcome (it landed), ``n`` one answered "not
    modified", ``m`` a modify moving the take-profit, ``d`` one dropping the
    stop-loss, ``t`` one dropping the trail (a clear, then order legs), ``q``
    one changing the quantity, ``f`` a modify refused on a flat position,
    ``v`` a flat view of the position, ``w`` a view of it flipped. Hedge
    (short leg, the own levels of :data:`__test_helper_BAND_HEDGE`, of one
    entry or of two): ``c`` a cancel, ``m`` a modify of every own level,
    ``d`` / ``p`` one dropping the stop-loss / take-profit, ``s`` one putting
    the stop-loss back, ``v`` a flat view of the leg. Every step runs ten
    minutes after the one before (quick steps:
    :func:`__test_helper_quick_band_sequences`).
    """
    netting = ['', 'cX', 'cY', 'cX_cY', 'dY_cX', 'dX_cY', 'tX_cY', 'tY_cX', 'qX_cY', 'dX',
               'rX_cY', 'fX', 'uX_nX', 'uX_nY', 'vX_mX', 'wX_mY']
    out = [f"net:{order}:{ops}" for order in ('XY', 'YX') for ops in netting]
    out += [f"net:XYZ:{ops}" for ops in ('', 'cX', 'cZ', 'dX', 'tY', 'mX_cZ')]
    out += [f"net:X:{ops}" for ops in ('', 'cX', 'dX', 'mX', 'fX', 'uX_nX', 'vX_mX', 'wX_mX',
                                        'fX_mX')]
    for shape in ('both', 'tp_sl', 'both_tp'):
        for entries in ('one', 'two'):
            out += [f"hedge:{shape}/{entries}:{ops}"
                    for ops in ('', 'dX', 'dY_cX', 'cX_cY', 'mX', 'dX_sX')
                    if not (shape == 'tp_sl' and ops == 'dX_sX')]
    out += [f"hedge:three/one:{ops}" for ops in ('', 'pZ', 'pZ_cX', 'dX', 'cZ')]
    out += [f"hedge:both/one:{ops}" for ops in ('vX', 'vX_mX')]
    return out


def __test_helper_quick_band_sequences() -> list[str]:
    """The write sequences of the in-band grid with quick successive steps.

    Ops as in :func:`__test_helper_band_sequences`, plus ``a``: the exit's
    attach (an exit attached by an op is not attached with ``config``'s).
    An upper-case op runs :data:`__test_helper_QUICK_STEP_MS` after the step
    before it, so a fire placed around one write lies within the venue clock
    bounds of the next ones too: a release, a bare position and a later
    attach in one window (hedge exits of ``apart``, whose ``Y`` does not
    change the merged levels; ``bare`` ``Y``'s cancel before ``Z``'s
    attach, ``overlap`` after it), and the one-way position's clear followed
    by an attach.
    """
    return ['hedge:apart/one:AY_cX_CY_AZ', 'hedge:apart/one:AY_cX_AZ_CY',
            'net:X:cX_aY_cY_AZ', 'net:X:cX_aY_AZ_CY']


class _BandVenue:
    """The venue of the in-band grid: every call taken, unless the next trading-stop write is to fail."""

    def __init__(self, plugin):
        self.plugin = plugin
        self.orders = 0
        self.error: BybitAPIError | None = None

    def __len__(self) -> int:
        return 1

    def append(self, _value) -> None:
        """Canned answers are not used: the venue answers every call itself."""

    def pop(self, _index: int = 0) -> dict | BybitAPIError:
        endpoint = self.plugin.calls[-1][0]
        if endpoint == '/v5/order/create':
            self.orders += 1
            return {'orderId': f"venue-order-{self.orders}"}
        if self.error is not None and endpoint == '/v5/position/trading-stop':
            error, self.error = self.error, None
            return error
        return {}


def __test_helper_band_run(tmp_path, monkeypatch, sequence: str, delivery: str,
                           timings: dict[int, list] | None = None) -> dict:
    """Run one write sequence of the in-band grid and judge a fire at every offset of every write.

    Each write is ten minutes after the one before (a quick step of
    :func:`__test_helper_quick_band_sequences` three seconds) and answered
    300 ms after it left. ``delivery`` ``'dry'`` only runs the sequence and returns
    each write's timings by step: ``[sent, answered, journalled answer]``
    (the local times its first trading-stop request left and was answered,
    and the latest answer the journal recorded for the step; ``'nopost'``
    for a step without a request: a view). Otherwise ``timings`` (of a dry
    run) place a stop-loss and a take-profit fire at each offset of
    :data:`__test_helper_BAND_OFFSETS` of each step, for the whole position
    the live exits held then, built when the fire executed, and the fires
    are judged: ``'immediate'`` delivered right then (inside the write's
    request for ``pre_send`` and ``flight``, the clock restored after),
    ``'late'`` backfilled after the whole sequence, ``'adoption'`` read by a
    restarted process. Returns the verdict of every cell
    (``sequence:step:offset:stop type``): the booked ``exit=quantity``
    words, else ``'ambiguous'`` / ``'external'``.
    """
    mode, config, ops_text = sequence.split(':')
    ops = ops_text.split('_') if ops_text else []
    later = {op[1] for op in ops if op[0] in 'aA'}
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(
        tmp_path, f"band-{delivery}-{sequence.replace(':', '-').replace('/', '-')}")
    venue = _BandVenue(plugin)
    plugin._responses = venue
    state = SimpleNamespace(step=0, live=[], posts={}, inside={})
    original_call = plugin._call

    async def call(endpoint, params=None, *, method='get', body=None, auth=False):
        first = endpoint == '/v5/position/trading-stop' and state.step not in state.posts
        if first:
            state.posts[state.step] = [now[0], None]
            for run in state.inside.get((state.step, 'pre_send'), ()):
                run()
        try:
            return await original_call(endpoint, params, method=method, body=body, auth=auth)
        finally:
            if first:
                for run in state.inside.get((state.step, 'flight'), ()):
                    run()
            if endpoint == '/v5/position/trading-stop':
                now[0] += 300
                if state.posts[state.step][1] is None:
                    state.posts[state.step][1] = now[0]

    monkeypatch.setattr(plugin, '_call', call)
    steps: list = []
    if mode == 'net':
        unit, side = 0.002, 'Sell'
        plugin.store_ctx.upsert_order(
            'entry-Long', symbol='BTCUSDT', side='buy', qty=0.009, filled_qty=0.009,
            state='confirmed', intent_key='entry-Long', pine_entry_id='Long',
            extras={'kind': ENTRY_KIND_POSITION})
        current: dict[str, DispatchEnvelope] = {}

        def net_attach(exit_id: str) -> None:
            envelope = _trail_exit_envelope(
                **__test_helper_GRID_NETTING[exit_id],
                bar_ts_ms=1_752_600_000_000 + 60_000 * 'XYZ'.index(exit_id))
            asyncio.run(plugin.execute_exit(envelope))
            current[exit_id] = envelope
            state.live.append(exit_id)

        def net_op(kind: str, exit_id: str) -> None:
            old = current[exit_id]
            intent = old.intent
            assert isinstance(intent, ExitIntent)
            if kind in 'vw':
                plugin._observe_position_rows(
                    [_position_row() if kind == 'v' else _position_row(size='0.009', side='Sell')],
                    plugin._market, read_started_at=None)
                state.live.clear()
                return
            if kind in 'crun':
                venue.error = {
                    'r': BybitAPIError("params error: tp/sl/ts invalid", ret_code=10001),
                    'u': BybitAPIError("Server Timeout", ret_code=10000),
                    'n': BybitAPIError("not modified", ret_code=34040)}.get(kind)
                with contextlib.suppress(Exception):
                    asyncio.run(plugin.execute_cancel(DispatchEnvelope(
                        intent=CancelIntent(pine_id=intent.pine_id, symbol='BTCUSDT',
                                            from_entry='Long'),
                        run_tag='t3st', bar_ts_ms=old.bar_ts_ms + 1, coid_max_len=36)))
                if kind in 'cu' and exit_id in state.live:
                    state.live.remove(exit_id)
                return
            values = dict(pine_id=intent.pine_id, tp_price=intent.tp_price,
                          sl_price=intent.sl_price, trail_price=intent.trail_price,
                          trail_offset=intent.trail_offset, bar_ts_ms=old.bar_ts_ms, qty=intent.qty)
            if kind in 'mf':
                values['tp_price'] = (intent.tp_price or 0.0) + 1000.0
            elif kind == 'd':
                values['sl_price'] = None
            elif kind == 't':
                values['trail_price'] = None
                values['trail_offset'] = None
            elif kind == 'q':
                values['qty'] = 0.003
            if kind == 'f':
                venue.error = BybitAPIError("can not set tp/sl/ts for zero position",
                                            ret_code=10001)
            new = _trail_exit_envelope(**values)
            with contextlib.suppress(Exception):
                asyncio.run(plugin.modify_exit(old, new))
            if kind == 'f':
                state.live.clear()
            elif exit_id not in state.live:
                state.live.append(exit_id)
            current[exit_id] = new

        steps = [functools.partial(net_attach, exit_id) for exit_id in config
                 if exit_id not in later]
        steps += [functools.partial(net_attach, op[1]) if op[0] in 'aA'
                  else functools.partial(net_op, op[0].lower(), op[1]) for op in ops]
    else:
        plugin._position_mode = POSITION_MODE_HEDGE
        unit, side = 0.02, 'Buy'
        shape, entries = config.split('/')
        levels = {exit_id: dict(own) for exit_id, own in __test_helper_BAND_HEDGE[shape].items()}
        froms = {exit_id: 'S' if entries == 'one' or exit_id == 'X' else 'S2'
                 for exit_id in levels}
        for name in sorted(set(froms.values())):
            qty = round(0.02 * sum(1 for entry in froms.values() if entry == name), 6)
            plugin.store_ctx.upsert_order(
                f"entry-{name}", symbol='BTCUSDT', side='sell', qty=qty, filled_qty=qty,
                state='confirmed', intent_key=f"entry-{name}", pine_entry_id=name,
                extras={'kind': ENTRY_KIND_POSITION})

        def persist(exit_id: str) -> None:
            own = levels[exit_id]
            create_bracket_ownership_row(
                plugin.store_ctx, coid=f"attach-{exit_id.lower()}:2", symbol='BTCUSDT.P',
                side='buy', qty=0.02, intent_key=f"{exit_id}\\x00{froms[exit_id]}",
                pine_entry_id=exit_id, from_entry=froms[exit_id], leg_id='2',
                attach_coid=f"attach-{exit_id.lower()}", tp_price=own.get('tp'),
                sl_price=own.get('sl'), trail_price=None, trail_offset=None)

        def write(coid: str) -> None:
            tps = [levels[exit_id]['tp'] for exit_id in state.live if 'tp' in levels[exit_id]]
            sls = [levels[exit_id]['sl'] for exit_id in state.live if 'sl' in levels[exit_id]]
            asyncio.run(plugin.amend_bracket(
                'BTCUSDT', '2', side='buy', tp_price=max(tps) if tps else None,
                sl_price=min(sls) if sls else None, trail_offset=None, qty=0.02, coid=coid))

        def hedge_attach(exit_id: str) -> None:
            state.live.append(exit_id)
            persist(exit_id)
            write(f"attach-{exit_id.lower()}")

        def hedge_op(kind: str, exit_id: str) -> None:
            if kind == 'v':
                plugin._observe_position_rows([_position_row(positionIdx=2)], plugin._market,
                                              read_started_at=None)
                state.live.clear()
                return
            if kind == 'c':
                coid = f"attach-{exit_id.lower()}:2"
                update_bracket_ownership_state(
                    plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_CLEARING,
                    extras_patch={EXTRAS_KEY_BRACKET_OWN_CLEAR_COID: f"clear-{exit_id.lower()}"})
                state.live.remove(exit_id)
                write(f"clear-{exit_id.lower()}")
                update_bracket_ownership_state(
                    plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_RELEASED,
                    close_row=True)
                return
            own = levels[exit_id]
            if kind == 'm':
                for name in list(own):
                    own[name] += 1.0 if name == 'sl' else -1.0
            elif kind == 'd':
                own.pop('sl', None)
            elif kind == 'p':
                own.pop('tp', None)
            elif kind == 's':
                own['sl'] = __test_helper_BAND_HEDGE[shape][exit_id]['sl']
            persist(exit_id)
            write(f"attach-{exit_id.lower()}")

        steps = [functools.partial(hedge_attach, exit_id) for exit_id in levels
                 if exit_id not in later]
        steps += [functools.partial(hedge_attach, op[1]) if op[0] in 'aA'
                  else functools.partial(hedge_op, op[0].lower(), op[1]) for op in ops]
    quick = [False] * (len(steps) - len(ops)) + [op[0].isupper() for op in ops]
    fires: dict[str, tuple[dict, int]] = {}
    verdicts: dict[str, str] = {}

    def verdict(judge, fire: dict) -> str:
        claims, ambiguous = judge._attribute_venue_bracket_execution(fire, judge._market)
        booked = sorted(f"{pine_id}={round(qty, 6)}" for pine_id, _entry, _leg, qty in claims)
        return ' '.join(booked) if booked else 'ambiguous' if ambiguous else 'external'

    def fire_at(step: int, offset: str) -> None:
        sent, answered, journalled = timings[step]
        journalled = answered if journalled in (None, 'nopost') else max(answered, journalled)
        exec_ms = {'in_trail': sent - VENUE_CLOCK_TRAIL_MAX_MS + 1, 'pre_send': sent - 1,
                   'flight': sent + 150, 'post_answer': answered + 1,
                   'lead_in': answered + VENUE_CLOCK_LEAD_MAX_MS - 1,
                   'lead_out': journalled + VENUE_CLOCK_LEAD_MAX_MS + 1}[offset]
        qty = repr(round(unit * max(1, len(state.live)), 6))
        for kind in ('StopLoss', 'TakeProfit'):
            cell = f"{mode}:{config}:{ops_text or '-'}:{step}:{offset}:{kind}"
            fire = _venue_stop_execution(
                execId=f"fire-{step}-{offset}-{kind}", orderId=f"venue-fire-{step}-{offset}-{kind}",
                stopOrderType=kind, side=side, execQty=qty, closedSize=qty,
                execTime=str(exec_ms))
            fires[cell] = (fire, exec_ms)
            if delivery != 'immediate':
                continue
            saved = now[0]
            now[0] = max(now[0], exec_ms)
            verdicts[cell] = verdict(plugin, fire)
            now[0] = saved

    for step, run in enumerate(steps):
        state.step = step
        start = now[0]
        if timings is not None:
            nopost = timings[step][2] == 'nopost'
            before = ['in_trail', *(['pre_send'] if nopost else [])]
            for offset in before:
                fire_at(step, offset)
            if not nopost:
                state.inside = {(step, offset): [functools.partial(fire_at, step, offset)]
                                for offset in ('pre_send', 'flight')}
        run()
        if step not in state.posts:
            state.posts[step] = [start, now[0], 'nopost']
        if timings is not None:
            after = ['post_answer', 'lead_in', 'lead_out']
            if timings[step][2] == 'nopost':
                after.insert(0, 'flight')
            for offset in after:
                fire_at(step, offset)
        now[0] += (__test_helper_QUICK_STEP_MS if step + 1 < len(steps) and quick[step + 1]
                   else 600_000)
    if delivery == 'dry':
        writes = [write for history in plugin._trading_stop_histories().values()
                  for write in history]
        return {step: post if len(post) == 3 else [*post, max(
            (write.answered_ms for write in writes if write.answered_ms is not None
             and post[0] <= write.answered_ms < min(
                post[0] + 300_000, state.posts.get(step + 1, [post[0] + 300_000])[0])),
            default=None)]
                for step, post in state.posts.items()}
    if delivery == 'immediate':
        return verdicts
    now[0] = max(exec_ms for _fire, exec_ms in fires.values()) + 600_000
    judge = plugin
    if delivery == 'adoption':
        judge = __test_helper_restart(plugin, store, identity)
        if mode == 'hedge':
            judge._position_mode = POSITION_MODE_HEDGE
    return {cell: verdict(judge, fire) for cell, (fire, _exec_ms) in fires.items()}


#: What the committed plugin booked for every cell of the in-band grid
#: (:func:`__test_helper_band_sequences`, ``sequence:step:offset:stop type``) when the
#: fire was delivered the moment it executed (taken from runs of it on the same
#: grid, each fire delivered before the next step ran).
__test_helper_BAND_HEAD = {
    'hedge:both/one:-:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:-:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:-:0:in_trail:StopLoss': 'external',
    'hedge:both/one:-:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:-:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:-:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:-:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:-:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:-:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:-:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:-:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:-:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:-:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:-:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:-:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:-:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:cX_cY:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:cX_cY:0:in_trail:StopLoss': 'external',
    'hedge:both/one:cX_cY:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:cX_cY:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:cX_cY:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:cX_cY:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:cX_cY:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:cX_cY:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:cX_cY:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:cX_cY:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:cX_cY:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:cX_cY:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:cX_cY:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:cX_cY:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:2:flight:StopLoss': 'ambiguous',
    'hedge:both/one:cX_cY:2:flight:TakeProfit': 'ambiguous',
    'hedge:both/one:cX_cY:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:cX_cY:2:lead_in:StopLoss': 'Y=0.02',
    'hedge:both/one:cX_cY:2:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_cY:2:lead_out:StopLoss': 'Y=0.02',
    'hedge:both/one:cX_cY:2:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_cY:2:post_answer:StopLoss': 'ambiguous',
    'hedge:both/one:cX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'hedge:both/one:cX_cY:2:pre_send:StopLoss': 'ambiguous',
    'hedge:both/one:cX_cY:2:pre_send:TakeProfit': 'ambiguous',
    'hedge:both/one:cX_cY:3:flight:StopLoss': 'Y=0.02',
    'hedge:both/one:cX_cY:3:flight:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_cY:3:in_trail:StopLoss': 'Y=0.02',
    'hedge:both/one:cX_cY:3:in_trail:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_cY:3:lead_in:StopLoss': 'external',
    'hedge:both/one:cX_cY:3:lead_in:TakeProfit': 'external',
    'hedge:both/one:cX_cY:3:lead_out:StopLoss': 'external',
    'hedge:both/one:cX_cY:3:lead_out:TakeProfit': 'external',
    'hedge:both/one:cX_cY:3:post_answer:StopLoss': 'Y=0.02',
    'hedge:both/one:cX_cY:3:post_answer:TakeProfit': 'Y=0.02',
    'hedge:both/one:cX_cY:3:pre_send:StopLoss': 'Y=0.02',
    'hedge:both/one:cX_cY:3:pre_send:TakeProfit': 'Y=0.02',
    'hedge:both/one:dX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:dX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:dX:0:in_trail:StopLoss': 'external',
    'hedge:both/one:dX:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:dX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:dX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:dX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:dX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:dX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:dX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:dX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:dX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:dX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:dX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:dX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:2:flight:StopLoss': 'Y=0.04',
    'hedge:both/one:dX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:both/one:dX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:both/one:dX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:both/one:dX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:both/one:dX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:dX_sX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:dX_sX:0:in_trail:StopLoss': 'external',
    'hedge:both/one:dX_sX:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:dX_sX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:dX_sX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:dX_sX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:dX_sX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:dX_sX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:dX_sX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:dX_sX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:dX_sX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:dX_sX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:dX_sX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:dX_sX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:2:flight:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_sX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_sX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_sX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_sX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_sX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:in_trail:StopLoss': 'Y=0.04',
    'hedge:both/one:dX_sX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dX_sX:3:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:dY_cX:0:in_trail:StopLoss': 'external',
    'hedge:both/one:dY_cX:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:dY_cX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:dY_cX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:dY_cX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:dY_cX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:dY_cX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:dY_cX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:2:flight:StopLoss': 'X=0.04',
    'hedge:both/one:dY_cX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:2:lead_in:StopLoss': 'X=0.04',
    'hedge:both/one:dY_cX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:2:lead_out:StopLoss': 'X=0.04',
    'hedge:both/one:dY_cX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:2:post_answer:StopLoss': 'X=0.04',
    'hedge:both/one:dY_cX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:2:pre_send:StopLoss': 'X=0.04',
    'hedge:both/one:dY_cX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:3:flight:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:3:flight:TakeProfit': 'ambiguous',
    'hedge:both/one:dY_cX:3:in_trail:StopLoss': 'X=0.04',
    'hedge:both/one:dY_cX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:dY_cX:3:lead_in:StopLoss': 'external',
    'hedge:both/one:dY_cX:3:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both/one:dY_cX:3:lead_out:StopLoss': 'external',
    'hedge:both/one:dY_cX:3:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both/one:dY_cX:3:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:3:post_answer:TakeProfit': 'ambiguous',
    'hedge:both/one:dY_cX:3:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:dY_cX:3:pre_send:TakeProfit': 'ambiguous',
    'hedge:both/one:mX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:mX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:mX:0:in_trail:StopLoss': 'external',
    'hedge:both/one:mX:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:mX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:mX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:mX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:mX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:mX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:mX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:mX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:mX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:mX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:mX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:mX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:mX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:vX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:vX:0:in_trail:StopLoss': 'external',
    'hedge:both/one:vX:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:vX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:vX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:vX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:vX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:vX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:vX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:vX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:vX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:vX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:vX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:vX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:2:flight:StopLoss': 'ambiguous',
    'hedge:both/one:vX:2:flight:TakeProfit': 'ambiguous',
    'hedge:both/one:vX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:2:lead_in:StopLoss': 'ambiguous',
    'hedge:both/one:vX:2:lead_in:TakeProfit': 'ambiguous',
    'hedge:both/one:vX:2:lead_out:StopLoss': 'ambiguous',
    'hedge:both/one:vX:2:lead_out:TakeProfit': 'ambiguous',
    'hedge:both/one:vX:2:post_answer:StopLoss': 'ambiguous',
    'hedge:both/one:vX:2:post_answer:TakeProfit': 'ambiguous',
    'hedge:both/one:vX:2:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/one:vX_mX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/one:vX_mX:0:in_trail:StopLoss': 'external',
    'hedge:both/one:vX_mX:0:in_trail:TakeProfit': 'external',
    'hedge:both/one:vX_mX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/one:vX_mX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/one:vX_mX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/one:vX_mX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/one:vX_mX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/one:vX_mX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/one:vX_mX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/one:vX_mX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/one:vX_mX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/one:vX_mX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/one:vX_mX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:2:flight:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:2:flight:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:2:lead_in:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:2:lead_in:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:2:lead_out:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:2:lead_out:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:2:post_answer:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:2:post_answer:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:2:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/one:vX_mX:3:flight:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:3:flight:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:3:in_trail:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:3:in_trail:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:3:lead_in:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:3:lead_in:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:3:lead_out:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:3:lead_out:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:3:post_answer:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:3:post_answer:TakeProfit': 'ambiguous',
    'hedge:both/one:vX_mX:3:pre_send:StopLoss': 'ambiguous',
    'hedge:both/one:vX_mX:3:pre_send:TakeProfit': 'ambiguous',
    'hedge:both/two:-:0:flight:StopLoss': 'X=0.02',
    'hedge:both/two:-:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/two:-:0:in_trail:StopLoss': 'external',
    'hedge:both/two:-:0:in_trail:TakeProfit': 'external',
    'hedge:both/two:-:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/two:-:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/two:-:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/two:-:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/two:-:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/two:-:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/two:-:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/two:-:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/two:-:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/two:-:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/two:-:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:-:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:0:flight:StopLoss': 'X=0.02',
    'hedge:both/two:cX_cY:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/two:cX_cY:0:in_trail:StopLoss': 'external',
    'hedge:both/two:cX_cY:0:in_trail:TakeProfit': 'external',
    'hedge:both/two:cX_cY:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/two:cX_cY:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/two:cX_cY:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/two:cX_cY:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/two:cX_cY:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/two:cX_cY:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/two:cX_cY:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/two:cX_cY:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/two:cX_cY:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/two:cX_cY:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/two:cX_cY:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:2:flight:StopLoss': 'ambiguous',
    'hedge:both/two:cX_cY:2:flight:TakeProfit': 'ambiguous',
    'hedge:both/two:cX_cY:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:cX_cY:2:lead_in:StopLoss': 'Y=0.02',
    'hedge:both/two:cX_cY:2:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_cY:2:lead_out:StopLoss': 'Y=0.02',
    'hedge:both/two:cX_cY:2:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_cY:2:post_answer:StopLoss': 'ambiguous',
    'hedge:both/two:cX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'hedge:both/two:cX_cY:2:pre_send:StopLoss': 'ambiguous',
    'hedge:both/two:cX_cY:2:pre_send:TakeProfit': 'ambiguous',
    'hedge:both/two:cX_cY:3:flight:StopLoss': 'Y=0.02',
    'hedge:both/two:cX_cY:3:flight:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_cY:3:in_trail:StopLoss': 'Y=0.02',
    'hedge:both/two:cX_cY:3:in_trail:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_cY:3:lead_in:StopLoss': 'external',
    'hedge:both/two:cX_cY:3:lead_in:TakeProfit': 'external',
    'hedge:both/two:cX_cY:3:lead_out:StopLoss': 'external',
    'hedge:both/two:cX_cY:3:lead_out:TakeProfit': 'external',
    'hedge:both/two:cX_cY:3:post_answer:StopLoss': 'Y=0.02',
    'hedge:both/two:cX_cY:3:post_answer:TakeProfit': 'Y=0.02',
    'hedge:both/two:cX_cY:3:pre_send:StopLoss': 'Y=0.02',
    'hedge:both/two:cX_cY:3:pre_send:TakeProfit': 'Y=0.02',
    'hedge:both/two:dX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/two:dX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/two:dX:0:in_trail:StopLoss': 'external',
    'hedge:both/two:dX:0:in_trail:TakeProfit': 'external',
    'hedge:both/two:dX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/two:dX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/two:dX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/two:dX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/two:dX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/two:dX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/two:dX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/two:dX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/two:dX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/two:dX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/two:dX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:2:flight:StopLoss': 'Y=0.04',
    'hedge:both/two:dX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:both/two:dX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:both/two:dX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:both/two:dX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:both/two:dX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/two:dX_sX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/two:dX_sX:0:in_trail:StopLoss': 'external',
    'hedge:both/two:dX_sX:0:in_trail:TakeProfit': 'external',
    'hedge:both/two:dX_sX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/two:dX_sX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/two:dX_sX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/two:dX_sX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/two:dX_sX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/two:dX_sX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/two:dX_sX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/two:dX_sX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/two:dX_sX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/two:dX_sX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/two:dX_sX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:2:flight:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_sX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_sX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_sX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_sX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_sX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:in_trail:StopLoss': 'Y=0.04',
    'hedge:both/two:dX_sX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dX_sX:3:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/two:dY_cX:0:in_trail:StopLoss': 'external',
    'hedge:both/two:dY_cX:0:in_trail:TakeProfit': 'external',
    'hedge:both/two:dY_cX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/two:dY_cX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/two:dY_cX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/two:dY_cX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/two:dY_cX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/two:dY_cX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:2:flight:StopLoss': 'X=0.04',
    'hedge:both/two:dY_cX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:2:lead_in:StopLoss': 'X=0.04',
    'hedge:both/two:dY_cX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:2:lead_out:StopLoss': 'X=0.04',
    'hedge:both/two:dY_cX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:2:post_answer:StopLoss': 'X=0.04',
    'hedge:both/two:dY_cX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:2:pre_send:StopLoss': 'X=0.04',
    'hedge:both/two:dY_cX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:3:flight:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:3:flight:TakeProfit': 'ambiguous',
    'hedge:both/two:dY_cX:3:in_trail:StopLoss': 'X=0.04',
    'hedge:both/two:dY_cX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:dY_cX:3:lead_in:StopLoss': 'external',
    'hedge:both/two:dY_cX:3:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both/two:dY_cX:3:lead_out:StopLoss': 'external',
    'hedge:both/two:dY_cX:3:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both/two:dY_cX:3:post_answer:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:3:post_answer:TakeProfit': 'ambiguous',
    'hedge:both/two:dY_cX:3:pre_send:StopLoss': 'X=0.02',
    'hedge:both/two:dY_cX:3:pre_send:TakeProfit': 'ambiguous',
    'hedge:both/two:mX:0:flight:StopLoss': 'X=0.02',
    'hedge:both/two:mX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both/two:mX:0:in_trail:StopLoss': 'external',
    'hedge:both/two:mX:0:in_trail:TakeProfit': 'external',
    'hedge:both/two:mX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both/two:mX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both/two:mX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both/two:mX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both/two:mX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both/two:mX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both/two:mX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both/two:mX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both/two:mX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both/two:mX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both/two:mX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:both/two:mX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:-:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:-:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:-:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:-:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/one:-:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/one:-:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:-:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/one:-:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:-:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:-:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:-:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:-:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:-:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:-:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:-:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/one:-:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:-:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:-:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:-:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:-:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:-:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:-:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:-:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:-:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:cX_cY:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/one:cX_cY:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cX_cY:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:cX_cY:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:cX_cY:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:cX_cY:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:cX_cY:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:cX_cY:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:cX_cY:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:cX_cY:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:cX_cY:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:cX_cY:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:cX_cY:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:cX_cY:2:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:2:flight:TakeProfit': 'ambiguous',
    'hedge:both_tp/one:cX_cY:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/one:cX_cY:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:cX_cY:2:lead_in:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:2:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:cX_cY:2:lead_out:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:2:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:cX_cY:2:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'hedge:both_tp/one:cX_cY:2:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:cX_cY:2:pre_send:TakeProfit': 'ambiguous',
    'hedge:both_tp/one:cX_cY:3:flight:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:3:flight:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:cX_cY:3:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:3:in_trail:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:cX_cY:3:lead_in:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:3:lead_in:TakeProfit': 'external',
    'hedge:both_tp/one:cX_cY:3:lead_out:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:3:lead_out:TakeProfit': 'external',
    'hedge:both_tp/one:cX_cY:3:post_answer:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:3:post_answer:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:cX_cY:3:pre_send:StopLoss': 'external',
    'hedge:both_tp/one:cX_cY:3:pre_send:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:dX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:dX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/one:dX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:2:flight:StopLoss': 'external',
    'hedge:both_tp/one:dX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:2:lead_in:StopLoss': 'external',
    'hedge:both_tp/one:dX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:2:lead_out:StopLoss': 'external',
    'hedge:both_tp/one:dX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:2:post_answer:StopLoss': 'external',
    'hedge:both_tp/one:dX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX:2:pre_send:StopLoss': 'external',
    'hedge:both_tp/one:dX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:dX_sX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/one:dX_sX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX_sX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX_sX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dX_sX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dX_sX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:2:flight:StopLoss': 'external',
    'hedge:both_tp/one:dX_sX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:2:lead_in:StopLoss': 'external',
    'hedge:both_tp/one:dX_sX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:2:lead_out:StopLoss': 'external',
    'hedge:both_tp/one:dX_sX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:2:post_answer:StopLoss': 'external',
    'hedge:both_tp/one:dX_sX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:2:pre_send:StopLoss': 'external',
    'hedge:both_tp/one:dX_sX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:3:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:3:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:3:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:dX_sX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:3:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:3:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:3:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:3:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:3:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:3:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dX_sX:3:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dX_sX:3:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:dY_cX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/one:dY_cX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dY_cX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:dY_cX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:2:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:2:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:2:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:2:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:2:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:3:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:3:flight:TakeProfit': 'ambiguous',
    'hedge:both_tp/one:dY_cX:3:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/one:dY_cX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:dY_cX:3:lead_in:StopLoss': 'external',
    'hedge:both_tp/one:dY_cX:3:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:dY_cX:3:lead_out:StopLoss': 'external',
    'hedge:both_tp/one:dY_cX:3:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both_tp/one:dY_cX:3:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:3:post_answer:TakeProfit': 'ambiguous',
    'hedge:both_tp/one:dY_cX:3:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:dY_cX:3:pre_send:TakeProfit': 'ambiguous',
    'hedge:both_tp/one:mX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:mX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/one:mX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/one:mX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:mX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:mX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:mX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:mX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/one:mX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/one:mX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:2:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:2:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:2:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:2:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/one:mX:2:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/one:mX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:-:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:-:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:-:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:-:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/two:-:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/two:-:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:-:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/two:-:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:-:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:-:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:-:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:-:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:-:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:-:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:-:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/two:-:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:-:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:-:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:-:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:-:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:-:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:-:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:-:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:-:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:cX_cY:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/two:cX_cY:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cX_cY:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:cX_cY:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:cX_cY:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:cX_cY:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:cX_cY:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:cX_cY:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:cX_cY:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:cX_cY:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:cX_cY:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:cX_cY:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:cX_cY:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:cX_cY:2:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:2:flight:TakeProfit': 'ambiguous',
    'hedge:both_tp/two:cX_cY:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/two:cX_cY:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:cX_cY:2:lead_in:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:2:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:cX_cY:2:lead_out:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:2:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:cX_cY:2:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'hedge:both_tp/two:cX_cY:2:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:cX_cY:2:pre_send:TakeProfit': 'ambiguous',
    'hedge:both_tp/two:cX_cY:3:flight:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:3:flight:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:cX_cY:3:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:3:in_trail:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:cX_cY:3:lead_in:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:3:lead_in:TakeProfit': 'external',
    'hedge:both_tp/two:cX_cY:3:lead_out:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:3:lead_out:TakeProfit': 'external',
    'hedge:both_tp/two:cX_cY:3:post_answer:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:3:post_answer:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:cX_cY:3:pre_send:StopLoss': 'external',
    'hedge:both_tp/two:cX_cY:3:pre_send:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:dX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:dX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/two:dX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:2:flight:StopLoss': 'external',
    'hedge:both_tp/two:dX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:2:lead_in:StopLoss': 'external',
    'hedge:both_tp/two:dX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:2:lead_out:StopLoss': 'external',
    'hedge:both_tp/two:dX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:2:post_answer:StopLoss': 'external',
    'hedge:both_tp/two:dX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX:2:pre_send:StopLoss': 'external',
    'hedge:both_tp/two:dX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:dX_sX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/two:dX_sX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX_sX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX_sX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dX_sX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dX_sX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:2:flight:StopLoss': 'external',
    'hedge:both_tp/two:dX_sX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:2:lead_in:StopLoss': 'external',
    'hedge:both_tp/two:dX_sX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:2:lead_out:StopLoss': 'external',
    'hedge:both_tp/two:dX_sX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:2:post_answer:StopLoss': 'external',
    'hedge:both_tp/two:dX_sX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:2:pre_send:StopLoss': 'external',
    'hedge:both_tp/two:dX_sX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:3:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:3:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:3:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:dX_sX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:3:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:3:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:3:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:3:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:3:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:3:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dX_sX:3:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dX_sX:3:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:dY_cX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/two:dY_cX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dY_cX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:dY_cX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:2:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:2:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:2:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:2:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:2:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:3:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:3:flight:TakeProfit': 'ambiguous',
    'hedge:both_tp/two:dY_cX:3:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/two:dY_cX:3:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:dY_cX:3:lead_in:StopLoss': 'external',
    'hedge:both_tp/two:dY_cX:3:lead_in:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:dY_cX:3:lead_out:StopLoss': 'external',
    'hedge:both_tp/two:dY_cX:3:lead_out:TakeProfit': 'Y=0.02',
    'hedge:both_tp/two:dY_cX:3:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:3:post_answer:TakeProfit': 'ambiguous',
    'hedge:both_tp/two:dY_cX:3:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:dY_cX:3:pre_send:TakeProfit': 'ambiguous',
    'hedge:both_tp/two:mX:0:flight:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mX:0:flight:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:mX:0:in_trail:StopLoss': 'external',
    'hedge:both_tp/two:mX:0:in_trail:TakeProfit': 'external',
    'hedge:both_tp/two:mX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:mX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:mX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:mX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:mX:1:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:1:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:both_tp/two:mX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:both_tp/two:mX:1:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:1:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:1:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:1:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:1:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:1:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:1:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:1:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:2:flight:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:2:flight:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:2:in_trail:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:2:in_trail:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:2:lead_in:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:2:lead_in:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:2:lead_out:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:2:lead_out:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:2:post_answer:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:2:post_answer:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:both_tp/two:mX:2:pre_send:StopLoss': 'X=0.04',
    'hedge:both_tp/two:mX:2:pre_send:TakeProfit': 'X=0.02 Y=0.02',
    'hedge:three/one:-:0:flight:StopLoss': 'X=0.02',
    'hedge:three/one:-:0:flight:TakeProfit': 'X=0.02',
    'hedge:three/one:-:0:in_trail:StopLoss': 'external',
    'hedge:three/one:-:0:in_trail:TakeProfit': 'external',
    'hedge:three/one:-:0:lead_in:StopLoss': 'X=0.02',
    'hedge:three/one:-:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:three/one:-:0:lead_out:StopLoss': 'X=0.02',
    'hedge:three/one:-:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:three/one:-:0:post_answer:StopLoss': 'X=0.02',
    'hedge:three/one:-:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:three/one:-:0:pre_send:StopLoss': 'X=0.02',
    'hedge:three/one:-:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:three/one:-:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:-:1:flight:TakeProfit': 'X=0.04',
    'hedge:three/one:-:1:in_trail:StopLoss': 'X=0.02',
    'hedge:three/one:-:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:three/one:-:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:-:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:three/one:-:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:-:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:three/one:-:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:-:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:three/one:-:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:-:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:three/one:-:2:flight:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:-:2:flight:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:-:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:-:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:three/one:-:2:lead_in:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:-:2:lead_in:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:-:2:lead_out:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:-:2:lead_out:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:-:2:post_answer:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:-:2:post_answer:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:-:2:pre_send:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:-:2:pre_send:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:cZ:0:flight:StopLoss': 'X=0.02',
    'hedge:three/one:cZ:0:flight:TakeProfit': 'X=0.02',
    'hedge:three/one:cZ:0:in_trail:StopLoss': 'external',
    'hedge:three/one:cZ:0:in_trail:TakeProfit': 'external',
    'hedge:three/one:cZ:0:lead_in:StopLoss': 'X=0.02',
    'hedge:three/one:cZ:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:three/one:cZ:0:lead_out:StopLoss': 'X=0.02',
    'hedge:three/one:cZ:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:three/one:cZ:0:post_answer:StopLoss': 'X=0.02',
    'hedge:three/one:cZ:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:three/one:cZ:0:pre_send:StopLoss': 'X=0.02',
    'hedge:three/one:cZ:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:three/one:cZ:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:1:flight:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:1:in_trail:StopLoss': 'X=0.02',
    'hedge:three/one:cZ:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:three/one:cZ:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:2:flight:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:cZ:2:flight:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:cZ:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:2:lead_in:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:cZ:2:lead_in:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:cZ:2:lead_out:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:cZ:2:lead_out:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:cZ:2:post_answer:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:cZ:2:post_answer:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:cZ:2:pre_send:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:cZ:2:pre_send:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:cZ:3:flight:StopLoss': 'ambiguous',
    'hedge:three/one:cZ:3:flight:TakeProfit': 'X=0.02 Z=0.02',
    'hedge:three/one:cZ:3:in_trail:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:cZ:3:in_trail:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:cZ:3:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:3:lead_in:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:3:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:cZ:3:lead_out:TakeProfit': 'X=0.04',
    'hedge:three/one:cZ:3:post_answer:StopLoss': 'ambiguous',
    'hedge:three/one:cZ:3:post_answer:TakeProfit': 'X=0.02 Z=0.02',
    'hedge:three/one:cZ:3:pre_send:StopLoss': 'ambiguous',
    'hedge:three/one:cZ:3:pre_send:TakeProfit': 'X=0.02 Z=0.02',
    'hedge:three/one:dX:0:flight:StopLoss': 'X=0.02',
    'hedge:three/one:dX:0:flight:TakeProfit': 'X=0.02',
    'hedge:three/one:dX:0:in_trail:StopLoss': 'external',
    'hedge:three/one:dX:0:in_trail:TakeProfit': 'external',
    'hedge:three/one:dX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:three/one:dX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:three/one:dX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:three/one:dX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:three/one:dX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:three/one:dX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:three/one:dX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:three/one:dX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:three/one:dX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:dX:1:flight:TakeProfit': 'X=0.04',
    'hedge:three/one:dX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:three/one:dX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:three/one:dX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:dX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:three/one:dX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:dX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:three/one:dX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:dX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:three/one:dX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:dX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:three/one:dX:2:flight:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:dX:2:flight:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:dX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:three/one:dX:2:lead_in:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:dX:2:lead_in:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:2:lead_out:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:dX:2:lead_out:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:2:post_answer:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:dX:2:post_answer:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:2:pre_send:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:dX:2:pre_send:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:3:flight:StopLoss': 'Y=0.02 Z=0.04',
    'hedge:three/one:dX:3:flight:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:3:in_trail:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:dX:3:in_trail:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:3:lead_in:StopLoss': 'Y=0.02 Z=0.04',
    'hedge:three/one:dX:3:lead_in:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:3:lead_out:StopLoss': 'Y=0.02 Z=0.04',
    'hedge:three/one:dX:3:lead_out:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:3:post_answer:StopLoss': 'Y=0.02 Z=0.04',
    'hedge:three/one:dX:3:post_answer:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:dX:3:pre_send:StopLoss': 'Y=0.02 Z=0.04',
    'hedge:three/one:dX:3:pre_send:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ:0:flight:StopLoss': 'X=0.02',
    'hedge:three/one:pZ:0:flight:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ:0:in_trail:StopLoss': 'external',
    'hedge:three/one:pZ:0:in_trail:TakeProfit': 'external',
    'hedge:three/one:pZ:0:lead_in:StopLoss': 'X=0.02',
    'hedge:three/one:pZ:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ:0:lead_out:StopLoss': 'X=0.02',
    'hedge:three/one:pZ:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ:0:post_answer:StopLoss': 'X=0.02',
    'hedge:three/one:pZ:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ:0:pre_send:StopLoss': 'X=0.02',
    'hedge:three/one:pZ:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ:1:flight:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ:1:in_trail:StopLoss': 'X=0.02',
    'hedge:three/one:pZ:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ:2:flight:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:2:flight:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ:2:lead_in:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:2:lead_in:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ:2:lead_out:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:2:lead_out:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ:2:post_answer:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:2:post_answer:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ:2:pre_send:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:2:pre_send:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ:3:flight:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:3:flight:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ:3:in_trail:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:3:in_trail:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ:3:lead_in:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:3:lead_in:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ:3:lead_out:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:3:lead_out:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ:3:post_answer:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:3:post_answer:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ:3:pre_send:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ:3:pre_send:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ_cX:0:flight:StopLoss': 'X=0.02',
    'hedge:three/one:pZ_cX:0:flight:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ_cX:0:in_trail:StopLoss': 'external',
    'hedge:three/one:pZ_cX:0:in_trail:TakeProfit': 'external',
    'hedge:three/one:pZ_cX:0:lead_in:StopLoss': 'X=0.02',
    'hedge:three/one:pZ_cX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ_cX:0:lead_out:StopLoss': 'X=0.02',
    'hedge:three/one:pZ_cX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ_cX:0:post_answer:StopLoss': 'X=0.02',
    'hedge:three/one:pZ_cX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ_cX:0:pre_send:StopLoss': 'X=0.02',
    'hedge:three/one:pZ_cX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ_cX:1:flight:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ_cX:1:flight:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:1:in_trail:StopLoss': 'X=0.02',
    'hedge:three/one:pZ_cX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:three/one:pZ_cX:1:lead_in:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ_cX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:1:lead_out:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ_cX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:1:post_answer:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ_cX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:1:pre_send:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ_cX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:2:flight:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:2:flight:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ_cX:2:in_trail:StopLoss': 'X=0.02 Y=0.02',
    'hedge:three/one:pZ_cX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:2:lead_in:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:2:lead_in:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ_cX:2:lead_out:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:2:lead_out:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ_cX:2:post_answer:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:2:post_answer:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ_cX:2:pre_send:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:2:pre_send:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ_cX:3:flight:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:3:flight:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ_cX:3:in_trail:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:3:in_trail:TakeProfit': 'X=0.02 Z=0.04',
    'hedge:three/one:pZ_cX:3:lead_in:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:3:lead_in:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ_cX:3:lead_out:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:3:lead_out:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ_cX:3:post_answer:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:3:post_answer:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ_cX:3:pre_send:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:3:pre_send:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ_cX:4:flight:StopLoss': 'ambiguous',
    'hedge:three/one:pZ_cX:4:flight:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:4:in_trail:StopLoss': 'X=0.02 Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:4:in_trail:TakeProfit': 'X=0.06',
    'hedge:three/one:pZ_cX:4:lead_in:StopLoss': 'Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:4:lead_in:TakeProfit': 'external',
    'hedge:three/one:pZ_cX:4:lead_out:StopLoss': 'Y=0.02 Z=0.02',
    'hedge:three/one:pZ_cX:4:lead_out:TakeProfit': 'external',
    'hedge:three/one:pZ_cX:4:post_answer:StopLoss': 'ambiguous',
    'hedge:three/one:pZ_cX:4:post_answer:TakeProfit': 'X=0.04',
    'hedge:three/one:pZ_cX:4:pre_send:StopLoss': 'ambiguous',
    'hedge:three/one:pZ_cX:4:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:-:0:flight:StopLoss': 'external',
    'hedge:tp_sl/one:-:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:-:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:-:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/one:-:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:-:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:-:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:-:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:-:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/one:-:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:-:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/one:-:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:-:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:-:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:-:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:-:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:-:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:-:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:-:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:-:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:-:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:-:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:-:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:-:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:cX_cY:0:flight:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:cX_cY:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:cX_cY:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:cX_cY:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:cX_cY:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:cX_cY:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:cX_cY:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:cX_cY:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:cX_cY:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:cX_cY:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:cX_cY:2:flight:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:2:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:cX_cY:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:cX_cY:2:lead_in:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:2:lead_in:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:2:lead_out:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:2:lead_out:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:2:post_answer:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:2:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:2:pre_send:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:2:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:cX_cY:3:flight:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:3:flight:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:3:in_trail:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:3:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:3:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:3:lead_in:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:3:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:cX_cY:3:lead_out:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:3:post_answer:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:3:post_answer:TakeProfit': 'external',
    'hedge:tp_sl/one:cX_cY:3:pre_send:StopLoss': 'Y=0.02',
    'hedge:tp_sl/one:cX_cY:3:pre_send:TakeProfit': 'external',
    'hedge:tp_sl/one:dX:0:flight:StopLoss': 'external',
    'hedge:tp_sl/one:dX:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dX:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:dX:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/one:dX:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:dX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dX:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:dX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dX:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/one:dX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dX:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/one:dX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dX:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:dX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dX:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:2:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:2:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:2:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:2:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:2:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dX:2:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:0:flight:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/one:dY_cX:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dY_cX:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dY_cX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dY_cX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dY_cX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dY_cX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:2:flight:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:2:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:dY_cX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:2:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:2:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:2:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:2:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:2:post_answer:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:2:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:2:pre_send:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:2:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:3:flight:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:3:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:3:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:3:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:dY_cX:3:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:3:lead_in:TakeProfit': 'external',
    'hedge:tp_sl/one:dY_cX:3:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:3:lead_out:TakeProfit': 'external',
    'hedge:tp_sl/one:dY_cX:3:post_answer:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:3:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:dY_cX:3:pre_send:StopLoss': 'external',
    'hedge:tp_sl/one:dY_cX:3:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:mX:0:flight:StopLoss': 'external',
    'hedge:tp_sl/one:mX:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:mX:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:mX:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/one:mX:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/one:mX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:mX:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/one:mX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:mX:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/one:mX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:mX:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/one:mX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:mX:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/one:mX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/one:mX:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:2:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:2:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:2:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:2:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:2:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/one:mX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/one:mX:2:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:-:0:flight:StopLoss': 'external',
    'hedge:tp_sl/two:-:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:-:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:-:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/two:-:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:-:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:-:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:-:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:-:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/two:-:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:-:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/two:-:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:-:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:-:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:-:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:-:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:-:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:-:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:-:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:-:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:-:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:-:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:-:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:-:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:cX_cY:0:flight:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:cX_cY:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:cX_cY:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:cX_cY:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:cX_cY:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:cX_cY:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:cX_cY:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:cX_cY:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:cX_cY:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:cX_cY:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:cX_cY:2:flight:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:2:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:cX_cY:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:cX_cY:2:lead_in:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:2:lead_in:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:2:lead_out:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:2:lead_out:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:2:post_answer:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:2:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:2:pre_send:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:2:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:cX_cY:3:flight:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:3:flight:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:3:in_trail:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:3:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:3:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:3:lead_in:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:3:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:cX_cY:3:lead_out:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:3:post_answer:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:3:post_answer:TakeProfit': 'external',
    'hedge:tp_sl/two:cX_cY:3:pre_send:StopLoss': 'Y=0.02',
    'hedge:tp_sl/two:cX_cY:3:pre_send:TakeProfit': 'external',
    'hedge:tp_sl/two:dX:0:flight:StopLoss': 'external',
    'hedge:tp_sl/two:dX:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dX:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:dX:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/two:dX:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:dX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dX:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:dX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dX:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/two:dX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dX:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/two:dX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dX:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:dX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dX:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:2:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:2:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:2:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:2:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:2:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dX:2:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:0:flight:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/two:dY_cX:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dY_cX:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dY_cX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dY_cX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dY_cX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dY_cX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:2:flight:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:2:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:dY_cX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:2:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:2:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:2:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:2:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:2:post_answer:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:2:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:2:pre_send:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:2:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:3:flight:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:3:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:3:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:3:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:dY_cX:3:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:3:lead_in:TakeProfit': 'external',
    'hedge:tp_sl/two:dY_cX:3:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:3:lead_out:TakeProfit': 'external',
    'hedge:tp_sl/two:dY_cX:3:post_answer:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:3:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:dY_cX:3:pre_send:StopLoss': 'external',
    'hedge:tp_sl/two:dY_cX:3:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:mX:0:flight:StopLoss': 'external',
    'hedge:tp_sl/two:mX:0:flight:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:mX:0:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:mX:0:in_trail:TakeProfit': 'external',
    'hedge:tp_sl/two:mX:0:lead_in:StopLoss': 'external',
    'hedge:tp_sl/two:mX:0:lead_in:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:mX:0:lead_out:StopLoss': 'external',
    'hedge:tp_sl/two:mX:0:lead_out:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:mX:0:post_answer:StopLoss': 'external',
    'hedge:tp_sl/two:mX:0:post_answer:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:mX:0:pre_send:StopLoss': 'external',
    'hedge:tp_sl/two:mX:0:pre_send:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:mX:1:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:1:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:1:in_trail:StopLoss': 'external',
    'hedge:tp_sl/two:mX:1:in_trail:TakeProfit': 'X=0.02',
    'hedge:tp_sl/two:mX:1:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:1:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:1:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:1:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:1:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:1:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:1:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:1:pre_send:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:2:flight:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:2:flight:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:2:in_trail:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:2:in_trail:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:2:lead_in:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:2:lead_in:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:2:lead_out:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:2:lead_out:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:2:post_answer:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:2:post_answer:TakeProfit': 'X=0.04',
    'hedge:tp_sl/two:mX:2:pre_send:StopLoss': 'Y=0.04',
    'hedge:tp_sl/two:mX:2:pre_send:TakeProfit': 'X=0.04',
    'net:X:-:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:-:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:-:0:in_trail:StopLoss': 'external',
    'net:X:-:0:in_trail:TakeProfit': 'external',
    'net:X:-:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:-:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:-:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:-:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:-:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:-:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:-:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:-:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:cX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:0:in_trail:StopLoss': 'external',
    'net:X:cX:0:in_trail:TakeProfit': 'external',
    'net:X:cX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:cX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:cX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:cX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:cX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:1:flight:StopLoss': 'Trail-X=0.002',
    'net:X:cX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:cX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:1:lead_in:StopLoss': 'external',
    'net:X:cX:1:lead_in:TakeProfit': 'external',
    'net:X:cX:1:lead_out:StopLoss': 'external',
    'net:X:cX:1:lead_out:TakeProfit': 'external',
    'net:X:cX:1:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:cX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:cX:1:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:cX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:dX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:0:in_trail:StopLoss': 'external',
    'net:X:dX:0:in_trail:TakeProfit': 'external',
    'net:X:dX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:dX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:dX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:dX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:dX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:1:flight:StopLoss': 'external',
    'net:X:dX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:dX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:1:lead_in:StopLoss': 'external',
    'net:X:dX:1:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:1:lead_out:StopLoss': 'external',
    'net:X:dX:1:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:1:post_answer:StopLoss': 'external',
    'net:X:dX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:dX:1:pre_send:StopLoss': 'external',
    'net:X:dX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:fX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:0:in_trail:StopLoss': 'external',
    'net:X:fX:0:in_trail:TakeProfit': 'external',
    'net:X:fX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:fX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:fX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:fX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:fX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:1:flight:StopLoss': 'Trail-X=0.002',
    'net:X:fX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:fX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:1:lead_in:StopLoss': 'external',
    'net:X:fX:1:lead_in:TakeProfit': 'external',
    'net:X:fX:1:lead_out:StopLoss': 'external',
    'net:X:fX:1:lead_out:TakeProfit': 'external',
    'net:X:fX:1:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:fX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:fX:1:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:fX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:0:in_trail:StopLoss': 'external',
    'net:X:fX_mX:0:in_trail:TakeProfit': 'external',
    'net:X:fX_mX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:1:flight:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:1:lead_in:StopLoss': 'external',
    'net:X:fX_mX:1:lead_in:TakeProfit': 'external',
    'net:X:fX_mX:1:lead_out:StopLoss': 'external',
    'net:X:fX_mX:1:lead_out:TakeProfit': 'external',
    'net:X:fX_mX:1:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:1:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:2:flight:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:2:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:2:in_trail:StopLoss': 'external',
    'net:X:fX_mX:2:in_trail:TakeProfit': 'external',
    'net:X:fX_mX:2:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:2:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:2:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:2:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:2:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:2:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:fX_mX:2:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:fX_mX:2:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:mX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:0:in_trail:StopLoss': 'external',
    'net:X:mX:0:in_trail:TakeProfit': 'external',
    'net:X:mX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:mX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:mX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:mX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:mX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:1:flight:StopLoss': 'Trail-X=0.002',
    'net:X:mX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:mX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:1:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:mX:1:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:1:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:mX:1:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:1:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:mX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:mX:1:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:mX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:0:in_trail:StopLoss': 'external',
    'net:X:uX_nX:0:in_trail:TakeProfit': 'external',
    'net:X:uX_nX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:1:flight:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:1:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:1:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:1:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:1:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:1:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:1:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:2:flight:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:2:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:2:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:2:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:2:lead_in:StopLoss': 'external',
    'net:X:uX_nX:2:lead_in:TakeProfit': 'external',
    'net:X:uX_nX:2:lead_out:StopLoss': 'external',
    'net:X:uX_nX:2:lead_out:TakeProfit': 'external',
    'net:X:uX_nX:2:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:2:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:uX_nX:2:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:uX_nX:2:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:0:in_trail:StopLoss': 'external',
    'net:X:vX_mX:0:in_trail:TakeProfit': 'external',
    'net:X:vX_mX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:1:flight:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:1:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:1:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:1:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:1:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:1:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:1:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:2:flight:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:2:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:2:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:2:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:2:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:2:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:2:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:2:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:2:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:2:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:vX_mX:2:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:vX_mX:2:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:0:in_trail:StopLoss': 'external',
    'net:X:wX_mX:0:in_trail:TakeProfit': 'external',
    'net:X:wX_mX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:1:flight:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:1:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:1:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:1:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:1:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:1:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:1:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:1:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:1:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:1:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:2:flight:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:2:flight:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:2:in_trail:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:2:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:2:lead_in:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:2:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:2:lead_out:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:2:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:2:post_answer:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:2:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:X:wX_mX:2:pre_send:StopLoss': 'Trail-X=0.002',
    'net:X:wX_mX:2:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:-:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:-:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:-:0:in_trail:StopLoss': 'external',
    'net:XY:-:0:in_trail:TakeProfit': 'external',
    'net:XY:-:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:-:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:-:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:-:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:-:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:-:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:-:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:-:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:-:1:flight:StopLoss': 'ambiguous',
    'net:XY:-:1:flight:TakeProfit': 'ambiguous',
    'net:XY:-:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:-:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:-:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:-:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:-:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:cX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:cX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX:0:in_trail:StopLoss': 'external',
    'net:XY:cX:0:in_trail:TakeProfit': 'external',
    'net:XY:cX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:cX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:cX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:cX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:cX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX:1:flight:StopLoss': 'ambiguous',
    'net:XY:cX:1:flight:TakeProfit': 'ambiguous',
    'net:XY:cX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:cX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:cX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:cX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:2:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX:2:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX:2:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX:2:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:cX:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:cX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:cX_cY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX_cY:0:in_trail:StopLoss': 'external',
    'net:XY:cX_cY:0:in_trail:TakeProfit': 'external',
    'net:XY:cX_cY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:cX_cY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX_cY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:cX_cY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX_cY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:cX_cY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX_cY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:cX_cY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX_cY:1:flight:StopLoss': 'ambiguous',
    'net:XY:cX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:cX_cY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:cX_cY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:cX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:cX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:cX_cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:2:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX_cY:2:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX_cY:2:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX_cY:2:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX_cY:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:cX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:cX_cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cX_cY:3:flight:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX_cY:3:flight:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX_cY:3:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX_cY:3:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX_cY:3:lead_in:StopLoss': 'external',
    'net:XY:cX_cY:3:lead_in:TakeProfit': 'external',
    'net:XY:cX_cY:3:lead_out:StopLoss': 'external',
    'net:XY:cX_cY:3:lead_out:TakeProfit': 'external',
    'net:XY:cX_cY:3:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX_cY:3:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cX_cY:3:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:XY:cX_cY:3:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:XY:cY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:0:in_trail:StopLoss': 'external',
    'net:XY:cY:0:in_trail:TakeProfit': 'external',
    'net:XY:cY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:1:flight:StopLoss': 'ambiguous',
    'net:XY:cY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:cY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:2:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:2:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:2:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:cY:2:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:cY:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:cY:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:dX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX:0:in_trail:StopLoss': 'external',
    'net:XY:dX:0:in_trail:TakeProfit': 'external',
    'net:XY:dX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:dX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:dX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:dX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:dX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX:1:flight:StopLoss': 'ambiguous',
    'net:XY:dX:1:flight:TakeProfit': 'ambiguous',
    'net:XY:dX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:dX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:dX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:dX:2:flight:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:2:lead_in:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:2:lead_out:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:2:post_answer:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX:2:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:dX_cY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:0:in_trail:StopLoss': 'external',
    'net:XY:dX_cY:0:in_trail:TakeProfit': 'external',
    'net:XY:dX_cY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:dX_cY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:dX_cY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:dX_cY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:dX_cY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:1:flight:StopLoss': 'ambiguous',
    'net:XY:dX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:dX_cY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:dX_cY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:dX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:dX_cY:2:flight:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:2:lead_in:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:2:lead_out:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:2:post_answer:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:2:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:3:flight:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:3:in_trail:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dX_cY:3:lead_in:StopLoss': 'external',
    'net:XY:dX_cY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:3:lead_out:StopLoss': 'external',
    'net:XY:dX_cY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:dX_cY:3:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:XY:dX_cY:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:dX_cY:3:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:XY:dX_cY:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:dY_cX:0:in_trail:StopLoss': 'external',
    'net:XY:dY_cX:0:in_trail:TakeProfit': 'external',
    'net:XY:dY_cX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:dY_cX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:dY_cX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:dY_cX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:dY_cX:1:flight:StopLoss': 'ambiguous',
    'net:XY:dY_cX:1:flight:TakeProfit': 'ambiguous',
    'net:XY:dY_cX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:dY_cX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:dY_cX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:dY_cX:2:flight:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:2:lead_in:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:2:lead_out:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:2:post_answer:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:2:pre_send:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:3:flight:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:3:in_trail:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:dY_cX:3:lead_in:StopLoss': 'external',
    'net:XY:dY_cX:3:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:XY:dY_cX:3:lead_out:StopLoss': 'external',
    'net:XY:dY_cX:3:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:XY:dY_cX:3:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:dY_cX:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:dY_cX:3:pre_send:StopLoss': 'Trail-X=0.004',
    'net:XY:dY_cX:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:fX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:fX:0:in_trail:StopLoss': 'external',
    'net:XY:fX:0:in_trail:TakeProfit': 'external',
    'net:XY:fX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:fX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:fX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:fX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:fX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:fX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:fX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:fX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:fX:1:flight:StopLoss': 'ambiguous',
    'net:XY:fX:1:flight:TakeProfit': 'ambiguous',
    'net:XY:fX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:fX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:fX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:fX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:fX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:2:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:XY:fX:2:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:XY:fX:2:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:XY:fX:2:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:XY:fX:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:fX:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:fX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:fX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:0:in_trail:StopLoss': 'external',
    'net:XY:qX_cY:0:in_trail:TakeProfit': 'external',
    'net:XY:qX_cY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:1:flight:StopLoss': 'ambiguous',
    'net:XY:qX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:qX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:2:flight:StopLoss': 'ambiguous',
    'net:XY:qX_cY:2:flight:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:qX_cY:2:lead_in:StopLoss': 'ambiguous',
    'net:XY:qX_cY:2:lead_in:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:2:lead_out:StopLoss': 'ambiguous',
    'net:XY:qX_cY:2:lead_out:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:qX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:2:pre_send:StopLoss': 'ambiguous',
    'net:XY:qX_cY:2:pre_send:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:3:flight:StopLoss': 'ambiguous',
    'net:XY:qX_cY:3:flight:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:3:in_trail:StopLoss': 'ambiguous',
    'net:XY:qX_cY:3:in_trail:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:3:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:3:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:qX_cY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:qX_cY:3:post_answer:StopLoss': 'ambiguous',
    'net:XY:qX_cY:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:qX_cY:3:pre_send:StopLoss': 'ambiguous',
    'net:XY:qX_cY:3:pre_send:TakeProfit': 'ambiguous',
    'net:XY:rX_cY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:0:in_trail:StopLoss': 'external',
    'net:XY:rX_cY:0:in_trail:TakeProfit': 'external',
    'net:XY:rX_cY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:1:flight:StopLoss': 'ambiguous',
    'net:XY:rX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:rX_cY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:rX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:rX_cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:3:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:3:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:3:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:3:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:rX_cY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:rX_cY:3:post_answer:StopLoss': 'ambiguous',
    'net:XY:rX_cY:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:rX_cY:3:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:rX_cY:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:tX_cY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:tX_cY:0:in_trail:StopLoss': 'external',
    'net:XY:tX_cY:0:in_trail:TakeProfit': 'external',
    'net:XY:tX_cY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:tX_cY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:tX_cY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:tX_cY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:tX_cY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:tX_cY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:tX_cY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:tX_cY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:tX_cY:1:flight:StopLoss': 'ambiguous',
    'net:XY:tX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:tX_cY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:tX_cY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:tX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:tX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:tX_cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:2:lead_in:StopLoss': 'Trail-Y=0.004',
    'net:XY:tX_cY:2:lead_in:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tX_cY:2:lead_out:StopLoss': 'Trail-Y=0.004',
    'net:XY:tX_cY:2:lead_out:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tX_cY:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tX_cY:3:flight:StopLoss': 'Trail-Y=0.004',
    'net:XY:tX_cY:3:flight:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tX_cY:3:in_trail:StopLoss': 'Trail-Y=0.004',
    'net:XY:tX_cY:3:in_trail:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tX_cY:3:lead_in:StopLoss': 'external',
    'net:XY:tX_cY:3:lead_in:TakeProfit': 'external',
    'net:XY:tX_cY:3:lead_out:StopLoss': 'external',
    'net:XY:tX_cY:3:lead_out:TakeProfit': 'external',
    'net:XY:tX_cY:3:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:XY:tX_cY:3:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:XY:tX_cY:3:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:XY:tX_cY:3:pre_send:TakeProfit': 'Trail-Y=0.004',
    'net:XY:tY_cX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cX:0:in_trail:StopLoss': 'external',
    'net:XY:tY_cX:0:in_trail:TakeProfit': 'external',
    'net:XY:tY_cX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cX:1:flight:StopLoss': 'ambiguous',
    'net:XY:tY_cX:1:flight:TakeProfit': 'ambiguous',
    'net:XY:tY_cX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:tY_cX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:tY_cX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:2:lead_in:StopLoss': 'Trail-X=0.004',
    'net:XY:tY_cX:2:lead_in:TakeProfit': 'Trail-X=0.004',
    'net:XY:tY_cX:2:lead_out:StopLoss': 'Trail-X=0.004',
    'net:XY:tY_cX:2:lead_out:TakeProfit': 'Trail-X=0.004',
    'net:XY:tY_cX:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:tY_cX:3:flight:StopLoss': 'Trail-X=0.004',
    'net:XY:tY_cX:3:flight:TakeProfit': 'Trail-X=0.004',
    'net:XY:tY_cX:3:in_trail:StopLoss': 'Trail-X=0.004',
    'net:XY:tY_cX:3:in_trail:TakeProfit': 'Trail-X=0.004',
    'net:XY:tY_cX:3:lead_in:StopLoss': 'external',
    'net:XY:tY_cX:3:lead_in:TakeProfit': 'external',
    'net:XY:tY_cX:3:lead_out:StopLoss': 'external',
    'net:XY:tY_cX:3:lead_out:TakeProfit': 'external',
    'net:XY:tY_cX:3:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:tY_cX:3:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:tY_cX:3:pre_send:StopLoss': 'Trail-X=0.004',
    'net:XY:tY_cX:3:pre_send:TakeProfit': 'Trail-X=0.004',
    'net:XY:uX_nX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nX:0:in_trail:StopLoss': 'external',
    'net:XY:uX_nX:0:in_trail:TakeProfit': 'external',
    'net:XY:uX_nX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nX:1:flight:StopLoss': 'ambiguous',
    'net:XY:uX_nX:1:flight:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:uX_nX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:2:lead_in:StopLoss': 'ambiguous',
    'net:XY:uX_nX:2:lead_in:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:2:lead_out:StopLoss': 'ambiguous',
    'net:XY:uX_nX:2:lead_out:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:uX_nX:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nX:3:flight:StopLoss': 'ambiguous',
    'net:XY:uX_nX:3:flight:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:3:in_trail:StopLoss': 'ambiguous',
    'net:XY:uX_nX:3:in_trail:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:3:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:XY:uX_nX:3:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:XY:uX_nX:3:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:XY:uX_nX:3:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:XY:uX_nX:3:post_answer:StopLoss': 'ambiguous',
    'net:XY:uX_nX:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:uX_nX:3:pre_send:StopLoss': 'ambiguous',
    'net:XY:uX_nX:3:pre_send:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:0:in_trail:StopLoss': 'external',
    'net:XY:uX_nY:0:in_trail:TakeProfit': 'external',
    'net:XY:uX_nY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:1:flight:StopLoss': 'ambiguous',
    'net:XY:uX_nY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:uX_nY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:2:lead_in:StopLoss': 'ambiguous',
    'net:XY:uX_nY:2:lead_in:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:2:lead_out:StopLoss': 'ambiguous',
    'net:XY:uX_nY:2:lead_out:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:uX_nY:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:uX_nY:3:flight:StopLoss': 'ambiguous',
    'net:XY:uX_nY:3:flight:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:3:in_trail:StopLoss': 'ambiguous',
    'net:XY:uX_nY:3:in_trail:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:3:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:3:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:uX_nY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:uX_nY:3:post_answer:StopLoss': 'ambiguous',
    'net:XY:uX_nY:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:uX_nY:3:pre_send:StopLoss': 'ambiguous',
    'net:XY:uX_nY:3:pre_send:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:vX_mX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:vX_mX:0:in_trail:StopLoss': 'external',
    'net:XY:vX_mX:0:in_trail:TakeProfit': 'external',
    'net:XY:vX_mX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:vX_mX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:vX_mX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:vX_mX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:vX_mX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:vX_mX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:vX_mX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:vX_mX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:vX_mX:1:flight:StopLoss': 'ambiguous',
    'net:XY:vX_mX:1:flight:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:vX_mX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:vX_mX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:vX_mX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:2:flight:StopLoss': 'ambiguous',
    'net:XY:vX_mX:2:flight:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:2:lead_in:StopLoss': 'ambiguous',
    'net:XY:vX_mX:2:lead_in:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:2:lead_out:StopLoss': 'ambiguous',
    'net:XY:vX_mX:2:lead_out:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:vX_mX:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:vX_mX:3:flight:StopLoss': 'ambiguous',
    'net:XY:vX_mX:3:flight:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:3:in_trail:StopLoss': 'ambiguous',
    'net:XY:vX_mX:3:in_trail:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:3:lead_in:StopLoss': 'ambiguous',
    'net:XY:vX_mX:3:lead_in:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:3:lead_out:StopLoss': 'ambiguous',
    'net:XY:vX_mX:3:lead_out:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:3:post_answer:StopLoss': 'ambiguous',
    'net:XY:vX_mX:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:vX_mX:3:pre_send:StopLoss': 'ambiguous',
    'net:XY:vX_mX:3:pre_send:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XY:wX_mY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XY:wX_mY:0:in_trail:StopLoss': 'external',
    'net:XY:wX_mY:0:in_trail:TakeProfit': 'external',
    'net:XY:wX_mY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XY:wX_mY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XY:wX_mY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XY:wX_mY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XY:wX_mY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XY:wX_mY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XY:wX_mY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XY:wX_mY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XY:wX_mY:1:flight:StopLoss': 'ambiguous',
    'net:XY:wX_mY:1:flight:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XY:wX_mY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XY:wX_mY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:1:pre_send:StopLoss': 'ambiguous',
    'net:XY:wX_mY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:2:flight:StopLoss': 'ambiguous',
    'net:XY:wX_mY:2:flight:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:2:lead_in:StopLoss': 'ambiguous',
    'net:XY:wX_mY:2:lead_in:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:2:lead_out:StopLoss': 'ambiguous',
    'net:XY:wX_mY:2:lead_out:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:2:post_answer:StopLoss': 'ambiguous',
    'net:XY:wX_mY:2:post_answer:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XY:wX_mY:3:flight:StopLoss': 'ambiguous',
    'net:XY:wX_mY:3:flight:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:3:in_trail:StopLoss': 'ambiguous',
    'net:XY:wX_mY:3:in_trail:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:3:lead_in:StopLoss': 'ambiguous',
    'net:XY:wX_mY:3:lead_in:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:3:lead_out:StopLoss': 'ambiguous',
    'net:XY:wX_mY:3:lead_out:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:3:post_answer:StopLoss': 'ambiguous',
    'net:XY:wX_mY:3:post_answer:TakeProfit': 'ambiguous',
    'net:XY:wX_mY:3:pre_send:StopLoss': 'ambiguous',
    'net:XY:wX_mY:3:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:-:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XYZ:-:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:-:0:in_trail:StopLoss': 'external',
    'net:XYZ:-:0:in_trail:TakeProfit': 'external',
    'net:XYZ:-:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XYZ:-:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:-:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XYZ:-:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:-:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XYZ:-:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:-:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XYZ:-:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:-:1:flight:StopLoss': 'ambiguous',
    'net:XYZ:-:1:flight:TakeProfit': 'ambiguous',
    'net:XYZ:-:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XYZ:-:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:-:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:1:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:-:1:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:-:2:flight:StopLoss': 'ambiguous',
    'net:XYZ:-:2:flight:TakeProfit': 'ambiguous',
    'net:XYZ:-:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:-:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:-:2:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:-:2:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:cX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cX:0:in_trail:StopLoss': 'external',
    'net:XYZ:cX:0:in_trail:TakeProfit': 'external',
    'net:XYZ:cX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cX:1:flight:StopLoss': 'ambiguous',
    'net:XYZ:cX:1:flight:TakeProfit': 'ambiguous',
    'net:XYZ:cX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:1:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:cX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:cX:2:flight:StopLoss': 'ambiguous',
    'net:XYZ:cX:2:flight:TakeProfit': 'ambiguous',
    'net:XYZ:cX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cX:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:2:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:cX:2:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:cX:3:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:lead_in:StopLoss': 'Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:lead_in:TakeProfit': 'Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:lead_out:StopLoss': 'Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:lead_out:TakeProfit': 'Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:post_answer:StopLoss': 'ambiguous',
    'net:XYZ:cX:3:post_answer:TakeProfit': 'ambiguous',
    'net:XYZ:cX:3:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cX:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cZ:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cZ:0:in_trail:StopLoss': 'external',
    'net:XYZ:cZ:0:in_trail:TakeProfit': 'external',
    'net:XYZ:cZ:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cZ:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cZ:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cZ:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cZ:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cZ:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cZ:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cZ:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cZ:1:flight:StopLoss': 'ambiguous',
    'net:XYZ:cZ:1:flight:TakeProfit': 'ambiguous',
    'net:XYZ:cZ:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XYZ:cZ:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:cZ:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:1:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:cZ:1:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:cZ:2:flight:StopLoss': 'ambiguous',
    'net:XYZ:cZ:2:flight:TakeProfit': 'ambiguous',
    'net:XYZ:cZ:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:2:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:cZ:2:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:cZ:3:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:3:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:3:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:3:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:3:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:3:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:cZ:3:post_answer:StopLoss': 'ambiguous',
    'net:XYZ:cZ:3:post_answer:TakeProfit': 'ambiguous',
    'net:XYZ:cZ:3:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:cZ:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XYZ:dX:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:dX:0:in_trail:StopLoss': 'external',
    'net:XYZ:dX:0:in_trail:TakeProfit': 'external',
    'net:XYZ:dX:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XYZ:dX:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:dX:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XYZ:dX:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:dX:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XYZ:dX:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:dX:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XYZ:dX:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:dX:1:flight:StopLoss': 'ambiguous',
    'net:XYZ:dX:1:flight:TakeProfit': 'ambiguous',
    'net:XYZ:dX:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XYZ:dX:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:dX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:1:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:dX:1:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:dX:2:flight:StopLoss': 'ambiguous',
    'net:XYZ:dX:2:flight:TakeProfit': 'ambiguous',
    'net:XYZ:dX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:dX:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:2:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:dX:2:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:dX:3:flight:StopLoss': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:dX:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:3:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:3:lead_in:StopLoss': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:dX:3:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:3:lead_out:StopLoss': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:dX:3:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:3:post_answer:StopLoss': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:dX:3:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:dX:3:pre_send:StopLoss': 'Trail-Y=0.002 Trail-Z=0.004',
    'net:XYZ:dX:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:in_trail:StopLoss': 'external',
    'net:XYZ:mX_cZ:0:in_trail:TakeProfit': 'external',
    'net:XYZ:mX_cZ:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:1:flight:StopLoss': 'ambiguous',
    'net:XYZ:mX_cZ:1:flight:TakeProfit': 'ambiguous',
    'net:XYZ:mX_cZ:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:mX_cZ:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:1:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:mX_cZ:1:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:mX_cZ:2:flight:StopLoss': 'ambiguous',
    'net:XYZ:mX_cZ:2:flight:TakeProfit': 'ambiguous',
    'net:XYZ:mX_cZ:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:2:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:mX_cZ:2:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:mX_cZ:3:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:4:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:4:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:4:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:4:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:4:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:4:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:4:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:4:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:mX_cZ:4:post_answer:StopLoss': 'ambiguous',
    'net:XYZ:mX_cZ:4:post_answer:TakeProfit': 'ambiguous',
    'net:XYZ:mX_cZ:4:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:mX_cZ:4:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:0:flight:StopLoss': 'Trail-X=0.002',
    'net:XYZ:tY:0:flight:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:tY:0:in_trail:StopLoss': 'external',
    'net:XYZ:tY:0:in_trail:TakeProfit': 'external',
    'net:XYZ:tY:0:lead_in:StopLoss': 'Trail-X=0.002',
    'net:XYZ:tY:0:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:tY:0:lead_out:StopLoss': 'Trail-X=0.002',
    'net:XYZ:tY:0:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:tY:0:post_answer:StopLoss': 'Trail-X=0.002',
    'net:XYZ:tY:0:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:tY:0:pre_send:StopLoss': 'Trail-X=0.002',
    'net:XYZ:tY:0:pre_send:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:tY:1:flight:StopLoss': 'ambiguous',
    'net:XYZ:tY:1:flight:TakeProfit': 'ambiguous',
    'net:XYZ:tY:1:in_trail:StopLoss': 'Trail-X=0.002',
    'net:XYZ:tY:1:in_trail:TakeProfit': 'Trail-X=0.002',
    'net:XYZ:tY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:1:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:tY:1:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:tY:2:flight:StopLoss': 'ambiguous',
    'net:XYZ:tY:2:flight:TakeProfit': 'ambiguous',
    'net:XYZ:tY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:XYZ:tY:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:2:pre_send:StopLoss': 'ambiguous',
    'net:XYZ:tY:2:pre_send:TakeProfit': 'ambiguous',
    'net:XYZ:tY:3:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:3:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:3:lead_in:StopLoss': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:tY:3:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:tY:3:lead_out:StopLoss': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:tY:3:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Z=0.004',
    'net:XYZ:tY:3:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:3:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:3:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:XYZ:tY:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002',
    'net:YX:-:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:-:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:-:0:in_trail:StopLoss': 'external',
    'net:YX:-:0:in_trail:TakeProfit': 'external',
    'net:YX:-:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:-:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:-:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:-:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:-:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:-:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:-:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:-:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:-:1:flight:StopLoss': 'ambiguous',
    'net:YX:-:1:flight:TakeProfit': 'ambiguous',
    'net:YX:-:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:-:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:-:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:-:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:-:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:cX:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:0:in_trail:StopLoss': 'external',
    'net:YX:cX:0:in_trail:TakeProfit': 'external',
    'net:YX:cX:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:1:flight:StopLoss': 'ambiguous',
    'net:YX:cX:1:flight:TakeProfit': 'ambiguous',
    'net:YX:cX:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:cX:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:cX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:2:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:2:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:2:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX:2:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:cX:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:cX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:in_trail:StopLoss': 'external',
    'net:YX:cX_cY:0:in_trail:TakeProfit': 'external',
    'net:YX:cX_cY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:1:flight:StopLoss': 'ambiguous',
    'net:YX:cX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:cX_cY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:cX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:cX_cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:2:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:2:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:2:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:2:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:cX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:cX_cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cX_cY:3:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:3:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:3:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:3:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:3:lead_in:StopLoss': 'external',
    'net:YX:cX_cY:3:lead_in:TakeProfit': 'external',
    'net:YX:cX_cY:3:lead_out:StopLoss': 'external',
    'net:YX:cX_cY:3:lead_out:TakeProfit': 'external',
    'net:YX:cX_cY:3:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:3:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cX_cY:3:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:cX_cY:3:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:cY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cY:0:in_trail:StopLoss': 'external',
    'net:YX:cY:0:in_trail:TakeProfit': 'external',
    'net:YX:cY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:cY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:cY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:cY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:cY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cY:1:flight:StopLoss': 'ambiguous',
    'net:YX:cY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:cY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:cY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:2:lead_in:StopLoss': 'Trail-X=0.002',
    'net:YX:cY:2:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:YX:cY:2:lead_out:StopLoss': 'Trail-X=0.002',
    'net:YX:cY:2:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:YX:cY:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:cY:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX:0:in_trail:StopLoss': 'external',
    'net:YX:dX:0:in_trail:TakeProfit': 'external',
    'net:YX:dX:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX:1:flight:StopLoss': 'ambiguous',
    'net:YX:dX:1:flight:TakeProfit': 'ambiguous',
    'net:YX:dX:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:dX:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:dX:2:flight:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:2:lead_in:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:2:lead_out:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:2:post_answer:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX:2:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:in_trail:StopLoss': 'external',
    'net:YX:dX_cY:0:in_trail:TakeProfit': 'external',
    'net:YX:dX_cY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX_cY:1:flight:StopLoss': 'ambiguous',
    'net:YX:dX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:dX_cY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:dX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:dX_cY:2:flight:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:2:lead_in:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:2:lead_out:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:2:post_answer:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:2:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:3:flight:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:3:in_trail:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dX_cY:3:lead_in:StopLoss': 'external',
    'net:YX:dX_cY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:YX:dX_cY:3:lead_out:StopLoss': 'external',
    'net:YX:dX_cY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:YX:dX_cY:3:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:dX_cY:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:dX_cY:3:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:YX:dX_cY:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:in_trail:StopLoss': 'external',
    'net:YX:dY_cX:0:in_trail:TakeProfit': 'external',
    'net:YX:dY_cX:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:dY_cX:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:1:flight:StopLoss': 'ambiguous',
    'net:YX:dY_cX:1:flight:TakeProfit': 'ambiguous',
    'net:YX:dY_cX:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:dY_cX:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:dY_cX:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:dY_cX:2:flight:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:2:lead_in:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:2:lead_out:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:2:post_answer:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:2:pre_send:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:3:flight:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:3:in_trail:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:dY_cX:3:lead_in:StopLoss': 'external',
    'net:YX:dY_cX:3:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:3:lead_out:StopLoss': 'external',
    'net:YX:dY_cX:3:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:dY_cX:3:post_answer:StopLoss': 'Trail-X=0.002',
    'net:YX:dY_cX:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:dY_cX:3:pre_send:StopLoss': 'Trail-X=0.004',
    'net:YX:dY_cX:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:0:in_trail:StopLoss': 'external',
    'net:YX:fX:0:in_trail:TakeProfit': 'external',
    'net:YX:fX:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:1:flight:StopLoss': 'ambiguous',
    'net:YX:fX:1:flight:TakeProfit': 'ambiguous',
    'net:YX:fX:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:fX:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:fX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:2:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:2:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:2:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:fX:2:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:fX:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:fX:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:fX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:fX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:in_trail:StopLoss': 'external',
    'net:YX:qX_cY:0:in_trail:TakeProfit': 'external',
    'net:YX:qX_cY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:qX_cY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:qX_cY:1:flight:StopLoss': 'ambiguous',
    'net:YX:qX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:qX_cY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:qX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:qX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:2:flight:StopLoss': 'ambiguous',
    'net:YX:qX_cY:2:flight:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:qX_cY:2:lead_in:StopLoss': 'ambiguous',
    'net:YX:qX_cY:2:lead_in:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:2:lead_out:StopLoss': 'ambiguous',
    'net:YX:qX_cY:2:lead_out:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:qX_cY:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:2:pre_send:StopLoss': 'ambiguous',
    'net:YX:qX_cY:2:pre_send:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:3:flight:StopLoss': 'ambiguous',
    'net:YX:qX_cY:3:flight:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:3:in_trail:StopLoss': 'ambiguous',
    'net:YX:qX_cY:3:in_trail:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:3:lead_in:StopLoss': 'Trail-X=0.002',
    'net:YX:qX_cY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:YX:qX_cY:3:lead_out:StopLoss': 'Trail-X=0.002',
    'net:YX:qX_cY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:YX:qX_cY:3:post_answer:StopLoss': 'ambiguous',
    'net:YX:qX_cY:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:qX_cY:3:pre_send:StopLoss': 'ambiguous',
    'net:YX:qX_cY:3:pre_send:TakeProfit': 'ambiguous',
    'net:YX:rX_cY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:in_trail:StopLoss': 'external',
    'net:YX:rX_cY:0:in_trail:TakeProfit': 'external',
    'net:YX:rX_cY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:rX_cY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:rX_cY:1:flight:StopLoss': 'ambiguous',
    'net:YX:rX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:rX_cY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:rX_cY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:rX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:rX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:rX_cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:3:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:3:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:3:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:3:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:3:lead_in:StopLoss': 'Trail-X=0.002',
    'net:YX:rX_cY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:YX:rX_cY:3:lead_out:StopLoss': 'Trail-X=0.002',
    'net:YX:rX_cY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:YX:rX_cY:3:post_answer:StopLoss': 'ambiguous',
    'net:YX:rX_cY:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:rX_cY:3:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:rX_cY:3:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:in_trail:StopLoss': 'external',
    'net:YX:tX_cY:0:in_trail:TakeProfit': 'external',
    'net:YX:tX_cY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cY:1:flight:StopLoss': 'ambiguous',
    'net:YX:tX_cY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:tX_cY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:tX_cY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:tX_cY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:2:lead_in:StopLoss': 'Trail-Y=0.004',
    'net:YX:tX_cY:2:lead_in:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tX_cY:2:lead_out:StopLoss': 'Trail-Y=0.004',
    'net:YX:tX_cY:2:lead_out:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tX_cY:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tX_cY:3:flight:StopLoss': 'Trail-Y=0.004',
    'net:YX:tX_cY:3:flight:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tX_cY:3:in_trail:StopLoss': 'Trail-Y=0.004',
    'net:YX:tX_cY:3:in_trail:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tX_cY:3:lead_in:StopLoss': 'external',
    'net:YX:tX_cY:3:lead_in:TakeProfit': 'external',
    'net:YX:tX_cY:3:lead_out:StopLoss': 'external',
    'net:YX:tX_cY:3:lead_out:TakeProfit': 'external',
    'net:YX:tX_cY:3:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:tX_cY:3:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tX_cY:3:pre_send:StopLoss': 'Trail-Y=0.004',
    'net:YX:tX_cY:3:pre_send:TakeProfit': 'Trail-Y=0.004',
    'net:YX:tY_cX:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:in_trail:StopLoss': 'external',
    'net:YX:tY_cX:0:in_trail:TakeProfit': 'external',
    'net:YX:tY_cX:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:tY_cX:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tY_cX:1:flight:StopLoss': 'ambiguous',
    'net:YX:tY_cX:1:flight:TakeProfit': 'ambiguous',
    'net:YX:tY_cX:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:tY_cX:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:tY_cX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:tY_cX:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:tY_cX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:2:lead_in:StopLoss': 'Trail-X=0.004',
    'net:YX:tY_cX:2:lead_in:TakeProfit': 'Trail-X=0.004',
    'net:YX:tY_cX:2:lead_out:StopLoss': 'Trail-X=0.004',
    'net:YX:tY_cX:2:lead_out:TakeProfit': 'Trail-X=0.004',
    'net:YX:tY_cX:2:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:2:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:tY_cX:3:flight:StopLoss': 'Trail-X=0.004',
    'net:YX:tY_cX:3:flight:TakeProfit': 'Trail-X=0.004',
    'net:YX:tY_cX:3:in_trail:StopLoss': 'Trail-X=0.004',
    'net:YX:tY_cX:3:in_trail:TakeProfit': 'Trail-X=0.004',
    'net:YX:tY_cX:3:lead_in:StopLoss': 'external',
    'net:YX:tY_cX:3:lead_in:TakeProfit': 'external',
    'net:YX:tY_cX:3:lead_out:StopLoss': 'external',
    'net:YX:tY_cX:3:lead_out:TakeProfit': 'external',
    'net:YX:tY_cX:3:post_answer:StopLoss': 'Trail-X=0.002',
    'net:YX:tY_cX:3:post_answer:TakeProfit': 'Trail-X=0.002',
    'net:YX:tY_cX:3:pre_send:StopLoss': 'Trail-X=0.004',
    'net:YX:tY_cX:3:pre_send:TakeProfit': 'Trail-X=0.004',
    'net:YX:uX_nX:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:in_trail:StopLoss': 'external',
    'net:YX:uX_nX:0:in_trail:TakeProfit': 'external',
    'net:YX:uX_nX:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:1:flight:StopLoss': 'ambiguous',
    'net:YX:uX_nX:1:flight:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:uX_nX:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:2:lead_in:StopLoss': 'ambiguous',
    'net:YX:uX_nX:2:lead_in:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:2:lead_out:StopLoss': 'ambiguous',
    'net:YX:uX_nX:2:lead_out:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:uX_nX:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nX:3:flight:StopLoss': 'ambiguous',
    'net:YX:uX_nX:3:flight:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:3:in_trail:StopLoss': 'ambiguous',
    'net:YX:uX_nX:3:in_trail:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:3:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:3:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:3:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nX:3:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nX:3:post_answer:StopLoss': 'ambiguous',
    'net:YX:uX_nX:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:uX_nX:3:pre_send:StopLoss': 'ambiguous',
    'net:YX:uX_nX:3:pre_send:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:in_trail:StopLoss': 'external',
    'net:YX:uX_nY:0:in_trail:TakeProfit': 'external',
    'net:YX:uX_nY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nY:1:flight:StopLoss': 'ambiguous',
    'net:YX:uX_nY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:uX_nY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:uX_nY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:uX_nY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:2:flight:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:2:flight:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:2:lead_in:StopLoss': 'ambiguous',
    'net:YX:uX_nY:2:lead_in:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:2:lead_out:StopLoss': 'ambiguous',
    'net:YX:uX_nY:2:lead_out:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:uX_nY:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:uX_nY:3:flight:StopLoss': 'ambiguous',
    'net:YX:uX_nY:3:flight:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:3:in_trail:StopLoss': 'ambiguous',
    'net:YX:uX_nY:3:in_trail:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:3:lead_in:StopLoss': 'Trail-X=0.002',
    'net:YX:uX_nY:3:lead_in:TakeProfit': 'Trail-X=0.002',
    'net:YX:uX_nY:3:lead_out:StopLoss': 'Trail-X=0.002',
    'net:YX:uX_nY:3:lead_out:TakeProfit': 'Trail-X=0.002',
    'net:YX:uX_nY:3:post_answer:StopLoss': 'ambiguous',
    'net:YX:uX_nY:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:uX_nY:3:pre_send:StopLoss': 'ambiguous',
    'net:YX:uX_nY:3:pre_send:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:in_trail:StopLoss': 'external',
    'net:YX:vX_mX:0:in_trail:TakeProfit': 'external',
    'net:YX:vX_mX:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:vX_mX:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:vX_mX:1:flight:StopLoss': 'ambiguous',
    'net:YX:vX_mX:1:flight:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:vX_mX:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:vX_mX:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:vX_mX:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:2:flight:StopLoss': 'ambiguous',
    'net:YX:vX_mX:2:flight:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:2:lead_in:StopLoss': 'ambiguous',
    'net:YX:vX_mX:2:lead_in:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:2:lead_out:StopLoss': 'ambiguous',
    'net:YX:vX_mX:2:lead_out:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:vX_mX:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:vX_mX:3:flight:StopLoss': 'ambiguous',
    'net:YX:vX_mX:3:flight:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:3:in_trail:StopLoss': 'ambiguous',
    'net:YX:vX_mX:3:in_trail:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:3:lead_in:StopLoss': 'ambiguous',
    'net:YX:vX_mX:3:lead_in:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:3:lead_out:StopLoss': 'ambiguous',
    'net:YX:vX_mX:3:lead_out:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:3:post_answer:StopLoss': 'ambiguous',
    'net:YX:vX_mX:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:vX_mX:3:pre_send:StopLoss': 'ambiguous',
    'net:YX:vX_mX:3:pre_send:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:0:flight:StopLoss': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:flight:TakeProfit': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:in_trail:StopLoss': 'external',
    'net:YX:wX_mY:0:in_trail:TakeProfit': 'external',
    'net:YX:wX_mY:0:lead_in:StopLoss': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:lead_in:TakeProfit': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:lead_out:StopLoss': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:lead_out:TakeProfit': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:post_answer:StopLoss': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:post_answer:TakeProfit': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:pre_send:StopLoss': 'Trail-Y=0.002',
    'net:YX:wX_mY:0:pre_send:TakeProfit': 'Trail-Y=0.002',
    'net:YX:wX_mY:1:flight:StopLoss': 'ambiguous',
    'net:YX:wX_mY:1:flight:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:1:in_trail:StopLoss': 'Trail-Y=0.002',
    'net:YX:wX_mY:1:in_trail:TakeProfit': 'Trail-Y=0.002',
    'net:YX:wX_mY:1:lead_in:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:1:lead_in:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:1:lead_out:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:1:lead_out:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:1:post_answer:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:1:post_answer:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:1:pre_send:StopLoss': 'ambiguous',
    'net:YX:wX_mY:1:pre_send:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:2:flight:StopLoss': 'ambiguous',
    'net:YX:wX_mY:2:flight:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:2:in_trail:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:2:in_trail:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:2:lead_in:StopLoss': 'ambiguous',
    'net:YX:wX_mY:2:lead_in:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:2:lead_out:StopLoss': 'ambiguous',
    'net:YX:wX_mY:2:lead_out:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:2:post_answer:StopLoss': 'ambiguous',
    'net:YX:wX_mY:2:post_answer:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:2:pre_send:StopLoss': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:2:pre_send:TakeProfit': 'Trail-X=0.002 Trail-Y=0.002',
    'net:YX:wX_mY:3:flight:StopLoss': 'ambiguous',
    'net:YX:wX_mY:3:flight:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:3:in_trail:StopLoss': 'ambiguous',
    'net:YX:wX_mY:3:in_trail:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:3:lead_in:StopLoss': 'ambiguous',
    'net:YX:wX_mY:3:lead_in:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:3:lead_out:StopLoss': 'ambiguous',
    'net:YX:wX_mY:3:lead_out:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:3:post_answer:StopLoss': 'ambiguous',
    'net:YX:wX_mY:3:post_answer:TakeProfit': 'ambiguous',
    'net:YX:wX_mY:3:pre_send:StopLoss': 'ambiguous',
    'net:YX:wX_mY:3:pre_send:TakeProfit': 'ambiguous',
}

#: The cells of the in-band grid whose execution lies within the venue clock
#: bound of a membership boundary of the write they are placed around (a
#: row's writing, a write changing whether an exit declares the fired field,
#: a release; :func:`~pynecore_bybit.events._stop_reading`): the committed
#: plugin's booking with the fire delivered right before that write's step
#: and right after it.
__test_helper_BAND_SIDES = {
    'hedge:both/one:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:-:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:-:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/one:cX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:cX_cY:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:cX_cY:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/one:cX_cY:2:lead_in:StopLoss': ('ambiguous', 'Y=0.02'),
    'hedge:both/one:cX_cY:2:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/one:cX_cY:2:lead_out:StopLoss': ('ambiguous', 'Y=0.02'),
    'hedge:both/one:cX_cY:2:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/one:cX_cY:3:lead_in:StopLoss': ('Y=0.02', 'external'),
    'hedge:both/one:cX_cY:3:lead_in:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both/one:cX_cY:3:lead_out:StopLoss': ('Y=0.02', 'external'),
    'hedge:both/one:cX_cY:3:lead_out:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both/one:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:dX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:dX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/one:dX:2:flight:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX:2:lead_in:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX:2:post_answer:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX:2:pre_send:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX_sX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:dX_sX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:dX_sX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:dX_sX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/one:dX_sX:2:flight:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX_sX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX_sX:2:lead_in:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX_sX:2:post_answer:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX_sX:2:pre_send:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/one:dX_sX:3:flight:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/one:dX_sX:3:in_trail:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/one:dX_sX:3:lead_in:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/one:dX_sX:3:post_answer:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/one:dX_sX:3:pre_send:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/one:dY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:dY_cX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:dY_cX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/one:dY_cX:2:flight:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/one:dY_cX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/one:dY_cX:2:lead_in:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/one:dY_cX:2:post_answer:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/one:dY_cX:2:pre_send:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/one:dY_cX:3:lead_in:StopLoss': ('X=0.02', 'external'),
    'hedge:both/one:dY_cX:3:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/one:dY_cX:3:lead_out:StopLoss': ('X=0.02', 'external'),
    'hedge:both/one:dY_cX:3:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/one:mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:mX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:mX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/one:vX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:vX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:vX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:vX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/one:vX_mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/one:vX_mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/one:vX_mX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/one:vX_mX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/two:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/two:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/two:-:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/two:-:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/two:cX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/two:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/two:cX_cY:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/two:cX_cY:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/two:cX_cY:2:lead_in:StopLoss': ('ambiguous', 'Y=0.02'),
    'hedge:both/two:cX_cY:2:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/two:cX_cY:2:lead_out:StopLoss': ('ambiguous', 'Y=0.02'),
    'hedge:both/two:cX_cY:2:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/two:cX_cY:3:lead_in:StopLoss': ('Y=0.02', 'external'),
    'hedge:both/two:cX_cY:3:lead_in:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both/two:cX_cY:3:lead_out:StopLoss': ('Y=0.02', 'external'),
    'hedge:both/two:cX_cY:3:lead_out:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both/two:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/two:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/two:dX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/two:dX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/two:dX:2:flight:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX:2:lead_in:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX:2:post_answer:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX:2:pre_send:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX_sX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/two:dX_sX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/two:dX_sX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/two:dX_sX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/two:dX_sX:2:flight:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX_sX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX_sX:2:lead_in:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX_sX:2:post_answer:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX_sX:2:pre_send:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04'),
    'hedge:both/two:dX_sX:3:flight:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/two:dX_sX:3:in_trail:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/two:dX_sX:3:lead_in:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/two:dX_sX:3:post_answer:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/two:dX_sX:3:pre_send:StopLoss': ('Y=0.04', 'X=0.02 Y=0.02'),
    'hedge:both/two:dY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/two:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/two:dY_cX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/two:dY_cX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both/two:dY_cX:2:flight:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/two:dY_cX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/two:dY_cX:2:lead_in:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/two:dY_cX:2:post_answer:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/two:dY_cX:2:pre_send:StopLoss': ('X=0.02 Y=0.02', 'X=0.04'),
    'hedge:both/two:dY_cX:3:lead_in:StopLoss': ('X=0.02', 'external'),
    'hedge:both/two:dY_cX:3:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/two:dY_cX:3:lead_out:StopLoss': ('X=0.02', 'external'),
    'hedge:both/two:dY_cX:3:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both/two:mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both/two:mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both/two:mX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:both/two:mX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/one:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/one:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/one:-:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/one:-:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/one:cX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/one:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/one:cX_cY:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/one:cX_cY:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/one:cX_cY:2:lead_in:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/one:cX_cY:2:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/one:cX_cY:2:lead_out:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/one:cX_cY:2:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/one:cX_cY:3:lead_in:StopLoss': ('external', 'external'),
    'hedge:both_tp/one:cX_cY:3:lead_in:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both_tp/one:cX_cY:3:lead_out:StopLoss': ('external', 'external'),
    'hedge:both_tp/one:cX_cY:3:lead_out:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both_tp/one:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/one:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/one:dX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/one:dX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/one:dX:2:flight:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX:2:in_trail:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX:2:lead_in:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX:2:post_answer:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX:2:pre_send:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX_sX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/one:dX_sX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/one:dX_sX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/one:dX_sX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/one:dX_sX:2:flight:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX_sX:2:in_trail:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX_sX:2:lead_in:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX_sX:2:post_answer:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX_sX:2:pre_send:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/one:dX_sX:3:flight:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/one:dX_sX:3:in_trail:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/one:dX_sX:3:lead_in:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/one:dX_sX:3:post_answer:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/one:dX_sX:3:pre_send:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/one:dY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/one:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/one:dY_cX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/one:dY_cX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/one:dY_cX:3:lead_in:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/one:dY_cX:3:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/one:dY_cX:3:lead_out:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/one:dY_cX:3:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/one:mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/one:mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/one:mX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/one:mX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/two:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/two:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/two:-:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/two:-:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/two:cX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/two:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/two:cX_cY:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/two:cX_cY:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/two:cX_cY:2:lead_in:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/two:cX_cY:2:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/two:cX_cY:2:lead_out:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/two:cX_cY:2:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/two:cX_cY:3:lead_in:StopLoss': ('external', 'external'),
    'hedge:both_tp/two:cX_cY:3:lead_in:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both_tp/two:cX_cY:3:lead_out:StopLoss': ('external', 'external'),
    'hedge:both_tp/two:cX_cY:3:lead_out:TakeProfit': ('Y=0.02', 'external'),
    'hedge:both_tp/two:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/two:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/two:dX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/two:dX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/two:dX:2:flight:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX:2:in_trail:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX:2:lead_in:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX:2:post_answer:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX:2:pre_send:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX_sX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/two:dX_sX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/two:dX_sX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/two:dX_sX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/two:dX_sX:2:flight:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX_sX:2:in_trail:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX_sX:2:lead_in:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX_sX:2:post_answer:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX_sX:2:pre_send:StopLoss': ('X=0.04', 'external'),
    'hedge:both_tp/two:dX_sX:3:flight:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/two:dX_sX:3:in_trail:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/two:dX_sX:3:lead_in:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/two:dX_sX:3:post_answer:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/two:dX_sX:3:pre_send:StopLoss': ('external', 'X=0.04'),
    'hedge:both_tp/two:dY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/two:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/two:dY_cX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/two:dY_cX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:both_tp/two:dY_cX:3:lead_in:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/two:dY_cX:3:lead_in:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/two:dY_cX:3:lead_out:StopLoss': ('X=0.02', 'external'),
    'hedge:both_tp/two:dY_cX:3:lead_out:TakeProfit': ('ambiguous', 'Y=0.02'),
    'hedge:both_tp/two:mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:both_tp/two:mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:both_tp/two:mX:1:in_trail:StopLoss': ('X=0.02', 'X=0.02'),
    'hedge:both_tp/two:mX:1:in_trail:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:three/one:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:three/one:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:three/one:-:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:three/one:-:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:three/one:-:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'ambiguous'),
    'hedge:three/one:-:2:in_trail:TakeProfit': ('X=0.04', 'ambiguous'),
    'hedge:three/one:cZ:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:three/one:cZ:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:three/one:cZ:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:three/one:cZ:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:three/one:cZ:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'ambiguous'),
    'hedge:three/one:cZ:2:in_trail:TakeProfit': ('X=0.04', 'ambiguous'),
    'hedge:three/one:cZ:3:lead_in:StopLoss': ('ambiguous', 'X=0.02 Y=0.02'),
    'hedge:three/one:cZ:3:lead_in:TakeProfit': ('X=0.02 Z=0.02', 'X=0.04'),
    'hedge:three/one:cZ:3:lead_out:StopLoss': ('ambiguous', 'X=0.02 Y=0.02'),
    'hedge:three/one:cZ:3:lead_out:TakeProfit': ('X=0.02 Z=0.02', 'X=0.04'),
    'hedge:three/one:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:three/one:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:three/one:dX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:three/one:dX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:three/one:dX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'ambiguous'),
    'hedge:three/one:dX:2:in_trail:TakeProfit': ('X=0.04', 'ambiguous'),
    'hedge:three/one:dX:3:flight:StopLoss': ('X=0.02 Y=0.02 Z=0.02', 'Y=0.02 Z=0.04'),
    'hedge:three/one:dX:3:in_trail:StopLoss': ('X=0.02 Y=0.02 Z=0.02', 'Y=0.02 Z=0.04'),
    'hedge:three/one:dX:3:lead_in:StopLoss': ('X=0.02 Y=0.02 Z=0.02', 'Y=0.02 Z=0.04'),
    'hedge:three/one:dX:3:post_answer:StopLoss': ('X=0.02 Y=0.02 Z=0.02', 'Y=0.02 Z=0.04'),
    'hedge:three/one:dX:3:pre_send:StopLoss': ('X=0.02 Y=0.02 Z=0.02', 'Y=0.02 Z=0.04'),
    'hedge:three/one:pZ:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:three/one:pZ:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:three/one:pZ:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:three/one:pZ:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:three/one:pZ:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'ambiguous'),
    'hedge:three/one:pZ:2:in_trail:TakeProfit': ('X=0.04', 'ambiguous'),
    'hedge:three/one:pZ:3:flight:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ:3:in_trail:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ:3:lead_in:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ:3:post_answer:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ:3:pre_send:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:three/one:pZ_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:three/one:pZ_cX:1:in_trail:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:three/one:pZ_cX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:three/one:pZ_cX:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'ambiguous'),
    'hedge:three/one:pZ_cX:2:in_trail:TakeProfit': ('X=0.04', 'ambiguous'),
    'hedge:three/one:pZ_cX:3:flight:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ_cX:3:in_trail:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ_cX:3:lead_in:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ_cX:3:post_answer:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ_cX:3:pre_send:TakeProfit': ('X=0.02 Z=0.04', 'X=0.06'),
    'hedge:three/one:pZ_cX:4:lead_in:StopLoss': ('ambiguous', 'Y=0.02 Z=0.02'),
    'hedge:three/one:pZ_cX:4:lead_in:TakeProfit': ('X=0.04', 'external'),
    'hedge:three/one:pZ_cX:4:lead_out:StopLoss': ('ambiguous', 'Y=0.02 Z=0.02'),
    'hedge:three/one:pZ_cX:4:lead_out:TakeProfit': ('X=0.04', 'external'),
    'hedge:tp_sl/one:-:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/one:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/one:-:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/one:-:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/one:cX_cY:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/one:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/one:cX_cY:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/one:cX_cY:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/one:cX_cY:2:lead_in:StopLoss': ('Y=0.02', 'Y=0.02'),
    'hedge:tp_sl/one:cX_cY:2:lead_in:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/one:cX_cY:2:lead_out:StopLoss': ('Y=0.02', 'Y=0.02'),
    'hedge:tp_sl/one:cX_cY:2:lead_out:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/one:cX_cY:3:lead_in:StopLoss': ('Y=0.02', 'external'),
    'hedge:tp_sl/one:cX_cY:3:lead_in:TakeProfit': ('external', 'external'),
    'hedge:tp_sl/one:cX_cY:3:lead_out:StopLoss': ('Y=0.02', 'external'),
    'hedge:tp_sl/one:cX_cY:3:lead_out:TakeProfit': ('external', 'external'),
    'hedge:tp_sl/one:dX:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/one:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/one:dX:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/one:dX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/one:dY_cX:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/one:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/one:dY_cX:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/one:dY_cX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/one:dY_cX:2:flight:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/one:dY_cX:2:in_trail:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/one:dY_cX:2:lead_in:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/one:dY_cX:2:post_answer:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/one:dY_cX:2:pre_send:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/one:dY_cX:3:lead_in:StopLoss': ('external', 'external'),
    'hedge:tp_sl/one:dY_cX:3:lead_in:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/one:dY_cX:3:lead_out:StopLoss': ('external', 'external'),
    'hedge:tp_sl/one:dY_cX:3:lead_out:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/one:mX:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/one:mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/one:mX:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/one:mX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/two:-:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/two:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/two:-:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/two:-:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/two:cX_cY:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/two:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/two:cX_cY:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/two:cX_cY:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/two:cX_cY:2:lead_in:StopLoss': ('Y=0.02', 'Y=0.02'),
    'hedge:tp_sl/two:cX_cY:2:lead_in:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/two:cX_cY:2:lead_out:StopLoss': ('Y=0.02', 'Y=0.02'),
    'hedge:tp_sl/two:cX_cY:2:lead_out:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/two:cX_cY:3:lead_in:StopLoss': ('Y=0.02', 'external'),
    'hedge:tp_sl/two:cX_cY:3:lead_in:TakeProfit': ('external', 'external'),
    'hedge:tp_sl/two:cX_cY:3:lead_out:StopLoss': ('Y=0.02', 'external'),
    'hedge:tp_sl/two:cX_cY:3:lead_out:TakeProfit': ('external', 'external'),
    'hedge:tp_sl/two:dX:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/two:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/two:dX:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/two:dX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/two:dY_cX:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/two:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/two:dY_cX:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/two:dY_cX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'hedge:tp_sl/two:dY_cX:2:flight:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/two:dY_cX:2:in_trail:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/two:dY_cX:2:lead_in:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/two:dY_cX:2:post_answer:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/two:dY_cX:2:pre_send:StopLoss': ('Y=0.04', 'external'),
    'hedge:tp_sl/two:dY_cX:3:lead_in:StopLoss': ('external', 'external'),
    'hedge:tp_sl/two:dY_cX:3:lead_in:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/two:dY_cX:3:lead_out:StopLoss': ('external', 'external'),
    'hedge:tp_sl/two:dY_cX:3:lead_out:TakeProfit': ('X=0.02', 'external'),
    'hedge:tp_sl/two:mX:0:in_trail:StopLoss': ('external', 'external'),
    'hedge:tp_sl/two:mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:tp_sl/two:mX:1:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:tp_sl/two:mX:1:in_trail:TakeProfit': ('X=0.02', 'X=0.02'),
    'net:X:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:cX:1:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:cX:1:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:cX:1:lead_out:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:cX:1:lead_out:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:dX:1:flight:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:dX:1:in_trail:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:dX:1:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:dX:1:post_answer:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:dX:1:pre_send:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:fX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:fX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:fX:1:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:fX:1:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:fX:1:lead_out:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:fX:1:lead_out:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:fX_mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:fX_mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:fX_mX:1:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:fX_mX:1:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:fX_mX:2:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:fX_mX:2:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:uX_nX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:uX_nX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:uX_nX:2:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:uX_nX:2:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:uX_nX:2:lead_out:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:uX_nX:2:lead_out:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:vX_mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:vX_mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:wX_mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:wX_mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:-:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:-:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:cX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:cX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:cX:2:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX:2:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX:2:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX:2:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:cX_cY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:cX_cY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:cX_cY:2:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX_cY:2:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX_cY:2:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX_cY:2:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:cX_cY:3:lead_in:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:XY:cX_cY:3:lead_in:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:XY:cX_cY:3:lead_out:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:XY:cX_cY:3:lead_out:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:XY:cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:cY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:cY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:cY:2:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:cY:2:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:cY:2:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:cY:2:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:dX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:dX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:dX:2:flight:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX:2:post_answer:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX:2:pre_send:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:dX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:dX_cY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:dX_cY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:dX_cY:2:flight:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX_cY:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX_cY:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX_cY:2:post_answer:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX_cY:2:pre_send:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:dX_cY:3:lead_in:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:XY:dX_cY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:dX_cY:3:lead_out:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:XY:dX_cY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:dY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:dY_cX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:dY_cX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:dY_cX:2:flight:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:dY_cX:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:dY_cX:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:dY_cX:2:post_answer:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:dY_cX:2:pre_send:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:dY_cX:3:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:XY:dY_cX:3:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:dY_cX:3:lead_out:StopLoss': ('Trail-X=0.002', 'external'),
    'net:XY:dY_cX:3:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:fX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:fX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:fX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:fX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:fX:2:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:fX:2:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:fX:2:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:fX:2:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:qX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:qX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:qX_cY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:qX_cY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:qX_cY:3:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:qX_cY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:qX_cY:3:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:qX_cY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:rX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:rX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:rX_cY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:rX_cY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:rX_cY:3:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:rX_cY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:rX_cY:3:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:rX_cY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:tX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:tX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:tX_cY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:tX_cY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:tX_cY:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:tX_cY:2:lead_in:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:tX_cY:2:lead_out:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:tX_cY:2:lead_out:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:XY:tX_cY:3:lead_in:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:XY:tX_cY:3:lead_in:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:XY:tX_cY:3:lead_out:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:XY:tX_cY:3:lead_out:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:XY:tY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:tY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:tY_cX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:tY_cX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:tY_cX:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:tY_cX:2:lead_in:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:tY_cX:2:lead_out:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:tY_cX:2:lead_out:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:XY:tY_cX:3:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:XY:tY_cX:3:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:XY:tY_cX:3:lead_out:StopLoss': ('Trail-X=0.002', 'external'),
    'net:XY:tY_cX:3:lead_out:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:XY:uX_nX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:uX_nX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:uX_nX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:uX_nX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:uX_nX:3:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:uX_nX:3:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:uX_nX:3:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:uX_nX:3:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:XY:uX_nY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:uX_nY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:uX_nY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:uX_nY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:uX_nY:3:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:uX_nY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:uX_nY:3:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:uX_nY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:XY:vX_mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:vX_mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:vX_mX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:vX_mX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:wX_mY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XY:wX_mY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XY:wX_mY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XY:wX_mY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XYZ:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XYZ:-:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:-:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:-:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:-:2:in_trail:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XYZ:cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XYZ:cX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:cX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:cX:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:cX:2:in_trail:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:cX:3:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:XYZ:cX:3:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:XYZ:cX:3:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:XYZ:cX:3:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:XYZ:cZ:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XYZ:cZ:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XYZ:cZ:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:cZ:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:cZ:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:cZ:2:in_trail:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:cZ:3:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:cZ:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:cZ:3:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:cZ:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XYZ:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XYZ:dX:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:dX:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:dX:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:dX:2:in_trail:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:dX:3:flight:StopLoss': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.004'),
    'net:XYZ:dX:3:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.004'),
    'net:XYZ:dX:3:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.004'),
    'net:XYZ:dX:3:post_answer:StopLoss': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.004'),
    'net:XYZ:dX:3:pre_send:StopLoss': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.004'),
    'net:XYZ:mX_cZ:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XYZ:mX_cZ:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XYZ:mX_cZ:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:mX_cZ:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:mX_cZ:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:mX_cZ:2:in_trail:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:mX_cZ:4:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:mX_cZ:4:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:mX_cZ:4:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:mX_cZ:4:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002 Trail-Y=0.002'),
    'net:XYZ:tY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:XYZ:tY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:XYZ:tY:1:in_trail:StopLoss': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:tY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'ambiguous'),
    'net:XYZ:tY:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:tY:2:in_trail:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'ambiguous'),
    'net:XYZ:tY:3:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-X=0.002 Trail-Z=0.004'),
    'net:XYZ:tY:3:lead_in:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-X=0.002 Trail-Z=0.004'),
    'net:XYZ:tY:3:lead_out:StopLoss': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-X=0.002 Trail-Z=0.004'),
    'net:XYZ:tY:3:lead_out:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002 Trail-Z=0.002', 'Trail-X=0.002 Trail-Z=0.004'),
    'net:YX:-:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:-:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:-:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:-:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:cX:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:cX:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:cX:2:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX:2:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX:2:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX:2:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:cX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:cX_cY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:cX_cY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:cX_cY:2:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX_cY:2:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX_cY:2:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX_cY:2:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:cX_cY:3:lead_in:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:YX:cX_cY:3:lead_in:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:YX:cX_cY:3:lead_out:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:YX:cX_cY:3:lead_out:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:YX:cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:cY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:cY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:cY:2:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:cY:2:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:cY:2:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:cY:2:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:dX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:dX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:dX:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:dX:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:dX:2:flight:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX:2:post_answer:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX:2:pre_send:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:dX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:dX_cY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:dX_cY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:dX_cY:2:flight:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX_cY:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX_cY:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX_cY:2:post_answer:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX_cY:2:pre_send:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:dX_cY:3:lead_in:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:YX:dX_cY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:dX_cY:3:lead_out:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:YX:dX_cY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:dY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:dY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:dY_cX:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:dY_cX:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:dY_cX:2:flight:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:dY_cX:2:in_trail:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:dY_cX:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:dY_cX:2:post_answer:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:dY_cX:2:pre_send:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:dY_cX:3:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:YX:dY_cX:3:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:dY_cX:3:lead_out:StopLoss': ('Trail-X=0.002', 'external'),
    'net:YX:dY_cX:3:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:fX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:fX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:fX:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:fX:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:fX:2:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:fX:2:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:fX:2:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:fX:2:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:qX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:qX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:qX_cY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:qX_cY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:qX_cY:3:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:qX_cY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:qX_cY:3:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:qX_cY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:rX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:rX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:rX_cY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:rX_cY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:rX_cY:3:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:rX_cY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:rX_cY:3:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:rX_cY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:tX_cY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:tX_cY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:tX_cY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:tX_cY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:tX_cY:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:tX_cY:2:lead_in:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:tX_cY:2:lead_out:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:tX_cY:2:lead_out:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-Y=0.004'),
    'net:YX:tX_cY:3:lead_in:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:YX:tX_cY:3:lead_in:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:YX:tX_cY:3:lead_out:StopLoss': ('Trail-Y=0.002', 'external'),
    'net:YX:tX_cY:3:lead_out:TakeProfit': ('Trail-Y=0.002', 'external'),
    'net:YX:tY_cX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:tY_cX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:tY_cX:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:tY_cX:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:tY_cX:2:lead_in:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:tY_cX:2:lead_in:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:tY_cX:2:lead_out:StopLoss': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:tY_cX:2:lead_out:TakeProfit': ('Trail-X=0.002 Trail-Y=0.002', 'Trail-X=0.004'),
    'net:YX:tY_cX:3:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:YX:tY_cX:3:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:YX:tY_cX:3:lead_out:StopLoss': ('Trail-X=0.002', 'external'),
    'net:YX:tY_cX:3:lead_out:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:YX:uX_nX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:uX_nX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:uX_nX:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:uX_nX:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:uX_nX:3:lead_in:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:uX_nX:3:lead_in:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:uX_nX:3:lead_out:StopLoss': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:uX_nX:3:lead_out:TakeProfit': ('ambiguous', 'Trail-Y=0.002'),
    'net:YX:uX_nY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:uX_nY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:uX_nY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:uX_nY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:uX_nY:3:lead_in:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:uX_nY:3:lead_in:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:uX_nY:3:lead_out:StopLoss': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:uX_nY:3:lead_out:TakeProfit': ('ambiguous', 'Trail-X=0.002'),
    'net:YX:vX_mX:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:vX_mX:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:vX_mX:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:vX_mX:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:wX_mY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:YX:wX_mY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:YX:wX_mY:1:in_trail:StopLoss': ('Trail-Y=0.002', 'ambiguous'),
    'net:YX:wX_mY:1:in_trail:TakeProfit': ('Trail-Y=0.002', 'ambiguous'),
}

#: The cells of :data:`__test_helper_BAND_SIDES` with a row's writing among
#: their boundaries and different bookings on its two sides: a fire within
#: the venue clock trail bound before a row's writing came from the row's
#: stop only if the venue clock trailed, and is ambiguous.
__test_helper_BAND_WRITING = frozenset({
    'hedge:both/one:-:0:in_trail:StopLoss',
    'hedge:both/one:-:0:in_trail:TakeProfit',
    'hedge:both/one:-:1:in_trail:StopLoss',
    'hedge:both/one:-:1:in_trail:TakeProfit',
    'hedge:both/one:cX_cY:0:in_trail:StopLoss',
    'hedge:both/one:cX_cY:0:in_trail:TakeProfit',
    'hedge:both/one:cX_cY:1:in_trail:StopLoss',
    'hedge:both/one:cX_cY:1:in_trail:TakeProfit',
    'hedge:both/one:dX:0:in_trail:StopLoss',
    'hedge:both/one:dX:0:in_trail:TakeProfit',
    'hedge:both/one:dX:1:in_trail:StopLoss',
    'hedge:both/one:dX:1:in_trail:TakeProfit',
    'hedge:both/one:dX_sX:0:in_trail:StopLoss',
    'hedge:both/one:dX_sX:0:in_trail:TakeProfit',
    'hedge:both/one:dX_sX:1:in_trail:StopLoss',
    'hedge:both/one:dX_sX:1:in_trail:TakeProfit',
    'hedge:both/one:dY_cX:0:in_trail:StopLoss',
    'hedge:both/one:dY_cX:0:in_trail:TakeProfit',
    'hedge:both/one:dY_cX:1:in_trail:StopLoss',
    'hedge:both/one:dY_cX:1:in_trail:TakeProfit',
    'hedge:both/one:mX:0:in_trail:StopLoss',
    'hedge:both/one:mX:0:in_trail:TakeProfit',
    'hedge:both/one:mX:1:in_trail:StopLoss',
    'hedge:both/one:mX:1:in_trail:TakeProfit',
    'hedge:both/one:vX:0:in_trail:StopLoss',
    'hedge:both/one:vX:0:in_trail:TakeProfit',
    'hedge:both/one:vX:1:in_trail:StopLoss',
    'hedge:both/one:vX:1:in_trail:TakeProfit',
    'hedge:both/one:vX_mX:0:in_trail:StopLoss',
    'hedge:both/one:vX_mX:0:in_trail:TakeProfit',
    'hedge:both/one:vX_mX:1:in_trail:StopLoss',
    'hedge:both/one:vX_mX:1:in_trail:TakeProfit',
    'hedge:both/two:-:0:in_trail:StopLoss',
    'hedge:both/two:-:0:in_trail:TakeProfit',
    'hedge:both/two:-:1:in_trail:StopLoss',
    'hedge:both/two:-:1:in_trail:TakeProfit',
    'hedge:both/two:cX_cY:0:in_trail:StopLoss',
    'hedge:both/two:cX_cY:0:in_trail:TakeProfit',
    'hedge:both/two:cX_cY:1:in_trail:StopLoss',
    'hedge:both/two:cX_cY:1:in_trail:TakeProfit',
    'hedge:both/two:dX:0:in_trail:StopLoss',
    'hedge:both/two:dX:0:in_trail:TakeProfit',
    'hedge:both/two:dX:1:in_trail:StopLoss',
    'hedge:both/two:dX:1:in_trail:TakeProfit',
    'hedge:both/two:dX_sX:0:in_trail:StopLoss',
    'hedge:both/two:dX_sX:0:in_trail:TakeProfit',
    'hedge:both/two:dX_sX:1:in_trail:StopLoss',
    'hedge:both/two:dX_sX:1:in_trail:TakeProfit',
    'hedge:both/two:dY_cX:0:in_trail:StopLoss',
    'hedge:both/two:dY_cX:0:in_trail:TakeProfit',
    'hedge:both/two:dY_cX:1:in_trail:StopLoss',
    'hedge:both/two:dY_cX:1:in_trail:TakeProfit',
    'hedge:both/two:mX:0:in_trail:StopLoss',
    'hedge:both/two:mX:0:in_trail:TakeProfit',
    'hedge:both/two:mX:1:in_trail:StopLoss',
    'hedge:both/two:mX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:-:0:in_trail:StopLoss',
    'hedge:both_tp/one:-:0:in_trail:TakeProfit',
    'hedge:both_tp/one:-:1:in_trail:TakeProfit',
    'hedge:both_tp/one:cX_cY:0:in_trail:StopLoss',
    'hedge:both_tp/one:cX_cY:0:in_trail:TakeProfit',
    'hedge:both_tp/one:cX_cY:1:in_trail:TakeProfit',
    'hedge:both_tp/one:dX:0:in_trail:StopLoss',
    'hedge:both_tp/one:dX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:dX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:dX_sX:0:in_trail:StopLoss',
    'hedge:both_tp/one:dX_sX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:dX_sX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:dY_cX:0:in_trail:StopLoss',
    'hedge:both_tp/one:dY_cX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:dY_cX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:mX:0:in_trail:StopLoss',
    'hedge:both_tp/one:mX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:mX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:-:0:in_trail:StopLoss',
    'hedge:both_tp/two:-:0:in_trail:TakeProfit',
    'hedge:both_tp/two:-:1:in_trail:TakeProfit',
    'hedge:both_tp/two:cX_cY:0:in_trail:StopLoss',
    'hedge:both_tp/two:cX_cY:0:in_trail:TakeProfit',
    'hedge:both_tp/two:cX_cY:1:in_trail:TakeProfit',
    'hedge:both_tp/two:dX:0:in_trail:StopLoss',
    'hedge:both_tp/two:dX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:dX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:dX_sX:0:in_trail:StopLoss',
    'hedge:both_tp/two:dX_sX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:dX_sX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:dY_cX:0:in_trail:StopLoss',
    'hedge:both_tp/two:dY_cX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:dY_cX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:mX:0:in_trail:StopLoss',
    'hedge:both_tp/two:mX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:mX:1:in_trail:TakeProfit',
    'hedge:three/one:-:0:in_trail:StopLoss',
    'hedge:three/one:-:0:in_trail:TakeProfit',
    'hedge:three/one:-:1:in_trail:StopLoss',
    'hedge:three/one:-:2:in_trail:StopLoss',
    'hedge:three/one:-:2:in_trail:TakeProfit',
    'hedge:three/one:cZ:0:in_trail:StopLoss',
    'hedge:three/one:cZ:0:in_trail:TakeProfit',
    'hedge:three/one:cZ:1:in_trail:StopLoss',
    'hedge:three/one:cZ:2:in_trail:StopLoss',
    'hedge:three/one:cZ:2:in_trail:TakeProfit',
    'hedge:three/one:dX:0:in_trail:StopLoss',
    'hedge:three/one:dX:0:in_trail:TakeProfit',
    'hedge:three/one:dX:1:in_trail:StopLoss',
    'hedge:three/one:dX:2:in_trail:StopLoss',
    'hedge:three/one:dX:2:in_trail:TakeProfit',
    'hedge:three/one:pZ:0:in_trail:StopLoss',
    'hedge:three/one:pZ:0:in_trail:TakeProfit',
    'hedge:three/one:pZ:1:in_trail:StopLoss',
    'hedge:three/one:pZ:2:in_trail:StopLoss',
    'hedge:three/one:pZ:2:in_trail:TakeProfit',
    'hedge:three/one:pZ_cX:0:in_trail:StopLoss',
    'hedge:three/one:pZ_cX:0:in_trail:TakeProfit',
    'hedge:three/one:pZ_cX:1:in_trail:StopLoss',
    'hedge:three/one:pZ_cX:2:in_trail:StopLoss',
    'hedge:three/one:pZ_cX:2:in_trail:TakeProfit',
    'hedge:tp_sl/one:-:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:-:1:in_trail:StopLoss',
    'hedge:tp_sl/one:cX_cY:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:cX_cY:1:in_trail:StopLoss',
    'hedge:tp_sl/one:dX:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:dX:1:in_trail:StopLoss',
    'hedge:tp_sl/one:dY_cX:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:dY_cX:1:in_trail:StopLoss',
    'hedge:tp_sl/one:mX:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:mX:1:in_trail:StopLoss',
    'hedge:tp_sl/two:-:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:-:1:in_trail:StopLoss',
    'hedge:tp_sl/two:cX_cY:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:cX_cY:1:in_trail:StopLoss',
    'hedge:tp_sl/two:dX:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:dX:1:in_trail:StopLoss',
    'hedge:tp_sl/two:dY_cX:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:dY_cX:1:in_trail:StopLoss',
    'hedge:tp_sl/two:mX:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:mX:1:in_trail:StopLoss',
    'net:X:-:0:in_trail:StopLoss',
    'net:X:-:0:in_trail:TakeProfit',
    'net:X:cX:0:in_trail:StopLoss',
    'net:X:cX:0:in_trail:TakeProfit',
    'net:X:dX:0:in_trail:StopLoss',
    'net:X:dX:0:in_trail:TakeProfit',
    'net:X:fX:0:in_trail:StopLoss',
    'net:X:fX:0:in_trail:TakeProfit',
    'net:X:fX_mX:0:in_trail:StopLoss',
    'net:X:fX_mX:0:in_trail:TakeProfit',
    'net:X:fX_mX:2:in_trail:StopLoss',
    'net:X:fX_mX:2:in_trail:TakeProfit',
    'net:X:mX:0:in_trail:StopLoss',
    'net:X:mX:0:in_trail:TakeProfit',
    'net:X:uX_nX:0:in_trail:StopLoss',
    'net:X:uX_nX:0:in_trail:TakeProfit',
    'net:X:vX_mX:0:in_trail:StopLoss',
    'net:X:vX_mX:0:in_trail:TakeProfit',
    'net:X:wX_mX:0:in_trail:StopLoss',
    'net:X:wX_mX:0:in_trail:TakeProfit',
    'net:XY:-:0:in_trail:StopLoss',
    'net:XY:-:0:in_trail:TakeProfit',
    'net:XY:-:1:in_trail:StopLoss',
    'net:XY:-:1:in_trail:TakeProfit',
    'net:XY:cX:0:in_trail:StopLoss',
    'net:XY:cX:0:in_trail:TakeProfit',
    'net:XY:cX:1:in_trail:StopLoss',
    'net:XY:cX:1:in_trail:TakeProfit',
    'net:XY:cX_cY:0:in_trail:StopLoss',
    'net:XY:cX_cY:0:in_trail:TakeProfit',
    'net:XY:cX_cY:1:in_trail:StopLoss',
    'net:XY:cX_cY:1:in_trail:TakeProfit',
    'net:XY:cY:0:in_trail:StopLoss',
    'net:XY:cY:0:in_trail:TakeProfit',
    'net:XY:cY:1:in_trail:StopLoss',
    'net:XY:cY:1:in_trail:TakeProfit',
    'net:XY:dX:0:in_trail:StopLoss',
    'net:XY:dX:0:in_trail:TakeProfit',
    'net:XY:dX:1:in_trail:StopLoss',
    'net:XY:dX:1:in_trail:TakeProfit',
    'net:XY:dX_cY:0:in_trail:StopLoss',
    'net:XY:dX_cY:0:in_trail:TakeProfit',
    'net:XY:dX_cY:1:in_trail:StopLoss',
    'net:XY:dX_cY:1:in_trail:TakeProfit',
    'net:XY:dY_cX:0:in_trail:StopLoss',
    'net:XY:dY_cX:0:in_trail:TakeProfit',
    'net:XY:dY_cX:1:in_trail:StopLoss',
    'net:XY:dY_cX:1:in_trail:TakeProfit',
    'net:XY:fX:0:in_trail:StopLoss',
    'net:XY:fX:0:in_trail:TakeProfit',
    'net:XY:fX:1:in_trail:StopLoss',
    'net:XY:fX:1:in_trail:TakeProfit',
    'net:XY:qX_cY:0:in_trail:StopLoss',
    'net:XY:qX_cY:0:in_trail:TakeProfit',
    'net:XY:qX_cY:1:in_trail:StopLoss',
    'net:XY:qX_cY:1:in_trail:TakeProfit',
    'net:XY:rX_cY:0:in_trail:StopLoss',
    'net:XY:rX_cY:0:in_trail:TakeProfit',
    'net:XY:rX_cY:1:in_trail:StopLoss',
    'net:XY:rX_cY:1:in_trail:TakeProfit',
    'net:XY:tX_cY:0:in_trail:StopLoss',
    'net:XY:tX_cY:0:in_trail:TakeProfit',
    'net:XY:tX_cY:1:in_trail:StopLoss',
    'net:XY:tX_cY:1:in_trail:TakeProfit',
    'net:XY:tY_cX:0:in_trail:StopLoss',
    'net:XY:tY_cX:0:in_trail:TakeProfit',
    'net:XY:tY_cX:1:in_trail:StopLoss',
    'net:XY:tY_cX:1:in_trail:TakeProfit',
    'net:XY:uX_nX:0:in_trail:StopLoss',
    'net:XY:uX_nX:0:in_trail:TakeProfit',
    'net:XY:uX_nX:1:in_trail:StopLoss',
    'net:XY:uX_nX:1:in_trail:TakeProfit',
    'net:XY:uX_nY:0:in_trail:StopLoss',
    'net:XY:uX_nY:0:in_trail:TakeProfit',
    'net:XY:uX_nY:1:in_trail:StopLoss',
    'net:XY:uX_nY:1:in_trail:TakeProfit',
    'net:XY:vX_mX:0:in_trail:StopLoss',
    'net:XY:vX_mX:0:in_trail:TakeProfit',
    'net:XY:vX_mX:1:in_trail:StopLoss',
    'net:XY:vX_mX:1:in_trail:TakeProfit',
    'net:XY:wX_mY:0:in_trail:StopLoss',
    'net:XY:wX_mY:0:in_trail:TakeProfit',
    'net:XY:wX_mY:1:in_trail:StopLoss',
    'net:XY:wX_mY:1:in_trail:TakeProfit',
    'net:XYZ:-:0:in_trail:StopLoss',
    'net:XYZ:-:0:in_trail:TakeProfit',
    'net:XYZ:-:1:in_trail:StopLoss',
    'net:XYZ:-:1:in_trail:TakeProfit',
    'net:XYZ:-:2:in_trail:StopLoss',
    'net:XYZ:-:2:in_trail:TakeProfit',
    'net:XYZ:cX:0:in_trail:StopLoss',
    'net:XYZ:cX:0:in_trail:TakeProfit',
    'net:XYZ:cX:1:in_trail:StopLoss',
    'net:XYZ:cX:1:in_trail:TakeProfit',
    'net:XYZ:cX:2:in_trail:StopLoss',
    'net:XYZ:cX:2:in_trail:TakeProfit',
    'net:XYZ:cZ:0:in_trail:StopLoss',
    'net:XYZ:cZ:0:in_trail:TakeProfit',
    'net:XYZ:cZ:1:in_trail:StopLoss',
    'net:XYZ:cZ:1:in_trail:TakeProfit',
    'net:XYZ:cZ:2:in_trail:StopLoss',
    'net:XYZ:cZ:2:in_trail:TakeProfit',
    'net:XYZ:dX:0:in_trail:StopLoss',
    'net:XYZ:dX:0:in_trail:TakeProfit',
    'net:XYZ:dX:1:in_trail:StopLoss',
    'net:XYZ:dX:1:in_trail:TakeProfit',
    'net:XYZ:dX:2:in_trail:StopLoss',
    'net:XYZ:dX:2:in_trail:TakeProfit',
    'net:XYZ:mX_cZ:0:in_trail:StopLoss',
    'net:XYZ:mX_cZ:0:in_trail:TakeProfit',
    'net:XYZ:mX_cZ:1:in_trail:StopLoss',
    'net:XYZ:mX_cZ:1:in_trail:TakeProfit',
    'net:XYZ:mX_cZ:2:in_trail:StopLoss',
    'net:XYZ:mX_cZ:2:in_trail:TakeProfit',
    'net:XYZ:tY:0:in_trail:StopLoss',
    'net:XYZ:tY:0:in_trail:TakeProfit',
    'net:XYZ:tY:1:in_trail:StopLoss',
    'net:XYZ:tY:1:in_trail:TakeProfit',
    'net:XYZ:tY:2:in_trail:StopLoss',
    'net:XYZ:tY:2:in_trail:TakeProfit',
    'net:YX:-:0:in_trail:StopLoss',
    'net:YX:-:0:in_trail:TakeProfit',
    'net:YX:-:1:in_trail:StopLoss',
    'net:YX:-:1:in_trail:TakeProfit',
    'net:YX:cX:0:in_trail:StopLoss',
    'net:YX:cX:0:in_trail:TakeProfit',
    'net:YX:cX:1:in_trail:StopLoss',
    'net:YX:cX:1:in_trail:TakeProfit',
    'net:YX:cX_cY:0:in_trail:StopLoss',
    'net:YX:cX_cY:0:in_trail:TakeProfit',
    'net:YX:cX_cY:1:in_trail:StopLoss',
    'net:YX:cX_cY:1:in_trail:TakeProfit',
    'net:YX:cY:0:in_trail:StopLoss',
    'net:YX:cY:0:in_trail:TakeProfit',
    'net:YX:cY:1:in_trail:StopLoss',
    'net:YX:cY:1:in_trail:TakeProfit',
    'net:YX:dX:0:in_trail:StopLoss',
    'net:YX:dX:0:in_trail:TakeProfit',
    'net:YX:dX:1:in_trail:StopLoss',
    'net:YX:dX:1:in_trail:TakeProfit',
    'net:YX:dX_cY:0:in_trail:StopLoss',
    'net:YX:dX_cY:0:in_trail:TakeProfit',
    'net:YX:dX_cY:1:in_trail:StopLoss',
    'net:YX:dX_cY:1:in_trail:TakeProfit',
    'net:YX:dY_cX:0:in_trail:StopLoss',
    'net:YX:dY_cX:0:in_trail:TakeProfit',
    'net:YX:dY_cX:1:in_trail:StopLoss',
    'net:YX:dY_cX:1:in_trail:TakeProfit',
    'net:YX:fX:0:in_trail:StopLoss',
    'net:YX:fX:0:in_trail:TakeProfit',
    'net:YX:fX:1:in_trail:StopLoss',
    'net:YX:fX:1:in_trail:TakeProfit',
    'net:YX:qX_cY:0:in_trail:StopLoss',
    'net:YX:qX_cY:0:in_trail:TakeProfit',
    'net:YX:qX_cY:1:in_trail:StopLoss',
    'net:YX:qX_cY:1:in_trail:TakeProfit',
    'net:YX:rX_cY:0:in_trail:StopLoss',
    'net:YX:rX_cY:0:in_trail:TakeProfit',
    'net:YX:rX_cY:1:in_trail:StopLoss',
    'net:YX:rX_cY:1:in_trail:TakeProfit',
    'net:YX:tX_cY:0:in_trail:StopLoss',
    'net:YX:tX_cY:0:in_trail:TakeProfit',
    'net:YX:tX_cY:1:in_trail:StopLoss',
    'net:YX:tX_cY:1:in_trail:TakeProfit',
    'net:YX:tY_cX:0:in_trail:StopLoss',
    'net:YX:tY_cX:0:in_trail:TakeProfit',
    'net:YX:tY_cX:1:in_trail:StopLoss',
    'net:YX:tY_cX:1:in_trail:TakeProfit',
    'net:YX:uX_nX:0:in_trail:StopLoss',
    'net:YX:uX_nX:0:in_trail:TakeProfit',
    'net:YX:uX_nX:1:in_trail:StopLoss',
    'net:YX:uX_nX:1:in_trail:TakeProfit',
    'net:YX:uX_nY:0:in_trail:StopLoss',
    'net:YX:uX_nY:0:in_trail:TakeProfit',
    'net:YX:uX_nY:1:in_trail:StopLoss',
    'net:YX:uX_nY:1:in_trail:TakeProfit',
    'net:YX:vX_mX:0:in_trail:StopLoss',
    'net:YX:vX_mX:0:in_trail:TakeProfit',
    'net:YX:vX_mX:1:in_trail:StopLoss',
    'net:YX:vX_mX:1:in_trail:TakeProfit',
    'net:YX:wX_mY:0:in_trail:StopLoss',
    'net:YX:wX_mY:0:in_trail:TakeProfit',
    'net:YX:wX_mY:1:in_trail:StopLoss',
    'net:YX:wX_mY:1:in_trail:TakeProfit',
})

#: The cells of :data:`__test_helper_BAND_SIDES` with different bookings on the
#: two sides where the journal shows every boundary's write answered and the
#: run's writes cannot have carried the fired field on one side: the side the
#: fire lies on, ``0`` before the write's step, ``1`` after it.
__test_helper_BAND_POSSIBLE_SIDE = {
    'hedge:both/one:cX_cY:2:lead_out:StopLoss': 1,
    'hedge:both/one:cX_cY:2:lead_out:TakeProfit': 1,
    'hedge:both/one:cX_cY:3:lead_in:StopLoss': 0,
    'hedge:both/one:cX_cY:3:lead_in:TakeProfit': 0,
    'hedge:both/one:cX_cY:3:lead_out:StopLoss': 1,
    'hedge:both/one:cX_cY:3:lead_out:TakeProfit': 1,
    'hedge:both/one:dY_cX:3:lead_in:StopLoss': 0,
    'hedge:both/one:dY_cX:3:lead_out:StopLoss': 1,
    'hedge:both/one:dY_cX:3:lead_out:TakeProfit': 1,
    'hedge:both/two:cX_cY:2:lead_out:StopLoss': 1,
    'hedge:both/two:cX_cY:2:lead_out:TakeProfit': 1,
    'hedge:both/two:cX_cY:3:lead_in:StopLoss': 0,
    'hedge:both/two:cX_cY:3:lead_in:TakeProfit': 0,
    'hedge:both/two:cX_cY:3:lead_out:StopLoss': 1,
    'hedge:both/two:cX_cY:3:lead_out:TakeProfit': 1,
    'hedge:both/two:dY_cX:3:lead_in:StopLoss': 0,
    'hedge:both/two:dY_cX:3:lead_out:StopLoss': 1,
    'hedge:both/two:dY_cX:3:lead_out:TakeProfit': 1,
    'hedge:both_tp/one:cX_cY:2:lead_in:StopLoss': 0,
    'hedge:both_tp/one:cX_cY:2:lead_out:StopLoss': 1,
    'hedge:both_tp/one:cX_cY:2:lead_out:TakeProfit': 1,
    'hedge:both_tp/one:cX_cY:3:lead_in:TakeProfit': 0,
    'hedge:both_tp/one:cX_cY:3:lead_out:TakeProfit': 1,
    'hedge:both_tp/one:dX:2:flight:StopLoss': 0,
    'hedge:both_tp/one:dX:2:in_trail:StopLoss': 0,
    'hedge:both_tp/one:dX:2:lead_in:StopLoss': 0,
    'hedge:both_tp/one:dX:2:post_answer:StopLoss': 0,
    'hedge:both_tp/one:dX:2:pre_send:StopLoss': 0,
    'hedge:both_tp/one:dX_sX:2:flight:StopLoss': 0,
    'hedge:both_tp/one:dX_sX:2:in_trail:StopLoss': 0,
    'hedge:both_tp/one:dX_sX:2:lead_in:StopLoss': 0,
    'hedge:both_tp/one:dX_sX:2:post_answer:StopLoss': 0,
    'hedge:both_tp/one:dX_sX:2:pre_send:StopLoss': 0,
    'hedge:both_tp/one:dX_sX:3:flight:StopLoss': 1,
    'hedge:both_tp/one:dX_sX:3:in_trail:StopLoss': 1,
    'hedge:both_tp/one:dX_sX:3:lead_in:StopLoss': 1,
    'hedge:both_tp/one:dX_sX:3:post_answer:StopLoss': 1,
    'hedge:both_tp/one:dX_sX:3:pre_send:StopLoss': 1,
    'hedge:both_tp/one:dY_cX:3:lead_in:StopLoss': 0,
    'hedge:both_tp/one:dY_cX:3:lead_out:StopLoss': 1,
    'hedge:both_tp/one:dY_cX:3:lead_out:TakeProfit': 1,
    'hedge:both_tp/two:cX_cY:2:lead_in:StopLoss': 0,
    'hedge:both_tp/two:cX_cY:2:lead_out:StopLoss': 1,
    'hedge:both_tp/two:cX_cY:2:lead_out:TakeProfit': 1,
    'hedge:both_tp/two:cX_cY:3:lead_in:TakeProfit': 0,
    'hedge:both_tp/two:cX_cY:3:lead_out:TakeProfit': 1,
    'hedge:both_tp/two:dX:2:flight:StopLoss': 0,
    'hedge:both_tp/two:dX:2:in_trail:StopLoss': 0,
    'hedge:both_tp/two:dX:2:lead_in:StopLoss': 0,
    'hedge:both_tp/two:dX:2:post_answer:StopLoss': 0,
    'hedge:both_tp/two:dX:2:pre_send:StopLoss': 0,
    'hedge:both_tp/two:dX_sX:2:flight:StopLoss': 0,
    'hedge:both_tp/two:dX_sX:2:in_trail:StopLoss': 0,
    'hedge:both_tp/two:dX_sX:2:lead_in:StopLoss': 0,
    'hedge:both_tp/two:dX_sX:2:post_answer:StopLoss': 0,
    'hedge:both_tp/two:dX_sX:2:pre_send:StopLoss': 0,
    'hedge:both_tp/two:dX_sX:3:flight:StopLoss': 1,
    'hedge:both_tp/two:dX_sX:3:in_trail:StopLoss': 1,
    'hedge:both_tp/two:dX_sX:3:lead_in:StopLoss': 1,
    'hedge:both_tp/two:dX_sX:3:post_answer:StopLoss': 1,
    'hedge:both_tp/two:dX_sX:3:pre_send:StopLoss': 1,
    'hedge:both_tp/two:dY_cX:3:lead_in:StopLoss': 0,
    'hedge:both_tp/two:dY_cX:3:lead_out:StopLoss': 1,
    'hedge:both_tp/two:dY_cX:3:lead_out:TakeProfit': 1,
    'hedge:three/one:cZ:3:lead_out:StopLoss': 1,
    'hedge:three/one:cZ:3:lead_out:TakeProfit': 1,
    'hedge:three/one:pZ_cX:4:lead_in:TakeProfit': 0,
    'hedge:three/one:pZ_cX:4:lead_out:StopLoss': 1,
    'hedge:three/one:pZ_cX:4:lead_out:TakeProfit': 1,
    'hedge:tp_sl/one:cX_cY:2:lead_in:TakeProfit': 0,
    'hedge:tp_sl/one:cX_cY:2:lead_out:TakeProfit': 1,
    'hedge:tp_sl/one:cX_cY:3:lead_in:StopLoss': 0,
    'hedge:tp_sl/one:cX_cY:3:lead_out:StopLoss': 1,
    'hedge:tp_sl/one:dY_cX:2:flight:StopLoss': 0,
    'hedge:tp_sl/one:dY_cX:2:in_trail:StopLoss': 0,
    'hedge:tp_sl/one:dY_cX:2:lead_in:StopLoss': 0,
    'hedge:tp_sl/one:dY_cX:2:post_answer:StopLoss': 0,
    'hedge:tp_sl/one:dY_cX:2:pre_send:StopLoss': 0,
    'hedge:tp_sl/one:dY_cX:3:lead_in:TakeProfit': 0,
    'hedge:tp_sl/one:dY_cX:3:lead_out:TakeProfit': 1,
    'hedge:tp_sl/two:cX_cY:2:lead_in:TakeProfit': 0,
    'hedge:tp_sl/two:cX_cY:2:lead_out:TakeProfit': 1,
    'hedge:tp_sl/two:cX_cY:3:lead_in:StopLoss': 0,
    'hedge:tp_sl/two:cX_cY:3:lead_out:StopLoss': 1,
    'hedge:tp_sl/two:dY_cX:2:flight:StopLoss': 0,
    'hedge:tp_sl/two:dY_cX:2:in_trail:StopLoss': 0,
    'hedge:tp_sl/two:dY_cX:2:lead_in:StopLoss': 0,
    'hedge:tp_sl/two:dY_cX:2:post_answer:StopLoss': 0,
    'hedge:tp_sl/two:dY_cX:2:pre_send:StopLoss': 0,
    'hedge:tp_sl/two:dY_cX:3:lead_in:TakeProfit': 0,
    'hedge:tp_sl/two:dY_cX:3:lead_out:TakeProfit': 1,
    'net:X:cX:1:lead_in:StopLoss': 0,
    'net:X:cX:1:lead_in:TakeProfit': 0,
    'net:X:cX:1:lead_out:StopLoss': 1,
    'net:X:cX:1:lead_out:TakeProfit': 1,
    'net:X:dX:1:flight:StopLoss': 0,
    'net:X:dX:1:in_trail:StopLoss': 0,
    'net:X:dX:1:lead_in:StopLoss': 0,
    'net:X:dX:1:post_answer:StopLoss': 0,
    'net:X:dX:1:pre_send:StopLoss': 0,
    'net:X:fX:1:lead_in:StopLoss': 0,
    'net:X:fX:1:lead_in:TakeProfit': 0,
    'net:X:fX:1:lead_out:StopLoss': 1,
    'net:X:fX:1:lead_out:TakeProfit': 1,
    'net:X:fX_mX:1:lead_in:StopLoss': 0,
    'net:X:fX_mX:1:lead_in:TakeProfit': 0,
    'net:X:uX_nX:2:lead_in:StopLoss': 0,
    'net:X:uX_nX:2:lead_in:TakeProfit': 0,
    'net:X:uX_nX:2:lead_out:StopLoss': 1,
    'net:X:uX_nX:2:lead_out:TakeProfit': 1,
    'net:XY:cX_cY:3:lead_in:StopLoss': 1,
    'net:XY:cX_cY:3:lead_in:TakeProfit': 1,
    'net:XY:cX_cY:3:lead_out:StopLoss': 1,
    'net:XY:cX_cY:3:lead_out:TakeProfit': 1,
    'net:XY:dX:2:flight:StopLoss': 0,
    'net:XY:dX:2:in_trail:StopLoss': 0,
    'net:XY:dX:2:lead_in:StopLoss': 0,
    'net:XY:dX:2:post_answer:StopLoss': 0,
    'net:XY:dX:2:pre_send:StopLoss': 0,
    'net:XY:dX_cY:2:flight:StopLoss': 0,
    'net:XY:dX_cY:2:in_trail:StopLoss': 0,
    'net:XY:dX_cY:2:lead_in:StopLoss': 0,
    'net:XY:dX_cY:2:post_answer:StopLoss': 0,
    'net:XY:dX_cY:2:pre_send:StopLoss': 0,
    'net:XY:dX_cY:3:lead_in:StopLoss': 1,
    'net:XY:dX_cY:3:lead_out:StopLoss': 1,
    'net:XY:dY_cX:2:flight:StopLoss': 0,
    'net:XY:dY_cX:2:in_trail:StopLoss': 0,
    'net:XY:dY_cX:2:lead_in:StopLoss': 0,
    'net:XY:dY_cX:2:post_answer:StopLoss': 0,
    'net:XY:dY_cX:2:pre_send:StopLoss': 0,
    'net:XY:dY_cX:3:lead_in:StopLoss': 1,
    'net:XY:dY_cX:3:lead_out:StopLoss': 1,
    'net:XY:tX_cY:2:lead_in:StopLoss': 0,
    'net:XY:tX_cY:2:lead_in:TakeProfit': 0,
    'net:XY:tX_cY:3:lead_in:StopLoss': 1,
    'net:XY:tX_cY:3:lead_in:TakeProfit': 1,
    'net:XY:tX_cY:3:lead_out:StopLoss': 1,
    'net:XY:tX_cY:3:lead_out:TakeProfit': 1,
    'net:XY:tY_cX:2:lead_in:StopLoss': 0,
    'net:XY:tY_cX:2:lead_in:TakeProfit': 0,
    'net:XY:tY_cX:3:lead_in:StopLoss': 1,
    'net:XY:tY_cX:3:lead_in:TakeProfit': 1,
    'net:XY:tY_cX:3:lead_out:StopLoss': 1,
    'net:XY:tY_cX:3:lead_out:TakeProfit': 1,
    'net:XYZ:dX:3:flight:StopLoss': 0,
    'net:XYZ:dX:3:in_trail:StopLoss': 0,
    'net:XYZ:dX:3:lead_in:StopLoss': 0,
    'net:XYZ:dX:3:post_answer:StopLoss': 0,
    'net:XYZ:dX:3:pre_send:StopLoss': 0,
    'net:XYZ:tY:3:lead_in:StopLoss': 0,
    'net:XYZ:tY:3:lead_in:TakeProfit': 0,
    'net:YX:cX_cY:3:lead_in:StopLoss': 1,
    'net:YX:cX_cY:3:lead_in:TakeProfit': 1,
    'net:YX:cX_cY:3:lead_out:StopLoss': 1,
    'net:YX:cX_cY:3:lead_out:TakeProfit': 1,
    'net:YX:dX:2:flight:StopLoss': 0,
    'net:YX:dX:2:in_trail:StopLoss': 0,
    'net:YX:dX:2:lead_in:StopLoss': 0,
    'net:YX:dX:2:post_answer:StopLoss': 0,
    'net:YX:dX:2:pre_send:StopLoss': 0,
    'net:YX:dX_cY:2:flight:StopLoss': 0,
    'net:YX:dX_cY:2:in_trail:StopLoss': 0,
    'net:YX:dX_cY:2:lead_in:StopLoss': 0,
    'net:YX:dX_cY:2:post_answer:StopLoss': 0,
    'net:YX:dX_cY:2:pre_send:StopLoss': 0,
    'net:YX:dX_cY:3:lead_in:StopLoss': 1,
    'net:YX:dX_cY:3:lead_out:StopLoss': 1,
    'net:YX:dY_cX:2:flight:StopLoss': 0,
    'net:YX:dY_cX:2:in_trail:StopLoss': 0,
    'net:YX:dY_cX:2:lead_in:StopLoss': 0,
    'net:YX:dY_cX:2:post_answer:StopLoss': 0,
    'net:YX:dY_cX:2:pre_send:StopLoss': 0,
    'net:YX:dY_cX:3:lead_in:StopLoss': 1,
    'net:YX:dY_cX:3:lead_out:StopLoss': 1,
    'net:YX:tX_cY:2:lead_in:StopLoss': 0,
    'net:YX:tX_cY:2:lead_in:TakeProfit': 0,
    'net:YX:tX_cY:3:lead_in:StopLoss': 1,
    'net:YX:tX_cY:3:lead_in:TakeProfit': 1,
    'net:YX:tX_cY:3:lead_out:StopLoss': 1,
    'net:YX:tX_cY:3:lead_out:TakeProfit': 1,
    'net:YX:tY_cX:2:lead_in:StopLoss': 0,
    'net:YX:tY_cX:2:lead_in:TakeProfit': 0,
    'net:YX:tY_cX:3:lead_in:StopLoss': 1,
    'net:YX:tY_cX:3:lead_in:TakeProfit': 1,
    'net:YX:tY_cX:3:lead_out:StopLoss': 1,
    'net:YX:tY_cX:3:lead_out:TakeProfit': 1,
}

#: The cells of the in-band grid where the committed plugin booked an exit
#: (or left it ambiguous) for a fire of a field the venue carried for none of
#: the run's writes, whichever side of a boundary it lies on: every write the
#: venue may have carried at the venue time of the fire, within the venue
#: clock bounds, took it off (another exit's write without it, a clear, a
#: flat or flipped position). Such a fire is no exit's (``'external'``).
__test_helper_BAND_NOT_CARRIED = frozenset({
    'hedge:both/one:vX:2:lead_in:StopLoss',
    'hedge:both/one:vX:2:lead_in:TakeProfit',
    'hedge:both/one:vX:2:lead_out:StopLoss',
    'hedge:both/one:vX:2:lead_out:TakeProfit',
    'hedge:both/one:vX_mX:2:lead_in:StopLoss',
    'hedge:both/one:vX_mX:2:lead_in:TakeProfit',
    'hedge:both/one:vX_mX:2:lead_out:StopLoss',
    'hedge:both/one:vX_mX:2:lead_out:TakeProfit',
    'hedge:both/one:vX_mX:3:flight:StopLoss',
    'hedge:both/one:vX_mX:3:flight:TakeProfit',
    'hedge:both/one:vX_mX:3:in_trail:StopLoss',
    'hedge:both/one:vX_mX:3:in_trail:TakeProfit',
    'hedge:both/one:vX_mX:3:lead_in:StopLoss',
    'hedge:both/one:vX_mX:3:lead_in:TakeProfit',
    'hedge:both/one:vX_mX:3:lead_out:StopLoss',
    'hedge:both/one:vX_mX:3:lead_out:TakeProfit',
    'hedge:both/one:vX_mX:3:post_answer:StopLoss',
    'hedge:both/one:vX_mX:3:post_answer:TakeProfit',
    'hedge:both/one:vX_mX:3:pre_send:StopLoss',
    'hedge:both/one:vX_mX:3:pre_send:TakeProfit',
    'net:X:vX_mX:1:lead_in:StopLoss',
    'net:X:vX_mX:1:lead_in:TakeProfit',
    'net:X:vX_mX:1:lead_out:StopLoss',
    'net:X:vX_mX:1:lead_out:TakeProfit',
    'net:X:wX_mX:1:lead_in:StopLoss',
    'net:X:wX_mX:1:lead_in:TakeProfit',
    'net:X:wX_mX:1:lead_out:StopLoss',
    'net:X:wX_mX:1:lead_out:TakeProfit',
    'net:XY:cX:2:lead_out:StopLoss',
    'net:XY:cX:2:lead_out:TakeProfit',
    'net:XY:cX_cY:2:lead_out:StopLoss',
    'net:XY:cX_cY:2:lead_out:TakeProfit',
    'net:XY:cX_cY:3:flight:StopLoss',
    'net:XY:cX_cY:3:flight:TakeProfit',
    'net:XY:cX_cY:3:in_trail:StopLoss',
    'net:XY:cX_cY:3:in_trail:TakeProfit',
    'net:XY:cX_cY:3:post_answer:StopLoss',
    'net:XY:cX_cY:3:post_answer:TakeProfit',
    'net:XY:cX_cY:3:pre_send:StopLoss',
    'net:XY:cX_cY:3:pre_send:TakeProfit',
    'net:XY:cY:2:lead_out:StopLoss',
    'net:XY:cY:2:lead_out:TakeProfit',
    'net:XY:dX:2:lead_out:StopLoss',
    'net:XY:dX_cY:2:lead_out:StopLoss',
    'net:XY:dX_cY:3:flight:StopLoss',
    'net:XY:dX_cY:3:in_trail:StopLoss',
    'net:XY:dX_cY:3:lead_out:TakeProfit',
    'net:XY:dX_cY:3:post_answer:StopLoss',
    'net:XY:dX_cY:3:pre_send:StopLoss',
    'net:XY:dY_cX:2:lead_out:StopLoss',
    'net:XY:dY_cX:3:flight:StopLoss',
    'net:XY:dY_cX:3:in_trail:StopLoss',
    'net:XY:dY_cX:3:lead_out:TakeProfit',
    'net:XY:dY_cX:3:post_answer:StopLoss',
    'net:XY:dY_cX:3:pre_send:StopLoss',
    'net:XY:fX:2:lead_out:StopLoss',
    'net:XY:fX:2:lead_out:TakeProfit',
    'net:XY:qX_cY:3:lead_out:StopLoss',
    'net:XY:qX_cY:3:lead_out:TakeProfit',
    'net:XY:rX_cY:3:lead_out:StopLoss',
    'net:XY:rX_cY:3:lead_out:TakeProfit',
    'net:XY:tX_cY:2:lead_out:StopLoss',
    'net:XY:tX_cY:2:lead_out:TakeProfit',
    'net:XY:tX_cY:3:flight:StopLoss',
    'net:XY:tX_cY:3:flight:TakeProfit',
    'net:XY:tX_cY:3:in_trail:StopLoss',
    'net:XY:tX_cY:3:in_trail:TakeProfit',
    'net:XY:tX_cY:3:post_answer:StopLoss',
    'net:XY:tX_cY:3:post_answer:TakeProfit',
    'net:XY:tX_cY:3:pre_send:StopLoss',
    'net:XY:tX_cY:3:pre_send:TakeProfit',
    'net:XY:tY_cX:2:lead_out:StopLoss',
    'net:XY:tY_cX:2:lead_out:TakeProfit',
    'net:XY:tY_cX:3:flight:StopLoss',
    'net:XY:tY_cX:3:flight:TakeProfit',
    'net:XY:tY_cX:3:in_trail:StopLoss',
    'net:XY:tY_cX:3:in_trail:TakeProfit',
    'net:XY:tY_cX:3:post_answer:StopLoss',
    'net:XY:tY_cX:3:post_answer:TakeProfit',
    'net:XY:tY_cX:3:pre_send:StopLoss',
    'net:XY:tY_cX:3:pre_send:TakeProfit',
    'net:XY:uX_nX:3:lead_out:StopLoss',
    'net:XY:uX_nX:3:lead_out:TakeProfit',
    'net:XY:uX_nY:3:lead_out:StopLoss',
    'net:XY:uX_nY:3:lead_out:TakeProfit',
    'net:XY:vX_mX:2:lead_in:StopLoss',
    'net:XY:vX_mX:2:lead_in:TakeProfit',
    'net:XY:vX_mX:2:lead_out:StopLoss',
    'net:XY:vX_mX:2:lead_out:TakeProfit',
    'net:XY:wX_mY:2:lead_in:StopLoss',
    'net:XY:wX_mY:2:lead_in:TakeProfit',
    'net:XY:wX_mY:2:lead_out:StopLoss',
    'net:XY:wX_mY:2:lead_out:TakeProfit',
    'net:XYZ:cX:3:lead_out:StopLoss',
    'net:XYZ:cX:3:lead_out:TakeProfit',
    'net:XYZ:cZ:3:lead_out:StopLoss',
    'net:XYZ:cZ:3:lead_out:TakeProfit',
    'net:XYZ:dX:3:lead_out:StopLoss',
    'net:XYZ:mX_cZ:4:lead_out:StopLoss',
    'net:XYZ:mX_cZ:4:lead_out:TakeProfit',
    'net:XYZ:tY:3:lead_out:StopLoss',
    'net:XYZ:tY:3:lead_out:TakeProfit',
    'net:YX:cX:2:lead_out:StopLoss',
    'net:YX:cX:2:lead_out:TakeProfit',
    'net:YX:cX_cY:2:lead_out:StopLoss',
    'net:YX:cX_cY:2:lead_out:TakeProfit',
    'net:YX:cX_cY:3:flight:StopLoss',
    'net:YX:cX_cY:3:flight:TakeProfit',
    'net:YX:cX_cY:3:in_trail:StopLoss',
    'net:YX:cX_cY:3:in_trail:TakeProfit',
    'net:YX:cX_cY:3:post_answer:StopLoss',
    'net:YX:cX_cY:3:post_answer:TakeProfit',
    'net:YX:cX_cY:3:pre_send:StopLoss',
    'net:YX:cX_cY:3:pre_send:TakeProfit',
    'net:YX:cY:2:lead_out:StopLoss',
    'net:YX:cY:2:lead_out:TakeProfit',
    'net:YX:dX:2:lead_out:StopLoss',
    'net:YX:dX_cY:2:lead_out:StopLoss',
    'net:YX:dX_cY:3:flight:StopLoss',
    'net:YX:dX_cY:3:in_trail:StopLoss',
    'net:YX:dX_cY:3:lead_out:TakeProfit',
    'net:YX:dX_cY:3:post_answer:StopLoss',
    'net:YX:dX_cY:3:pre_send:StopLoss',
    'net:YX:dY_cX:2:lead_out:StopLoss',
    'net:YX:dY_cX:3:flight:StopLoss',
    'net:YX:dY_cX:3:in_trail:StopLoss',
    'net:YX:dY_cX:3:lead_out:TakeProfit',
    'net:YX:dY_cX:3:post_answer:StopLoss',
    'net:YX:dY_cX:3:pre_send:StopLoss',
    'net:YX:fX:2:lead_out:StopLoss',
    'net:YX:fX:2:lead_out:TakeProfit',
    'net:YX:qX_cY:3:lead_out:StopLoss',
    'net:YX:qX_cY:3:lead_out:TakeProfit',
    'net:YX:rX_cY:3:lead_out:StopLoss',
    'net:YX:rX_cY:3:lead_out:TakeProfit',
    'net:YX:tX_cY:2:lead_out:StopLoss',
    'net:YX:tX_cY:2:lead_out:TakeProfit',
    'net:YX:tX_cY:3:flight:StopLoss',
    'net:YX:tX_cY:3:flight:TakeProfit',
    'net:YX:tX_cY:3:in_trail:StopLoss',
    'net:YX:tX_cY:3:in_trail:TakeProfit',
    'net:YX:tX_cY:3:post_answer:StopLoss',
    'net:YX:tX_cY:3:post_answer:TakeProfit',
    'net:YX:tX_cY:3:pre_send:StopLoss',
    'net:YX:tX_cY:3:pre_send:TakeProfit',
    'net:YX:tY_cX:2:lead_out:StopLoss',
    'net:YX:tY_cX:2:lead_out:TakeProfit',
    'net:YX:tY_cX:3:flight:StopLoss',
    'net:YX:tY_cX:3:flight:TakeProfit',
    'net:YX:tY_cX:3:in_trail:StopLoss',
    'net:YX:tY_cX:3:in_trail:TakeProfit',
    'net:YX:tY_cX:3:post_answer:StopLoss',
    'net:YX:tY_cX:3:post_answer:TakeProfit',
    'net:YX:tY_cX:3:pre_send:StopLoss',
    'net:YX:tY_cX:3:pre_send:TakeProfit',
    'net:YX:uX_nX:3:lead_out:StopLoss',
    'net:YX:uX_nX:3:lead_out:TakeProfit',
    'net:YX:uX_nY:3:lead_out:StopLoss',
    'net:YX:uX_nY:3:lead_out:TakeProfit',
    'net:YX:vX_mX:2:lead_in:StopLoss',
    'net:YX:vX_mX:2:lead_in:TakeProfit',
    'net:YX:vX_mX:2:lead_out:StopLoss',
    'net:YX:vX_mX:2:lead_out:TakeProfit',
    'net:YX:wX_mY:2:lead_in:StopLoss',
    'net:YX:wX_mY:2:lead_in:TakeProfit',
    'net:YX:wX_mY:2:lead_out:StopLoss',
    'net:YX:wX_mY:2:lead_out:TakeProfit',
})

#: The cells of the in-band grid delivered immediately before the write
#: their boundary belongs to left (or was journalled): the venue reported the
#: execution before it can have taken that write, so it lies before the
#: boundary, and the working tree books what the committed plugin booked
#: then (:data:`__test_helper_BAND_HEAD`).
__test_helper_BAND_DELIVERED_BEFORE_THE_WRITE = frozenset({
    'hedge:both/one:-:0:in_trail:StopLoss',
    'hedge:both/one:-:0:in_trail:TakeProfit',
    'hedge:both/one:-:1:in_trail:StopLoss',
    'hedge:both/one:-:1:in_trail:TakeProfit',
    'hedge:both/one:cX_cY:0:in_trail:StopLoss',
    'hedge:both/one:cX_cY:0:in_trail:TakeProfit',
    'hedge:both/one:cX_cY:1:in_trail:StopLoss',
    'hedge:both/one:cX_cY:1:in_trail:TakeProfit',
    'hedge:both/one:dX:0:in_trail:StopLoss',
    'hedge:both/one:dX:0:in_trail:TakeProfit',
    'hedge:both/one:dX:1:in_trail:StopLoss',
    'hedge:both/one:dX:1:in_trail:TakeProfit',
    'hedge:both/one:dX:2:in_trail:StopLoss',
    'hedge:both/one:dX_sX:0:in_trail:StopLoss',
    'hedge:both/one:dX_sX:0:in_trail:TakeProfit',
    'hedge:both/one:dX_sX:1:in_trail:StopLoss',
    'hedge:both/one:dX_sX:1:in_trail:TakeProfit',
    'hedge:both/one:dX_sX:2:in_trail:StopLoss',
    'hedge:both/one:dX_sX:3:in_trail:StopLoss',
    'hedge:both/one:dY_cX:0:in_trail:StopLoss',
    'hedge:both/one:dY_cX:0:in_trail:TakeProfit',
    'hedge:both/one:dY_cX:1:in_trail:StopLoss',
    'hedge:both/one:dY_cX:1:in_trail:TakeProfit',
    'hedge:both/one:dY_cX:2:in_trail:StopLoss',
    'hedge:both/one:mX:0:in_trail:StopLoss',
    'hedge:both/one:mX:0:in_trail:TakeProfit',
    'hedge:both/one:mX:1:in_trail:StopLoss',
    'hedge:both/one:mX:1:in_trail:TakeProfit',
    'hedge:both/one:vX:0:in_trail:StopLoss',
    'hedge:both/one:vX:0:in_trail:TakeProfit',
    'hedge:both/one:vX:1:in_trail:StopLoss',
    'hedge:both/one:vX:1:in_trail:TakeProfit',
    'hedge:both/one:vX_mX:0:in_trail:StopLoss',
    'hedge:both/one:vX_mX:0:in_trail:TakeProfit',
    'hedge:both/one:vX_mX:1:in_trail:StopLoss',
    'hedge:both/one:vX_mX:1:in_trail:TakeProfit',
    'hedge:both/two:-:0:in_trail:StopLoss',
    'hedge:both/two:-:0:in_trail:TakeProfit',
    'hedge:both/two:-:1:in_trail:StopLoss',
    'hedge:both/two:-:1:in_trail:TakeProfit',
    'hedge:both/two:cX_cY:0:in_trail:StopLoss',
    'hedge:both/two:cX_cY:0:in_trail:TakeProfit',
    'hedge:both/two:cX_cY:1:in_trail:StopLoss',
    'hedge:both/two:cX_cY:1:in_trail:TakeProfit',
    'hedge:both/two:dX:0:in_trail:StopLoss',
    'hedge:both/two:dX:0:in_trail:TakeProfit',
    'hedge:both/two:dX:1:in_trail:StopLoss',
    'hedge:both/two:dX:1:in_trail:TakeProfit',
    'hedge:both/two:dX:2:in_trail:StopLoss',
    'hedge:both/two:dX_sX:0:in_trail:StopLoss',
    'hedge:both/two:dX_sX:0:in_trail:TakeProfit',
    'hedge:both/two:dX_sX:1:in_trail:StopLoss',
    'hedge:both/two:dX_sX:1:in_trail:TakeProfit',
    'hedge:both/two:dX_sX:2:in_trail:StopLoss',
    'hedge:both/two:dX_sX:3:in_trail:StopLoss',
    'hedge:both/two:dY_cX:0:in_trail:StopLoss',
    'hedge:both/two:dY_cX:0:in_trail:TakeProfit',
    'hedge:both/two:dY_cX:1:in_trail:StopLoss',
    'hedge:both/two:dY_cX:1:in_trail:TakeProfit',
    'hedge:both/two:dY_cX:2:in_trail:StopLoss',
    'hedge:both/two:mX:0:in_trail:StopLoss',
    'hedge:both/two:mX:0:in_trail:TakeProfit',
    'hedge:both/two:mX:1:in_trail:StopLoss',
    'hedge:both/two:mX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:-:0:in_trail:StopLoss',
    'hedge:both_tp/one:-:0:in_trail:TakeProfit',
    'hedge:both_tp/one:-:1:in_trail:TakeProfit',
    'hedge:both_tp/one:cX_cY:0:in_trail:StopLoss',
    'hedge:both_tp/one:cX_cY:0:in_trail:TakeProfit',
    'hedge:both_tp/one:cX_cY:1:in_trail:TakeProfit',
    'hedge:both_tp/one:dX:0:in_trail:StopLoss',
    'hedge:both_tp/one:dX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:dX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:dX_sX:0:in_trail:StopLoss',
    'hedge:both_tp/one:dX_sX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:dX_sX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:dX_sX:3:in_trail:StopLoss',
    'hedge:both_tp/one:dY_cX:0:in_trail:StopLoss',
    'hedge:both_tp/one:dY_cX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:dY_cX:1:in_trail:TakeProfit',
    'hedge:both_tp/one:mX:0:in_trail:StopLoss',
    'hedge:both_tp/one:mX:0:in_trail:TakeProfit',
    'hedge:both_tp/one:mX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:-:0:in_trail:StopLoss',
    'hedge:both_tp/two:-:0:in_trail:TakeProfit',
    'hedge:both_tp/two:-:1:in_trail:TakeProfit',
    'hedge:both_tp/two:cX_cY:0:in_trail:StopLoss',
    'hedge:both_tp/two:cX_cY:0:in_trail:TakeProfit',
    'hedge:both_tp/two:cX_cY:1:in_trail:TakeProfit',
    'hedge:both_tp/two:dX:0:in_trail:StopLoss',
    'hedge:both_tp/two:dX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:dX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:dX_sX:0:in_trail:StopLoss',
    'hedge:both_tp/two:dX_sX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:dX_sX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:dX_sX:3:in_trail:StopLoss',
    'hedge:both_tp/two:dY_cX:0:in_trail:StopLoss',
    'hedge:both_tp/two:dY_cX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:dY_cX:1:in_trail:TakeProfit',
    'hedge:both_tp/two:mX:0:in_trail:StopLoss',
    'hedge:both_tp/two:mX:0:in_trail:TakeProfit',
    'hedge:both_tp/two:mX:1:in_trail:TakeProfit',
    'hedge:three/one:-:0:in_trail:StopLoss',
    'hedge:three/one:-:0:in_trail:TakeProfit',
    'hedge:three/one:-:1:in_trail:StopLoss',
    'hedge:three/one:-:2:in_trail:StopLoss',
    'hedge:three/one:-:2:in_trail:TakeProfit',
    'hedge:three/one:cZ:0:in_trail:StopLoss',
    'hedge:three/one:cZ:0:in_trail:TakeProfit',
    'hedge:three/one:cZ:1:in_trail:StopLoss',
    'hedge:three/one:cZ:2:in_trail:StopLoss',
    'hedge:three/one:cZ:2:in_trail:TakeProfit',
    'hedge:three/one:dX:0:in_trail:StopLoss',
    'hedge:three/one:dX:0:in_trail:TakeProfit',
    'hedge:three/one:dX:1:in_trail:StopLoss',
    'hedge:three/one:dX:2:in_trail:StopLoss',
    'hedge:three/one:dX:2:in_trail:TakeProfit',
    'hedge:three/one:dX:3:in_trail:StopLoss',
    'hedge:three/one:pZ:0:in_trail:StopLoss',
    'hedge:three/one:pZ:0:in_trail:TakeProfit',
    'hedge:three/one:pZ:1:in_trail:StopLoss',
    'hedge:three/one:pZ:2:in_trail:StopLoss',
    'hedge:three/one:pZ:2:in_trail:TakeProfit',
    'hedge:three/one:pZ:3:in_trail:TakeProfit',
    'hedge:three/one:pZ_cX:0:in_trail:StopLoss',
    'hedge:three/one:pZ_cX:0:in_trail:TakeProfit',
    'hedge:three/one:pZ_cX:1:in_trail:StopLoss',
    'hedge:three/one:pZ_cX:2:in_trail:StopLoss',
    'hedge:three/one:pZ_cX:2:in_trail:TakeProfit',
    'hedge:three/one:pZ_cX:3:in_trail:TakeProfit',
    'hedge:tp_sl/one:-:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:-:1:in_trail:StopLoss',
    'hedge:tp_sl/one:cX_cY:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:cX_cY:1:in_trail:StopLoss',
    'hedge:tp_sl/one:dX:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:dX:1:in_trail:StopLoss',
    'hedge:tp_sl/one:dY_cX:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:dY_cX:1:in_trail:StopLoss',
    'hedge:tp_sl/one:mX:0:in_trail:TakeProfit',
    'hedge:tp_sl/one:mX:1:in_trail:StopLoss',
    'hedge:tp_sl/two:-:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:-:1:in_trail:StopLoss',
    'hedge:tp_sl/two:cX_cY:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:cX_cY:1:in_trail:StopLoss',
    'hedge:tp_sl/two:dX:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:dX:1:in_trail:StopLoss',
    'hedge:tp_sl/two:dY_cX:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:dY_cX:1:in_trail:StopLoss',
    'hedge:tp_sl/two:mX:0:in_trail:TakeProfit',
    'hedge:tp_sl/two:mX:1:in_trail:StopLoss',
    'net:X:-:0:in_trail:StopLoss',
    'net:X:-:0:in_trail:TakeProfit',
    'net:X:cX:0:in_trail:StopLoss',
    'net:X:cX:0:in_trail:TakeProfit',
    'net:X:dX:0:in_trail:StopLoss',
    'net:X:dX:0:in_trail:TakeProfit',
    'net:X:fX:0:in_trail:StopLoss',
    'net:X:fX:0:in_trail:TakeProfit',
    'net:X:fX_mX:0:in_trail:StopLoss',
    'net:X:fX_mX:0:in_trail:TakeProfit',
    'net:X:fX_mX:2:in_trail:StopLoss',
    'net:X:fX_mX:2:in_trail:TakeProfit',
    'net:X:mX:0:in_trail:StopLoss',
    'net:X:mX:0:in_trail:TakeProfit',
    'net:X:uX_nX:0:in_trail:StopLoss',
    'net:X:uX_nX:0:in_trail:TakeProfit',
    'net:X:vX_mX:0:in_trail:StopLoss',
    'net:X:vX_mX:0:in_trail:TakeProfit',
    'net:X:wX_mX:0:in_trail:StopLoss',
    'net:X:wX_mX:0:in_trail:TakeProfit',
    'net:XY:-:0:in_trail:StopLoss',
    'net:XY:-:0:in_trail:TakeProfit',
    'net:XY:-:1:in_trail:StopLoss',
    'net:XY:-:1:in_trail:TakeProfit',
    'net:XY:cX:0:in_trail:StopLoss',
    'net:XY:cX:0:in_trail:TakeProfit',
    'net:XY:cX:1:in_trail:StopLoss',
    'net:XY:cX:1:in_trail:TakeProfit',
    'net:XY:cX_cY:0:in_trail:StopLoss',
    'net:XY:cX_cY:0:in_trail:TakeProfit',
    'net:XY:cX_cY:1:in_trail:StopLoss',
    'net:XY:cX_cY:1:in_trail:TakeProfit',
    'net:XY:cY:0:in_trail:StopLoss',
    'net:XY:cY:0:in_trail:TakeProfit',
    'net:XY:cY:1:in_trail:StopLoss',
    'net:XY:cY:1:in_trail:TakeProfit',
    'net:XY:dX:0:in_trail:StopLoss',
    'net:XY:dX:0:in_trail:TakeProfit',
    'net:XY:dX:1:in_trail:StopLoss',
    'net:XY:dX:1:in_trail:TakeProfit',
    'net:XY:dX_cY:0:in_trail:StopLoss',
    'net:XY:dX_cY:0:in_trail:TakeProfit',
    'net:XY:dX_cY:1:in_trail:StopLoss',
    'net:XY:dX_cY:1:in_trail:TakeProfit',
    'net:XY:dY_cX:0:in_trail:StopLoss',
    'net:XY:dY_cX:0:in_trail:TakeProfit',
    'net:XY:dY_cX:1:in_trail:StopLoss',
    'net:XY:dY_cX:1:in_trail:TakeProfit',
    'net:XY:fX:0:in_trail:StopLoss',
    'net:XY:fX:0:in_trail:TakeProfit',
    'net:XY:fX:1:in_trail:StopLoss',
    'net:XY:fX:1:in_trail:TakeProfit',
    'net:XY:qX_cY:0:in_trail:StopLoss',
    'net:XY:qX_cY:0:in_trail:TakeProfit',
    'net:XY:qX_cY:1:in_trail:StopLoss',
    'net:XY:qX_cY:1:in_trail:TakeProfit',
    'net:XY:rX_cY:0:in_trail:StopLoss',
    'net:XY:rX_cY:0:in_trail:TakeProfit',
    'net:XY:rX_cY:1:in_trail:StopLoss',
    'net:XY:rX_cY:1:in_trail:TakeProfit',
    'net:XY:tX_cY:0:in_trail:StopLoss',
    'net:XY:tX_cY:0:in_trail:TakeProfit',
    'net:XY:tX_cY:1:in_trail:StopLoss',
    'net:XY:tX_cY:1:in_trail:TakeProfit',
    'net:XY:tY_cX:0:in_trail:StopLoss',
    'net:XY:tY_cX:0:in_trail:TakeProfit',
    'net:XY:tY_cX:1:in_trail:StopLoss',
    'net:XY:tY_cX:1:in_trail:TakeProfit',
    'net:XY:uX_nX:0:in_trail:StopLoss',
    'net:XY:uX_nX:0:in_trail:TakeProfit',
    'net:XY:uX_nX:1:in_trail:StopLoss',
    'net:XY:uX_nX:1:in_trail:TakeProfit',
    'net:XY:uX_nY:0:in_trail:StopLoss',
    'net:XY:uX_nY:0:in_trail:TakeProfit',
    'net:XY:uX_nY:1:in_trail:StopLoss',
    'net:XY:uX_nY:1:in_trail:TakeProfit',
    'net:XY:vX_mX:0:in_trail:StopLoss',
    'net:XY:vX_mX:0:in_trail:TakeProfit',
    'net:XY:vX_mX:1:in_trail:StopLoss',
    'net:XY:vX_mX:1:in_trail:TakeProfit',
    'net:XY:wX_mY:0:in_trail:StopLoss',
    'net:XY:wX_mY:0:in_trail:TakeProfit',
    'net:XY:wX_mY:1:in_trail:StopLoss',
    'net:XY:wX_mY:1:in_trail:TakeProfit',
    'net:XYZ:-:0:in_trail:StopLoss',
    'net:XYZ:-:0:in_trail:TakeProfit',
    'net:XYZ:-:1:in_trail:StopLoss',
    'net:XYZ:-:1:in_trail:TakeProfit',
    'net:XYZ:-:2:in_trail:StopLoss',
    'net:XYZ:-:2:in_trail:TakeProfit',
    'net:XYZ:cX:0:in_trail:StopLoss',
    'net:XYZ:cX:0:in_trail:TakeProfit',
    'net:XYZ:cX:1:in_trail:StopLoss',
    'net:XYZ:cX:1:in_trail:TakeProfit',
    'net:XYZ:cX:2:in_trail:StopLoss',
    'net:XYZ:cX:2:in_trail:TakeProfit',
    'net:XYZ:cZ:0:in_trail:StopLoss',
    'net:XYZ:cZ:0:in_trail:TakeProfit',
    'net:XYZ:cZ:1:in_trail:StopLoss',
    'net:XYZ:cZ:1:in_trail:TakeProfit',
    'net:XYZ:cZ:2:in_trail:StopLoss',
    'net:XYZ:cZ:2:in_trail:TakeProfit',
    'net:XYZ:dX:0:in_trail:StopLoss',
    'net:XYZ:dX:0:in_trail:TakeProfit',
    'net:XYZ:dX:1:in_trail:StopLoss',
    'net:XYZ:dX:1:in_trail:TakeProfit',
    'net:XYZ:dX:2:in_trail:StopLoss',
    'net:XYZ:dX:2:in_trail:TakeProfit',
    'net:XYZ:mX_cZ:0:in_trail:StopLoss',
    'net:XYZ:mX_cZ:0:in_trail:TakeProfit',
    'net:XYZ:mX_cZ:1:in_trail:StopLoss',
    'net:XYZ:mX_cZ:1:in_trail:TakeProfit',
    'net:XYZ:mX_cZ:2:in_trail:StopLoss',
    'net:XYZ:mX_cZ:2:in_trail:TakeProfit',
    'net:XYZ:tY:0:in_trail:StopLoss',
    'net:XYZ:tY:0:in_trail:TakeProfit',
    'net:XYZ:tY:1:in_trail:StopLoss',
    'net:XYZ:tY:1:in_trail:TakeProfit',
    'net:XYZ:tY:2:in_trail:StopLoss',
    'net:XYZ:tY:2:in_trail:TakeProfit',
    'net:YX:-:0:in_trail:StopLoss',
    'net:YX:-:0:in_trail:TakeProfit',
    'net:YX:-:1:in_trail:StopLoss',
    'net:YX:-:1:in_trail:TakeProfit',
    'net:YX:cX:0:in_trail:StopLoss',
    'net:YX:cX:0:in_trail:TakeProfit',
    'net:YX:cX:1:in_trail:StopLoss',
    'net:YX:cX:1:in_trail:TakeProfit',
    'net:YX:cX_cY:0:in_trail:StopLoss',
    'net:YX:cX_cY:0:in_trail:TakeProfit',
    'net:YX:cX_cY:1:in_trail:StopLoss',
    'net:YX:cX_cY:1:in_trail:TakeProfit',
    'net:YX:cY:0:in_trail:StopLoss',
    'net:YX:cY:0:in_trail:TakeProfit',
    'net:YX:cY:1:in_trail:StopLoss',
    'net:YX:cY:1:in_trail:TakeProfit',
    'net:YX:dX:0:in_trail:StopLoss',
    'net:YX:dX:0:in_trail:TakeProfit',
    'net:YX:dX:1:in_trail:StopLoss',
    'net:YX:dX:1:in_trail:TakeProfit',
    'net:YX:dX_cY:0:in_trail:StopLoss',
    'net:YX:dX_cY:0:in_trail:TakeProfit',
    'net:YX:dX_cY:1:in_trail:StopLoss',
    'net:YX:dX_cY:1:in_trail:TakeProfit',
    'net:YX:dY_cX:0:in_trail:StopLoss',
    'net:YX:dY_cX:0:in_trail:TakeProfit',
    'net:YX:dY_cX:1:in_trail:StopLoss',
    'net:YX:dY_cX:1:in_trail:TakeProfit',
    'net:YX:fX:0:in_trail:StopLoss',
    'net:YX:fX:0:in_trail:TakeProfit',
    'net:YX:fX:1:in_trail:StopLoss',
    'net:YX:fX:1:in_trail:TakeProfit',
    'net:YX:qX_cY:0:in_trail:StopLoss',
    'net:YX:qX_cY:0:in_trail:TakeProfit',
    'net:YX:qX_cY:1:in_trail:StopLoss',
    'net:YX:qX_cY:1:in_trail:TakeProfit',
    'net:YX:rX_cY:0:in_trail:StopLoss',
    'net:YX:rX_cY:0:in_trail:TakeProfit',
    'net:YX:rX_cY:1:in_trail:StopLoss',
    'net:YX:rX_cY:1:in_trail:TakeProfit',
    'net:YX:tX_cY:0:in_trail:StopLoss',
    'net:YX:tX_cY:0:in_trail:TakeProfit',
    'net:YX:tX_cY:1:in_trail:StopLoss',
    'net:YX:tX_cY:1:in_trail:TakeProfit',
    'net:YX:tY_cX:0:in_trail:StopLoss',
    'net:YX:tY_cX:0:in_trail:TakeProfit',
    'net:YX:tY_cX:1:in_trail:StopLoss',
    'net:YX:tY_cX:1:in_trail:TakeProfit',
    'net:YX:uX_nX:0:in_trail:StopLoss',
    'net:YX:uX_nX:0:in_trail:TakeProfit',
    'net:YX:uX_nX:1:in_trail:StopLoss',
    'net:YX:uX_nX:1:in_trail:TakeProfit',
    'net:YX:uX_nY:0:in_trail:StopLoss',
    'net:YX:uX_nY:0:in_trail:TakeProfit',
    'net:YX:uX_nY:1:in_trail:StopLoss',
    'net:YX:uX_nY:1:in_trail:TakeProfit',
    'net:YX:vX_mX:0:in_trail:StopLoss',
    'net:YX:vX_mX:0:in_trail:TakeProfit',
    'net:YX:vX_mX:1:in_trail:StopLoss',
    'net:YX:vX_mX:1:in_trail:TakeProfit',
    'net:YX:wX_mY:0:in_trail:StopLoss',
    'net:YX:wX_mY:0:in_trail:TakeProfit',
    'net:YX:wX_mY:1:in_trail:StopLoss',
    'net:YX:wX_mY:1:in_trail:TakeProfit',
})

#: The cells of the in-band grid delivered immediately while the write
#: changing the fired field's declaration was in flight: its outcome is not
#: known yet, so neither side is impossible, and the fire is ambiguous.
__test_helper_BAND_DELIVERED_IN_FLIGHT = frozenset({
    'hedge:both_tp/one:dX:2:flight:StopLoss',
    'hedge:both_tp/one:dX:2:pre_send:StopLoss',
    'hedge:both_tp/one:dX_sX:2:flight:StopLoss',
    'hedge:both_tp/one:dX_sX:2:pre_send:StopLoss',
    'hedge:both_tp/one:dX_sX:3:flight:StopLoss',
    'hedge:both_tp/one:dX_sX:3:pre_send:StopLoss',
    'hedge:both_tp/two:dX:2:flight:StopLoss',
    'hedge:both_tp/two:dX:2:pre_send:StopLoss',
    'hedge:both_tp/two:dX_sX:2:flight:StopLoss',
    'hedge:both_tp/two:dX_sX:2:pre_send:StopLoss',
    'hedge:both_tp/two:dX_sX:3:flight:StopLoss',
    'hedge:both_tp/two:dX_sX:3:pre_send:StopLoss',
    'hedge:tp_sl/one:dY_cX:2:flight:StopLoss',
    'hedge:tp_sl/one:dY_cX:2:pre_send:StopLoss',
    'hedge:tp_sl/two:dY_cX:2:flight:StopLoss',
    'hedge:tp_sl/two:dY_cX:2:pre_send:StopLoss',
    'net:X:dX:1:flight:StopLoss',
    'net:X:dX:1:pre_send:StopLoss',
    'net:XY:dX:2:flight:StopLoss',
    'net:XY:dX:2:pre_send:StopLoss',
    'net:XY:dX_cY:2:flight:StopLoss',
    'net:XY:dX_cY:2:pre_send:StopLoss',
    'net:XY:dY_cX:2:flight:StopLoss',
    'net:XY:dY_cX:2:pre_send:StopLoss',
    'net:XYZ:dX:3:flight:StopLoss',
    'net:XYZ:dX:3:pre_send:StopLoss',
    'net:YX:dX:2:flight:StopLoss',
    'net:YX:dX:2:pre_send:StopLoss',
    'net:YX:dX_cY:2:flight:StopLoss',
    'net:YX:dX_cY:2:pre_send:StopLoss',
    'net:YX:dY_cX:2:flight:StopLoss',
    'net:YX:dY_cX:2:pre_send:StopLoss',
})

#: The cells of the in-band grid delivered immediately before the run's
#: write that re-attached an exit after the venue proved the position bare (a
#: flat or flipped view): the venue reported the execution before that write
#: left, and carried none of the run's fields by then. No exit's
#: (``'external'``), where the committed plugin booked the rows the view did
#: not release.
__test_helper_BAND_DELIVERED_BEFORE_THE_REATTACH = frozenset({
    'net:X:vX_mX:2:in_trail:StopLoss',
    'net:X:vX_mX:2:in_trail:TakeProfit',
    'net:X:wX_mX:2:in_trail:StopLoss',
    'net:X:wX_mX:2:in_trail:TakeProfit',
    'net:XY:vX_mX:3:in_trail:StopLoss',
    'net:XY:vX_mX:3:in_trail:TakeProfit',
    'net:XY:wX_mY:3:in_trail:StopLoss',
    'net:XY:wX_mY:3:in_trail:TakeProfit',
    'net:YX:vX_mX:3:in_trail:StopLoss',
    'net:YX:vX_mX:3:in_trail:TakeProfit',
    'net:YX:wX_mY:3:in_trail:StopLoss',
    'net:YX:wX_mY:3:in_trail:TakeProfit',
})


@pytest.mark.parametrize('delivery', ['immediate', 'late', 'adoption'])
@pytest.mark.parametrize('sequence', __test_helper_band_sequences())
def __test_bybit_stop_fires_around_each_write_are_booked_as_the_committed_plugin_did_on_execution__(
        tmp_path, monkeypatch, sequence, delivery):
    """Around every write, a fire is booked as the committed plugin booked it when it executed.

    The in-band grid of :func:`__test_helper_band_run`: two and three
    netting trail exits, one alone, hedge exits of fixed and of changing
    fields, of one entry and of two, and three hedge exits, with fires
    stamped within the venue clock bounds of every write, delivered
    immediately, late or by restart adoption. Outside the venue clock bound
    of every membership boundary the verdict is the committed plugin's when
    it judged the fire the moment it executed (:data:`__test_helper_BAND_HEAD`).
    Within one (:data:`__test_helper_BAND_SIDES`) it is the committed
    plugin's booking on both sides when they agree; otherwise ambiguous
    before a row's writing (:data:`__test_helper_BAND_WRITING`), the booking
    of the one side the run's writes can have carried the field on
    (:data:`__test_helper_BAND_POSSIBLE_SIDE`), else ambiguous. A fire of a
    field the run carried on no side is no exit's
    (:data:`__test_helper_BAND_NOT_CARRIED`). Delivered immediately, a fire
    reported before the boundary's write left lies before it
    (:data:`__test_helper_BAND_DELIVERED_BEFORE_THE_WRITE`,
    :data:`__test_helper_BAND_DELIVERED_BEFORE_THE_REATTACH`), and one
    reported while that write is in flight is ambiguous
    (:data:`__test_helper_BAND_DELIVERED_IN_FLIGHT`).
    """
    with monkeypatch.context() as dry:
        timings = __test_helper_band_run(tmp_path, dry, sequence, 'dry')
    verdicts = __test_helper_band_run(tmp_path, monkeypatch, sequence, delivery, timings)
    mode, config, ops = sequence.split(':')
    prefix = f"{mode}:{config}:{ops or '-'}:"
    expected = {}
    for cell, booked in __test_helper_BAND_HEAD.items():
        if not cell.startswith(prefix):
            continue
        before, after = __test_helper_BAND_SIDES.get(cell, (booked, booked))
        if delivery == 'immediate' and cell in __test_helper_BAND_DELIVERED_BEFORE_THE_WRITE:
            pass
        elif delivery == 'immediate' and cell in __test_helper_BAND_DELIVERED_IN_FLIGHT:
            booked = 'ambiguous'
        elif delivery == 'immediate' and cell in __test_helper_BAND_DELIVERED_BEFORE_THE_REATTACH:
            booked = 'external'
        elif cell in __test_helper_BAND_NOT_CARRIED:
            booked = 'external'
        elif before == after:
            booked = before
        elif cell in __test_helper_BAND_POSSIBLE_SIDE and cell not in __test_helper_BAND_WRITING:
            booked = (before, after)[__test_helper_BAND_POSSIBLE_SIDE[cell]]
        else:
            booked = 'ambiguous'
        expected[cell] = booked

    assert verdicts == expected


#: The committed plugin's booking of every cell of the quick in-band grid
#: (:func:`__test_helper_quick_band_sequences`) in each state of the venue the
#: fire's clock window spans, in order: from the state after the newest write
#: the venue surely took by the execution (answered no later than the
#: execution minus :data:`~pynecore_bybit.helpers.VENUE_CLOCK_LEAD_MAX_MS`;
#: ``'external'`` before any) to the state after the newest one it may have
#: taken (sent no later than the execution plus
#: :data:`~pynecore_bybit.helpers.VENUE_CLOCK_TRAIL_MAX_MS`), each judged by
#: the committed plugin with the fire delivered right after that state's step
#: (taken from runs of it on the same grid).
__test_helper_QUICK_BAND_STATES = {
    'hedge:apart/one:AY_cX_AZ_CY:0:flight:StopLoss': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:0:flight:TakeProfit': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:0:lead_in:StopLoss': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:0:lead_in:TakeProfit': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:0:lead_out:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:0:lead_out:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:0:post_answer:StopLoss': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:0:post_answer:TakeProfit': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:0:pre_send:StopLoss': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:0:pre_send:TakeProfit': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:flight:StopLoss': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:flight:TakeProfit': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:in_trail:StopLoss': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:1:in_trail:TakeProfit': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:1:lead_in:StopLoss': ('X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:lead_in:TakeProfit': ('X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:lead_out:StopLoss': ('X=0.02 Y=0.02',),
    'hedge:apart/one:AY_cX_AZ_CY:1:lead_out:TakeProfit': ('X=0.02 Y=0.02',),
    'hedge:apart/one:AY_cX_AZ_CY:1:post_answer:StopLoss': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:post_answer:TakeProfit':
        ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:pre_send:StopLoss': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:1:pre_send:TakeProfit': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:2:flight:StopLoss': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:2:flight:TakeProfit': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:2:in_trail:TakeProfit': ('X=0.02 Y=0.02', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:2:lead_in:StopLoss':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:2:lead_in:TakeProfit':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:2:lead_out:StopLoss': ('Y=0.02', 'ambiguous', 'Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:2:lead_out:TakeProfit': ('Y=0.02', 'ambiguous', 'Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:2:post_answer:StopLoss': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:2:post_answer:TakeProfit': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:2:pre_send:StopLoss': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:2:pre_send:TakeProfit': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:3:flight:StopLoss': ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:3:flight:TakeProfit':
        ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:3:in_trail:StopLoss': ('ambiguous', 'Y=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:3:in_trail:TakeProfit': ('ambiguous', 'Y=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:3:lead_in:StopLoss': ('Y=0.04', 'Y=0.02 Z=0.02', 'Z=0.04'),
    'hedge:apart/one:AY_cX_AZ_CY:3:lead_in:TakeProfit': ('Y=0.04', 'Y=0.02 Z=0.02', 'Z=0.04'),
    'hedge:apart/one:AY_cX_AZ_CY:3:lead_out:StopLoss': ('Y=0.02 Z=0.02', 'Z=0.04'),
    'hedge:apart/one:AY_cX_AZ_CY:3:lead_out:TakeProfit': ('Y=0.02 Z=0.02', 'Z=0.04'),
    'hedge:apart/one:AY_cX_AZ_CY:3:post_answer:StopLoss':
        ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:3:post_answer:TakeProfit':
        ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:3:pre_send:StopLoss':
        ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:3:pre_send:TakeProfit':
        ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:4:flight:StopLoss':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:4:flight:TakeProfit':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:4:in_trail:StopLoss':
        ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:4:in_trail:TakeProfit':
        ('X=0.02 Y=0.02', 'Y=0.04', 'Y=0.02 Z=0.02', 'Y=0.02 Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:4:lead_in:StopLoss': ('ambiguous', 'Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:4:lead_in:TakeProfit': ('ambiguous', 'Z=0.02'),
    'hedge:apart/one:AY_cX_AZ_CY:4:lead_out:StopLoss': ('Z=0.02',),
    'hedge:apart/one:AY_cX_AZ_CY:4:lead_out:TakeProfit': ('Z=0.02',),
    'hedge:apart/one:AY_cX_AZ_CY:4:post_answer:StopLoss':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:4:post_answer:TakeProfit':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:4:pre_send:StopLoss':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_AZ_CY:4:pre_send:TakeProfit':
        ('ambiguous', 'Y=0.02', 'ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:0:flight:StopLoss': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:0:flight:TakeProfit': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:0:lead_in:StopLoss': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:0:lead_in:TakeProfit': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:0:lead_out:StopLoss': ('X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:0:lead_out:TakeProfit': ('X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:0:post_answer:StopLoss': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:0:post_answer:TakeProfit': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:0:pre_send:StopLoss': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:0:pre_send:TakeProfit': ('external', 'X=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:flight:StopLoss': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:flight:TakeProfit': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:in_trail:StopLoss': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:1:in_trail:TakeProfit': ('external', 'X=0.02', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:1:lead_in:StopLoss': ('X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:lead_in:TakeProfit': ('X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:lead_out:StopLoss': ('X=0.02 Y=0.02',),
    'hedge:apart/one:AY_cX_CY_AZ:1:lead_out:TakeProfit': ('X=0.02 Y=0.02',),
    'hedge:apart/one:AY_cX_CY_AZ:1:post_answer:StopLoss': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:post_answer:TakeProfit':
        ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:pre_send:StopLoss': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:1:pre_send:TakeProfit': ('external', 'X=0.04', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:2:flight:StopLoss': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:2:flight:TakeProfit': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:2:in_trail:StopLoss': ('X=0.02 Y=0.02', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:2:in_trail:TakeProfit': ('X=0.02 Y=0.02', 'X=0.02 Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:2:lead_in:StopLoss':
        ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:2:lead_in:TakeProfit':
        ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:2:lead_out:StopLoss': ('Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:2:lead_out:TakeProfit': ('Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:2:post_answer:StopLoss': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:2:post_answer:TakeProfit': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:2:pre_send:StopLoss': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:2:pre_send:TakeProfit': ('ambiguous', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:3:flight:StopLoss': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:flight:TakeProfit': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:in_trail:StopLoss': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:in_trail:TakeProfit': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:lead_in:StopLoss': ('Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:lead_in:TakeProfit': ('Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:lead_out:StopLoss': ('external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:lead_out:TakeProfit': ('external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:post_answer:StopLoss': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:post_answer:TakeProfit': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:pre_send:StopLoss': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:3:pre_send:TakeProfit': ('ambiguous', 'Y=0.02', 'Y=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:flight:StopLoss': ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:flight:TakeProfit':
        ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:in_trail:StopLoss':
        ('ambiguous', 'Y=0.02', 'external', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:4:in_trail:TakeProfit':
        ('ambiguous', 'Y=0.02', 'external', 'ambiguous'),
    'hedge:apart/one:AY_cX_CY_AZ:4:lead_in:StopLoss': ('external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:lead_in:TakeProfit': ('external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:lead_out:StopLoss': ('Z=0.02',),
    'hedge:apart/one:AY_cX_CY_AZ:4:lead_out:TakeProfit': ('Z=0.02',),
    'hedge:apart/one:AY_cX_CY_AZ:4:post_answer:StopLoss':
        ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:post_answer:TakeProfit':
        ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:pre_send:StopLoss':
        ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'hedge:apart/one:AY_cX_CY_AZ:4:pre_send:TakeProfit':
        ('ambiguous', 'Y=0.02', 'external', 'Z=0.02'),
    'net:X:cX_aY_AZ_CY:0:flight:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:0:flight:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:0:lead_in:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:0:lead_in:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:0:lead_out:StopLoss': ('Trail-X=0.002',),
    'net:X:cX_aY_AZ_CY:0:lead_out:TakeProfit': ('Trail-X=0.002',),
    'net:X:cX_aY_AZ_CY:0:post_answer:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:0:post_answer:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:0:pre_send:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:0:pre_send:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:flight:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:flight:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:in_trail:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:in_trail:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:cX_aY_AZ_CY:1:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:cX_aY_AZ_CY:1:lead_out:StopLoss': ('external',),
    'net:X:cX_aY_AZ_CY:1:lead_out:TakeProfit': ('external',),
    'net:X:cX_aY_AZ_CY:1:post_answer:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:post_answer:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:pre_send:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:1:pre_send:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_AZ_CY:2:flight:StopLoss': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_AZ_CY:2:flight:TakeProfit': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_AZ_CY:2:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:2:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:2:lead_in:StopLoss':
        ('external', 'Trail-Y=0.002', 'ambiguous', 'Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:2:lead_in:TakeProfit':
        ('external', 'Trail-Y=0.002', 'ambiguous', 'Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:2:lead_out:StopLoss': ('Trail-Y=0.002', 'ambiguous', 'Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:2:lead_out:TakeProfit': ('Trail-Y=0.002', 'ambiguous', 'Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:2:post_answer:StopLoss': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_AZ_CY:2:post_answer:TakeProfit': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_AZ_CY:2:pre_send:StopLoss': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_AZ_CY:2:pre_send:TakeProfit': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_AZ_CY:3:flight:StopLoss': ('external', 'Trail-Y=0.002', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:3:flight:TakeProfit': ('external', 'Trail-Y=0.002', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:3:in_trail:StopLoss': ('external', 'Trail-Y=0.002', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:3:in_trail:TakeProfit': ('external', 'Trail-Y=0.002', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:3:lead_in:StopLoss':
        ('Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Z=0.004'),
    'net:X:cX_aY_AZ_CY:3:lead_in:TakeProfit':
        ('Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Z=0.004'),
    'net:X:cX_aY_AZ_CY:3:lead_out:StopLoss': ('Trail-Y=0.002 Trail-Z=0.002', 'Trail-Z=0.004'),
    'net:X:cX_aY_AZ_CY:3:lead_out:TakeProfit': ('Trail-Y=0.002 Trail-Z=0.002', 'Trail-Z=0.004'),
    'net:X:cX_aY_AZ_CY:3:post_answer:StopLoss':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:3:post_answer:TakeProfit':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:3:pre_send:StopLoss': ('external', 'Trail-Y=0.002', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:3:pre_send:TakeProfit': ('external', 'Trail-Y=0.002', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:4:flight:StopLoss':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:4:flight:TakeProfit':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:4:in_trail:StopLoss':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:4:in_trail:TakeProfit':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:4:lead_in:StopLoss': ('ambiguous', 'Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:4:lead_in:TakeProfit': ('ambiguous', 'Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:4:lead_out:StopLoss': ('Trail-Z=0.002',),
    'net:X:cX_aY_AZ_CY:4:lead_out:TakeProfit': ('Trail-Z=0.002',),
    'net:X:cX_aY_AZ_CY:4:post_answer:StopLoss':
        ('external', 'Trail-Y=0.002', 'ambiguous', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:4:post_answer:TakeProfit':
        ('external', 'Trail-Y=0.002', 'ambiguous', 'ambiguous'),
    'net:X:cX_aY_AZ_CY:4:pre_send:StopLoss':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_AZ_CY:4:pre_send:TakeProfit':
        ('external', 'Trail-Y=0.004', 'Trail-Y=0.002 Trail-Z=0.002', 'Trail-Y=0.002 Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:0:flight:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:0:flight:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:0:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:cX_aY_cY_AZ:0:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:cX_aY_cY_AZ:0:lead_in:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:0:lead_in:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:0:lead_out:StopLoss': ('Trail-X=0.002',),
    'net:X:cX_aY_cY_AZ:0:lead_out:TakeProfit': ('Trail-X=0.002',),
    'net:X:cX_aY_cY_AZ:0:post_answer:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:0:post_answer:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:0:pre_send:StopLoss': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:0:pre_send:TakeProfit': ('external', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:flight:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:flight:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:in_trail:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:in_trail:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:lead_in:StopLoss': ('Trail-X=0.002', 'external'),
    'net:X:cX_aY_cY_AZ:1:lead_in:TakeProfit': ('Trail-X=0.002', 'external'),
    'net:X:cX_aY_cY_AZ:1:lead_out:StopLoss': ('external',),
    'net:X:cX_aY_cY_AZ:1:lead_out:TakeProfit': ('external',),
    'net:X:cX_aY_cY_AZ:1:post_answer:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:post_answer:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:pre_send:StopLoss': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:1:pre_send:TakeProfit': ('Trail-X=0.002', 'Trail-X=0.002'),
    'net:X:cX_aY_cY_AZ:2:flight:StopLoss': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:2:flight:TakeProfit': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:2:in_trail:StopLoss': ('external', 'ambiguous'),
    'net:X:cX_aY_cY_AZ:2:in_trail:TakeProfit': ('external', 'ambiguous'),
    'net:X:cX_aY_cY_AZ:2:lead_in:StopLoss': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:2:lead_in:TakeProfit': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:2:lead_out:StopLoss': ('Trail-Y=0.002',),
    'net:X:cX_aY_cY_AZ:2:lead_out:TakeProfit': ('Trail-Y=0.002',),
    'net:X:cX_aY_cY_AZ:2:post_answer:StopLoss': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:2:post_answer:TakeProfit': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:2:pre_send:StopLoss': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:2:pre_send:TakeProfit': ('external', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:flight:StopLoss': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:flight:TakeProfit': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:in_trail:StopLoss': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:in_trail:TakeProfit': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:lead_in:StopLoss': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:3:lead_in:TakeProfit': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:3:lead_out:StopLoss': ('external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:3:lead_out:TakeProfit': ('external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:3:post_answer:StopLoss': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:post_answer:TakeProfit': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:pre_send:StopLoss': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:3:pre_send:TakeProfit': ('Trail-Y=0.002', 'Trail-Y=0.002'),
    'net:X:cX_aY_cY_AZ:4:flight:StopLoss': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:4:flight:TakeProfit': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:4:in_trail:StopLoss': ('Trail-Y=0.002', 'external', 'ambiguous'),
    'net:X:cX_aY_cY_AZ:4:in_trail:TakeProfit': ('Trail-Y=0.002', 'external', 'ambiguous'),
    'net:X:cX_aY_cY_AZ:4:lead_in:StopLoss': ('external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:4:lead_in:TakeProfit': ('external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:4:lead_out:StopLoss': ('Trail-Z=0.002',),
    'net:X:cX_aY_cY_AZ:4:lead_out:TakeProfit': ('Trail-Z=0.002',),
    'net:X:cX_aY_cY_AZ:4:post_answer:StopLoss': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:4:post_answer:TakeProfit': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:4:pre_send:StopLoss': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
    'net:X:cX_aY_cY_AZ:4:pre_send:TakeProfit': ('Trail-Y=0.002', 'external', 'Trail-Z=0.002'),
}

#: The cells of :data:`__test_helper_QUICK_BAND_STATES` whose states book
#: differently where one consistent reading of the venue is left: the index of
#: the state whose booking stands. The readings the run's writes cannot have
#: carried the fired field in are impossible, and a row written by the
#: execution holds from its writing on, so the states before it are no
#: reading's.
__test_helper_QUICK_BAND_READING = {
    'hedge:apart/one:AY_cX_AZ_CY:0:flight:StopLoss': 1,
    'hedge:apart/one:AY_cX_AZ_CY:0:flight:TakeProfit': 1,
    'hedge:apart/one:AY_cX_AZ_CY:0:post_answer:StopLoss': 1,
    'hedge:apart/one:AY_cX_AZ_CY:0:post_answer:TakeProfit': 1,
    'hedge:apart/one:AY_cX_AZ_CY:0:pre_send:StopLoss': 1,
    'hedge:apart/one:AY_cX_AZ_CY:0:pre_send:TakeProfit': 1,
    'hedge:apart/one:AY_cX_AZ_CY:1:flight:StopLoss': 2,
    'hedge:apart/one:AY_cX_AZ_CY:1:flight:TakeProfit': 2,
    'hedge:apart/one:AY_cX_AZ_CY:1:lead_in:StopLoss': 1,
    'hedge:apart/one:AY_cX_AZ_CY:1:lead_in:TakeProfit': 1,
    'hedge:apart/one:AY_cX_AZ_CY:1:post_answer:StopLoss': 2,
    'hedge:apart/one:AY_cX_AZ_CY:1:post_answer:TakeProfit': 2,
    'hedge:apart/one:AY_cX_AZ_CY:1:pre_send:StopLoss': 2,
    'hedge:apart/one:AY_cX_AZ_CY:1:pre_send:TakeProfit': 2,
    'hedge:apart/one:AY_cX_CY_AZ:0:flight:StopLoss': 1,
    'hedge:apart/one:AY_cX_CY_AZ:0:flight:TakeProfit': 1,
    'hedge:apart/one:AY_cX_CY_AZ:0:post_answer:StopLoss': 1,
    'hedge:apart/one:AY_cX_CY_AZ:0:post_answer:TakeProfit': 1,
    'hedge:apart/one:AY_cX_CY_AZ:0:pre_send:StopLoss': 1,
    'hedge:apart/one:AY_cX_CY_AZ:0:pre_send:TakeProfit': 1,
    'hedge:apart/one:AY_cX_CY_AZ:1:flight:StopLoss': 2,
    'hedge:apart/one:AY_cX_CY_AZ:1:flight:TakeProfit': 2,
    'hedge:apart/one:AY_cX_CY_AZ:1:lead_in:StopLoss': 1,
    'hedge:apart/one:AY_cX_CY_AZ:1:lead_in:TakeProfit': 1,
    'hedge:apart/one:AY_cX_CY_AZ:1:post_answer:StopLoss': 2,
    'hedge:apart/one:AY_cX_CY_AZ:1:post_answer:TakeProfit': 2,
    'hedge:apart/one:AY_cX_CY_AZ:1:pre_send:StopLoss': 2,
    'hedge:apart/one:AY_cX_CY_AZ:1:pre_send:TakeProfit': 2,
    'hedge:apart/one:AY_cX_CY_AZ:3:lead_out:StopLoss': 1,
    'hedge:apart/one:AY_cX_CY_AZ:3:lead_out:TakeProfit': 1,
    'hedge:apart/one:AY_cX_CY_AZ:4:lead_in:StopLoss': 1,
    'hedge:apart/one:AY_cX_CY_AZ:4:lead_in:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:0:flight:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:0:flight:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:0:lead_in:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:0:lead_in:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:0:post_answer:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:0:post_answer:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:0:pre_send:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:0:pre_send:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:1:lead_in:StopLoss': 0,
    'net:X:cX_aY_AZ_CY:1:lead_in:TakeProfit': 0,
    'net:X:cX_aY_AZ_CY:2:flight:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:2:flight:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:2:post_answer:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:2:post_answer:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:2:pre_send:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:2:pre_send:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:3:lead_in:StopLoss': 1,
    'net:X:cX_aY_AZ_CY:3:lead_in:TakeProfit': 1,
    'net:X:cX_aY_AZ_CY:3:lead_out:StopLoss': 0,
    'net:X:cX_aY_AZ_CY:3:lead_out:TakeProfit': 0,
    'net:X:cX_aY_AZ_CY:3:post_answer:StopLoss': 2,
    'net:X:cX_aY_AZ_CY:3:post_answer:TakeProfit': 2,
    'net:X:cX_aY_AZ_CY:4:flight:StopLoss': 2,
    'net:X:cX_aY_AZ_CY:4:flight:TakeProfit': 2,
    'net:X:cX_aY_AZ_CY:4:in_trail:StopLoss': 2,
    'net:X:cX_aY_AZ_CY:4:in_trail:TakeProfit': 2,
    'net:X:cX_aY_AZ_CY:4:pre_send:StopLoss': 2,
    'net:X:cX_aY_AZ_CY:4:pre_send:TakeProfit': 2,
    'net:X:cX_aY_cY_AZ:0:flight:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:0:flight:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:0:lead_in:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:0:lead_in:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:0:post_answer:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:0:post_answer:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:0:pre_send:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:0:pre_send:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:1:lead_in:StopLoss': 0,
    'net:X:cX_aY_cY_AZ:1:lead_in:TakeProfit': 0,
    'net:X:cX_aY_cY_AZ:2:flight:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:2:flight:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:2:lead_in:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:2:lead_in:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:2:post_answer:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:2:post_answer:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:2:pre_send:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:2:pre_send:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:3:lead_out:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:3:lead_out:TakeProfit': 1,
    'net:X:cX_aY_cY_AZ:4:lead_in:StopLoss': 1,
    'net:X:cX_aY_cY_AZ:4:lead_in:TakeProfit': 1,
}

#: The cells of :data:`__test_helper_QUICK_BAND_STATES` where the committed
#: plugin booked an exit although the clear the venue surely took had left
#: the one-way position bare: no exit's (``'external'``).
__test_helper_QUICK_BAND_NOT_CARRIED = frozenset({
    'net:X:cX_aY_AZ_CY:4:lead_out:StopLoss',
    'net:X:cX_aY_AZ_CY:4:lead_out:TakeProfit',
})


@pytest.mark.parametrize('delivery', ['late', 'adoption'])
@pytest.mark.parametrize('sequence', __test_helper_quick_band_sequences())
def __test_bybit_stop_fires_around_quick_successive_writes_are_booked_as_one_reading__(
        tmp_path, monkeypatch, sequence, delivery):
    """Around writes a few seconds apart, a fire is booked by one consistent reading of the venue.

    The quick in-band grid (:func:`__test_helper_quick_band_sequences`): a
    release, a bare position and a later attach within one fire's venue
    clock window, on a hedge leg and on the one-way position. Where every
    state of the venue the window spans booked the same with the committed
    plugin, that booking (:data:`__test_helper_QUICK_BAND_STATES`); where they
    differ, the one consistent reading left
    (:data:`__test_helper_QUICK_BAND_READING`), else ambiguous; never the
    members of two different states together. A fire on a position the
    venue surely held bare is no exit's
    (:data:`__test_helper_QUICK_BAND_NOT_CARRIED`).
    """
    with monkeypatch.context() as dry:
        timings = __test_helper_band_run(tmp_path, dry, sequence, 'dry')
    verdicts = __test_helper_band_run(tmp_path, monkeypatch, sequence, delivery, timings)
    mode, config, ops = sequence.split(':')
    prefix = f"{mode}:{config}:{ops or '-'}:"
    expected = {}
    for cell, states in __test_helper_QUICK_BAND_STATES.items():
        if not cell.startswith(prefix):
            continue
        if cell in __test_helper_QUICK_BAND_NOT_CARRIED:
            expected[cell] = 'external'
        elif len(set(states)) == 1:
            expected[cell] = states[0]
        elif cell in __test_helper_QUICK_BAND_READING:
            expected[cell] = states[__test_helper_QUICK_BAND_READING[cell]]
        else:
            expected[cell] = 'ambiguous'

    assert verdicts == expected


def __test_bybit_attach_and_modify_are_sent_when_the_handover_journal_cannot_be_written__(
        tmp_path, monkeypatch):
    """A plain attach and the core's modify hand nothing over, and never touch the handover journal.

    With only the journal of trading-stop handovers failing, both are sent
    exactly as the plugin sent them before that journal existed.
    """
    __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, "handover-journal-fails")
    store = plugin.store_ctx
    replace = store.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == BRACKET_HANDOVERS_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    monkeypatch.setattr(store, 'replace_keyed_events', failing_replace)

    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(), _trail_exit_envelope(sl_price=93000.0)))

    assert __test_helper_trading_stop_writes(plugin) == [
        ('110000', '90000', '5'), ('110000', '93000', '5')]


#: The venue answers of the trading-stop writes that never take effect, by case.
__test_helper_NON_LANDING_ANSWERS = {
    'refused': lambda: BybitAPIError("params error: tp/sl/ts invalid", ret_code=10001),
    'quarantined': lambda: VenueWritesQuarantinedError("POST /v5/position/trading-stop"),
    'crossed': lambda: BybitAPIError(
        "StopLoss:1100000000 set for Buy position should lower than "
        "base_price:1000000000??LastPrice", ret_code=10001),
    'zero_modify': lambda: BybitAPIError(
        "can not set tp/sl/ts for zero position", ret_code=10001),
    'zero_attach': lambda: BybitAPIError(
        "can not set tp/sl/ts for zero position", ret_code=10001),
}


@pytest.mark.parametrize('case', list(__test_helper_NON_LANDING_ANSWERS))
def __test_bybit_attach_and_modify_that_never_land_are_put_back_when_the_handover_journal_fails__(
        tmp_path, monkeypatch, case):
    """An attach or the core's modify that never took effect hands nothing over to take back.

    With only the journal of trading-stop handovers failing, a modify the
    venue refused, the quarantine kept back, rejected for a crossed level or
    answered with a zero position, and an attach answered with a zero
    position, raise the error, leave the ownership row and send the writes
    afterwards exactly as the plugin did before that journal existed (pinned
    from a run of the committed plugin): the row of a refused modify keeps
    its old levels, the zero-position answer releases it.
    """
    plugin = _linear_plugin(responses=[])
    _attach_store(plugin, tmp_path, f"handover-journal-fails-{case}")
    store = plugin.store_ctx
    replace = store.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == BRACKET_HANDOVERS_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    monkeypatch.setattr(store, 'replace_keyed_events', failing_replace)
    coid = None
    if case != 'zero_attach':
        plugin._responses.append({})
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
        coid = _active_netting_ownership_rows(plugin)[0].client_order_id
    plugin._responses.append(__test_helper_NON_LANDING_ANSWERS[case]())
    expected_error = {
        'refused': (BracketAttachAfterFillRejectedError, 0.002, False),
        'quarantined': (VenueWritesQuarantinedError, None, None),
        'crossed': (BracketAttachAfterFillRejectedError, 0.002, True),
        'zero_modify': (BracketAttachAfterFillRejectedError, 0.0, False),
        'zero_attach': (BracketAttachAfterFillRejectedError, 0.0, False),
    }[case]

    with pytest.raises(expected_error[0]) as raised:
        if case == 'zero_attach':
            asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
        else:
            asyncio.run(plugin.modify_exit(_trail_exit_envelope(),
                                           _trail_exit_envelope(sl_price=93000.0)))

    assert (getattr(raised.value, 'qty', None),
            getattr(raised.value, 'level_crossed', None)) == expected_error[1:]
    if coid is None:
        assert _active_netting_ownership_rows(plugin) == []
    else:
        row = store.get_order(coid)
        assert row is not None
        assert ((row.closed_ts_ms is not None),
                (row.extras or {}).get(EXTRAS_KEY_BRACKET_OWN_SL)) == (
            case == 'zero_modify', 90000.0)
    plugin._responses.append({})
    assert __test_helper_cancel_trail_exit(plugin) is True
    assert __test_helper_trading_stop_writes(plugin) == {
        'refused': [('110000', '90000', '5'), ('110000', '93000', '5'), ('0', '0', '0')],
        'quarantined': [('110000', '90000', '5'), ('110000', '93000', '5'), ('0', '0', '0')],
        'crossed': [('110000', '90000', '5'), ('110000', '93000', '5'), ('0', '0', '0')],
        'zero_modify': [('110000', '90000', '5'), ('110000', '93000', '5')],
        'zero_attach': [('110000', '90000', '5')],
    }[case]


@pytest.mark.parametrize('write', ['netting_attach', 'netting_clear', 'hedge_amend'])
def __test_bybit_trading_stop_write_is_sent_when_it_cannot_be_journalled__(
        tmp_path, monkeypatch, caplog, write):
    """A failing write of the position's write history never keeps a trading-stop write back.

    The writes were sent before the journal held them; a failure to journal
    one is logged and it leaves all the same. The history then misses it: a
    row it attaches counts as written before the journal held its writes.
    """
    __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    if write == 'hedge_amend':
        plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, f"write-unjournalled-{write}")
    if write == 'netting_clear':
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    store = plugin.store_ctx
    replace = store.replace_keyed_events

    def failing_replace(kind, values, *, removed=()):
        if kind == TRADING_STOP_WRITES_EVENT:
            raise sqlite3.OperationalError("disk I/O error")
        return replace(kind, values, removed=removed)

    monkeypatch.setattr(store, 'replace_keyed_events', failing_replace)
    sent = len(__test_helper_trading_stop_writes(plugin))
    with caplog.at_level(logging.ERROR, logger='pynecore_bybit.execution'):
        if write == 'netting_attach':
            asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
        elif write == 'netting_clear':
            assert __test_helper_cancel_trail_exit(plugin) is True
        else:
            __test_helper_hedge_attach(plugin)

    assert len(__test_helper_trading_stop_writes(plugin)) == sent + 1
    assert 'could not be journalled' in caplog.text


def __test_helper_hedge_cancel_raced(plugin, attach_coid: str = 'attach-s', *,
                                     landed: bool = False) -> None:
    """Retire a hedge exit's bracket the way the core does, the venue finding the leg flat.

    ``landed``: the venue takes the clear instead.
    """
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_CLEARING, EXTRAS_KEY_BRACKET_OWN_CLEAR_COID,
    )
    coid = f"{attach_coid}:2"
    update_bracket_ownership_state(
        plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_CLEARING,
        extras_patch={EXTRAS_KEY_BRACKET_OWN_CLEAR_COID: f"clear-{attach_coid}"})
    plugin._responses.append({} if landed else BybitAPIError(
        "can not set tp/sl/ts for zero position", ret_code=10001))
    asyncio.run(plugin.amend_bracket('BTCUSDT', '2', side='buy', tp_price=None, sl_price=None,
                                     trail_offset=None, qty=0.02, coid=f"clear-{attach_coid}"))
    update_bracket_ownership_state(
        plugin.store_ctx, coid=coid, new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)


def __test_helper_ordinary_fire(tmp_path, monkeypatch, mode: str, case: str, path: str):
    """Build one ordinary stop fire of the guard matrix.

    Returns ``(plugin, store, identity, fire, expected)``: the plugin as the
    run left it, the fired execution and the bookings it is the exits' own
    as ``(exit id, quantity)``.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(
        tmp_path, f"ordinary-{mode}-{case}-{path}")
    hedge = mode == 'hedge'
    if hedge:
        plugin._position_mode = POSITION_MODE_HEDGE
    unit = 0.02 if hedge else 0.002

    def entry(target, pine_id: str = 'L', qty: float = unit) -> None:
        target.store_ctx.upsert_order(
            f"entry-{pine_id}", symbol='BTCUSDT', side='sell' if hedge else 'buy', qty=qty,
            filled_qty=qty, state='confirmed', intent_key=f"entry-{pine_id}",
            pine_entry_id=pine_id, extras={'kind': ENTRY_KIND_POSITION})

    def attach(target, pine_id: str = 'X', from_entry: str = 'L', qty: float = unit,
               sl_price: float | None = None) -> None:
        # The core modifies an exit under its pinned dispatch anchor: the
        # same row, re-attached in place.
        if hedge:
            __test_helper_hedge_attach(target, exit_id=pine_id, from_entry=from_entry,
                                       attach_coid=f"attach-{pine_id.lower()}", qty=qty,
                                       sl_price=1887.0 if sl_price is None else sl_price or None)
        else:
            target._responses.append({})
            asyncio.run(target.execute_exit(_trail_exit_envelope(
                pine_id=pine_id, from_entry=from_entry, qty=qty,
                sl_price=90000.0 if sl_price is None else sl_price or None)))

    def dropped(target) -> None:
        # The exit's stop-loss taken off by a modify.
        if hedge:
            attach(target, sl_price=0.0)
        else:
            target._responses.append({})
            asyncio.run(target.modify_exit(
                _trail_exit_envelope(pine_id='X', from_entry='L', qty=unit),
                _trail_exit_envelope(pine_id='X', from_entry='L', qty=unit, sl_price=None)))

    def fire(exec_ms: int, qty: float = unit, stop_type: str = 'StopLoss') -> dict:
        return _venue_stop_execution(
            execId=f"fire-{case}", orderId=f"venue-{case}", stopOrderType=stop_type,
            side='Buy' if hedge else 'Sell', execQty=repr(qty), closedSize=repr(qty),
            execTime=str(exec_ms))

    def attach_own(pine_id: str, from_entry: str, tp: float | None, sl: float | None,
                   merged: tuple[float | None, float | None]) -> None:
        # A hedge exit of its own fields; the leg's write carries the levels
        # merged over every exit owning the leg, as the core sends them.
        attach_coid = f"attach-{pine_id.lower()}"
        create_bracket_ownership_row(
            plugin.store_ctx, coid=f"{attach_coid}:2", symbol=f"{plugin._market.symbol}.P",
            side='buy', qty=unit, intent_key=f"{pine_id}\x00{from_entry}",
            pine_entry_id=pine_id, from_entry=from_entry, leg_id='2',
            attach_coid=attach_coid, tp_price=tp, sl_price=sl, trail_price=None,
            trail_offset=None)
        plugin._responses.append({})
        asyncio.run(plugin.amend_bracket('BTCUSDT', '2', side='buy', tp_price=merged[0],
                                         sl_price=merged[1], trail_offset=None, qty=unit,
                                         coid=attach_coid))

    expected = [('X', unit)]
    entry(plugin, qty=(0.03 if hedge else 0.003) if case == 'qty_modify' else unit)
    if case in ('pyramid', 'split_sl', 'split_tp'):
        entry(plugin, 'M')
    if case in ('split_sl', 'split_tp'):
        tp_level, sl_level = 1879.0, 1887.0
        own = ((tp_level, None), (None, sl_level))
        if case == 'split_tp':
            own = own[::-1]
        attach_own('X', 'L', *own[0], merged=own[0])
        attach_own('Y', 'M', *own[1], merged=(tp_level, sl_level))
        expected = [('Y', 2 * unit)]
        now[0] += 3_600_000
        fired = fire(now[0], 2 * unit, 'StopLoss' if case == 'split_sl' else 'TakeProfit')
        now[0] += 600_000
        return plugin, store, identity, fired, expected
    attach(plugin)
    if case == 'late':
        now[0] += 3_600_000
        fired = fire(now[0])
    elif case == 'fast':
        row = _active_netting_ownership_rows(plugin)[0]
        fired = fire(bracket_stood_since_ms(row) + 1)
    elif case == 'restart_reused':
        if hedge:
            update_bracket_ownership_state(
                plugin.store_ctx, coid='attach-x:2',
                new_state=BRACKET_OWN_STATE_RELEASED, close_row=True)
        else:
            plugin._responses.append({})
            assert __test_helper_cancel_trail_exit(plugin, pine_id='X', from_entry='L') is True
        now[0] += 3_600_000
        plugin = __test_helper_restart(plugin, store, identity)
        if hedge:
            plugin._position_mode = POSITION_MODE_HEDGE
        attach(plugin)
        now[0] += 3_600_000
        fired = fire(now[0])
    elif case == 'qty_modify':
        now[0] += 60_000
        if hedge:
            attach(plugin, qty=0.03)
        else:
            plugin._responses.append({})
            asyncio.run(plugin.modify_exit(
                _trail_exit_envelope(pine_id='X', from_entry='L', qty=unit),
                _trail_exit_envelope(pine_id='X', from_entry='L', qty=0.003)))
        expected = [('X', 0.03 if hedge else 0.003)]
        now[0] += 3_600_000
        fired = fire(now[0], expected[0][1])
    elif case == 'drop_sl_modify':
        now[0] += 600_000
        fired = fire(now[0] - VENUE_CLOCK_TRAIL_MAX_MS - 1)
        dropped(plugin)
    elif case in ('drop_sl_band', 'add_sl_band'):
        now[0] += 600_000
        if case == 'add_sl_band':
            dropped(plugin)
            now[0] += 600_000
        __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
        if case == 'drop_sl_band':
            dropped(plugin)
        elif hedge:
            attach(plugin)
        else:
            plugin._responses.append({})
            asyncio.run(plugin.modify_exit(
                _trail_exit_envelope(pine_id='X', from_entry='L', qty=unit, sl_price=None),
                _trail_exit_envelope(pine_id='X', from_entry='L', qty=unit)))
        row = _active_netting_ownership_rows(plugin)[0]
        fired = fire(__test_helper_attach_writes(plugin, row)[-1].sent_ms + 1)
    elif case == 'cancel_band':
        now[0] += 600_000
        __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
        coid = _active_netting_ownership_rows(plugin)[0].client_order_id
        if hedge:
            __test_helper_hedge_cancel_raced(plugin, 'attach-x', landed=True)
        else:
            plugin._responses.append({})
            assert __test_helper_cancel_trail_exit(plugin, pine_id='X', from_entry='L') is True
        released = plugin.store_ctx.get_order(coid)
        assert released is not None and released.closed_ts_ms is not None
        fired = fire(__test_helper_position_writes(plugin, 2 if hedge else 0)[-1].sent_ms + 1)
    elif case == 'cancel_raced':
        now[0] += 600_000
        fired = fire(now[0])
        now[0] += 300
        if hedge:
            __test_helper_hedge_cancel_raced(plugin, 'attach-x')
        else:
            plugin._responses.append(BybitAPIError(
                "can not set tp/sl/ts for zero position", ret_code=10001))
            assert __test_helper_cancel_trail_exit(plugin, pine_id='X', from_entry='L') is True
    else:
        attach(plugin, pine_id='Y', from_entry='M')
        expected = [('X', unit), ('Y', unit)]
        now[0] += 3_600_000
        fired = fire(now[0], 2 * unit)
    now[0] += 600_000
    return plugin, store, identity, fired, expected


@pytest.mark.parametrize('path', ['live', 'adoption'])
@pytest.mark.parametrize('case,mode', [
    (case, mode) for mode in ('hedge', 'netting') for case in (
        'late', 'fast', 'restart_reused', 'qty_modify', 'drop_sl_modify', 'drop_sl_band',
        'add_sl_band', 'cancel_band', 'cancel_raced', 'pyramid')
] + [('split_sl', 'hedge'), ('split_tp', 'hedge')])
def __test_bybit_ordinary_stop_fires_are_the_exits_own__(tmp_path, monkeypatch, case, mode, path):
    """Every ordinary fire of an exit's own trading stop is booked as the exit's.

    A plain fire long after the attach, one right after it with nothing else
    on the position, one after a restart that reused the exit's ownership
    id, one after a modify that only changed the quantity, one of a stop-loss
    stamped before a modify dropped it, one inside the venue clock band of a
    modify dropping the stop-loss or putting it back, one inside the band of
    the exit's cancel, one that raced the exit's cancel (the clear found the
    position flat), and a pyramid's shared stop closing two exits, each with
    nothing else on the position that may carry a stop-loss: on a hedge leg
    and on the netting position, and on a hedge leg the stop-loss or
    take-profit fire of two exits declaring different fields (``split_sl``:
    ``X`` a take-profit only, ``Y`` a stop-loss only; ``split_tp`` the
    mirror), the fired field ``Y``'s alone however the leg's merged writes
    carried both (a netting exit without a trail is not a trading stop), the
    live attribution
    books each as the exits' own, and the restart adoption reads the same
    fire as the run's own and books it the same way. Every modify is the
    core's: the exit's pinned dispatch anchor, so the same row re-attached.
    """
    plugin, store, identity, fired, expected = __test_helper_ordinary_fire(
        tmp_path, monkeypatch, mode, case, path)
    if path == 'live':
        entered = __test_helper_record_verdicts(plugin, monkeypatch)

        events = plugin._backfill_one_execution(fired, plugin._market)

        assert [(event.pine_id, event.fill_qty) for event in events] == [
            (pine_id, pytest.approx(qty)) for pine_id, qty in expected]
        assert entered == []
        return
    fresh = __test_helper_restart(plugin, store, identity)
    fresh._position_mode = plugin._position_mode

    monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fired]))

    assert asyncio.run(fresh._unbooked_venue_stop_executions(
        fresh._market, int(fired['execTime']) + 60_000)) == [fired]
    claims, ambiguous = fresh._attribute_venue_bracket_execution(fired, fresh._market)
    assert not ambiguous
    assert [(pine_id, qty) for pine_id, _entry, _leg, qty in claims] == [
        (pine_id, pytest.approx(qty)) for pine_id, qty in expected]


def __test_helper_two_exit_writes(tmp_path, monkeypatch, name: str, order: str):
    """Two netting trail exits with stop-losses, then a write of each, ten minutes apart.

    ``Trail-X`` and ``Trail-Y`` both put a stop-loss on the long position.
    ``order`` names the two writes, ``'dX_cY'`` for instance: ``d`` a modify
    the core sends dropping the exit's stop-loss, ``c`` its cancel, ``t`` a
    modify dropping its trail (a clear, then order legs). Every trading-stop
    write is answered 300 ms after it left. Returns ``(plugin, store,
    identity, first, second)``: the journalled trading-stop writes of the two.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, name)
    shapes = {'X': {}, 'Y': dict(pine_id='Trail-Y', tp_price=120000.0, sl_price=95000.0,
                                 trail_offset=80.0, bar_ts_ms=1_752_600_060_000)}
    for shape in shapes.values():
        plugin._responses.append({})
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(**shape)))
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    written = []
    for step in order.split('_'):
        now[0] += 600_000
        kind, shape = step[0], shapes[step[1]]
        if kind == 'c':
            plugin._responses.append({})
            assert __test_helper_cancel_trail_exit(plugin, pine_id=f"Trail-{step[1]}") is True
        else:
            changed = {'sl_price': None} if kind == 'd' else {'trail_price': None,
                                                              'trail_offset': None}
            plugin._responses.extend([{}] if kind == 'd' else [{}, {'orderId': '701'},
                                                               {'orderId': '702'}])
            asyncio.run(plugin.modify_exit(_trail_exit_envelope(**shape),
                                           _trail_exit_envelope(**{**shape, **changed})))
        written.append(__test_helper_position_writes(plugin)[-1])
    first, second = written
    assert first.answered_ms is not None and second.answered_ms is not None
    assert not first.fields[1] and not second.fields[1]
    return plugin, store, identity, first, second


#: The writes of :func:`__test_helper_two_exit_writes`: each exit's
#: stop-loss taken off by the first, the other exit's by the second.
__test_helper_TWO_EXIT_ORDERS = ('dX_dY', 'dX_cY', 'dX_tY', 'dY_dX', 'dY_cX', 'dY_tX')

#: Where a stop-loss fire lands between the two writes: once the venue surely
#: took the first, halfway, right before the venue can have taken the second,
#: and in the second's band.
__test_helper_BETWEEN_OFFSETS = ('first_landed', 'halfway', 'before_second', 'second_band')


@pytest.mark.parametrize('delivery', ['live', 'late', 'adoption'])
@pytest.mark.parametrize('at', __test_helper_BETWEEN_OFFSETS)
@pytest.mark.parametrize('order', __test_helper_TWO_EXIT_ORDERS)
def __test_bybit_stop_loss_fire_after_another_exits_write_took_it_off_is_no_exits__(
        tmp_path, monkeypatch, order, at, delivery):
    """A stop-loss fire after a write that left no stop-loss on the position is no exit's.

    Every trading-stop write replaces the position's whole stop, whichever
    exit sent it: once the venue took the first write, no exit's stop-loss
    stood on the position, the other exit's included, although its row
    still declares one until its own write. Pushed right after the second
    write, backfilled an hour later, or read by the restart adoption, the
    fire is the run's in none of them.
    """
    plugin, store, identity, first, second = __test_helper_two_exit_writes(
        tmp_path, monkeypatch, f"two-exit-{order}-{at}-{delivery}", order)
    assert first.answered_ms is not None
    exec_ms = {
        'first_landed': first.answered_ms + VENUE_CLOCK_LEAD_MAX_MS,
        'halfway': (first.answered_ms + second.sent_ms) // 2,
        'before_second': second.sent_ms - VENUE_CLOCK_TRAIL_MAX_MS - 1,
        'second_band': second.sent_ms + 1,
    }[at]
    fire = __test_helper_netting_stop_fire('fire', exec_ms)
    if delivery == 'adoption':
        fresh = __test_helper_restart(plugin, store, identity)
        monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fire]))

        assert asyncio.run(fresh._unbooked_venue_stop_executions(
            fresh._market, second.sent_ms + 3_600_000)) == []
        assert fresh._attribute_venue_bracket_execution(fire, fresh._market) == ([], False)
        return
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    if delivery == 'live':
        events = plugin._translate_executions(
            {'topic': 'execution', 'data': [fire]}, plugin._market)
    else:
        events = plugin._backfill_one_execution(fire, plugin._market)

    assert events == []
    assert entered == [False]


@pytest.mark.parametrize('delivery', ['late', 'adoption'])
@pytest.mark.parametrize('at', ['post_release', 'lead_in'])
def __test_bybit_stop_loss_fire_in_a_cancels_band_is_split_as_before_the_cancel__(
        tmp_path, monkeypatch, at, delivery):
    """A fire the venue may have executed before it took a cancel's clear closes both exits.

    ``Trail-X`` and ``Trail-Y`` both put a stop-loss on the long position,
    ``Trail-Y``'s write last. ``Trail-Y``'s cancel clears the trading stop,
    then a modify of ``Trail-X`` puts its levels back without the stop-loss.
    A stop-loss fire stamped after the clear was answered and ``Trail-Y``'s
    row released, but within the venue clock bound of the answer, may have
    executed while ``Trail-Y``'s write
    still stood: the run's stop closing the whole position, split between
    both exits oldest first as it would have been before the cancel, never
    all of it booked as ``Trail-X``'s.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin, store, identity = __test_helper_open_probe_run(
        tmp_path, f"cancel-band-split-{at}-{delivery}")
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    shapes = {'X': {}, 'Y': dict(pine_id='Trail-Y', tp_price=120000.0, sl_price=95000.0,
                                 trail_offset=80.0, bar_ts_ms=1_752_600_060_000)}
    for shape in shapes.values():
        plugin._responses.append({})
        asyncio.run(plugin.execute_exit(_trail_exit_envelope(**shape)))
    y_coid = next(row.client_order_id for row in _active_netting_ownership_rows(plugin)
                  if row.pine_entry_id == 'Trail-Y')
    now[0] += 600_000
    plugin._responses.append({})
    assert __test_helper_cancel_trail_exit(plugin, pine_id='Trail-Y') is True
    clear = __test_helper_position_writes(plugin)[-1]
    assert clear.answered_ms is not None and clear.fields == (False, False, False)
    released = plugin.store_ctx.get_order(y_coid)
    assert released is not None
    until = bracket_stood_until_ms(released)
    assert until is not None and clear.answered_ms <= until
    now[0] += 600_000
    plugin._responses.append({})
    asyncio.run(plugin.modify_exit(_trail_exit_envelope(),
                                   _trail_exit_envelope(sl_price=None)))
    exec_ms = {'post_release': until + 1,
               'lead_in': clear.answered_ms + VENUE_CLOCK_LEAD_MAX_MS - 1}[at]
    fire = _venue_stop_execution(
        execId='fire', orderId='venue-fire', stopOrderType='StopLoss', side='Sell',
        execQty='0.004', closedSize='0.004', execTime=str(exec_ms))
    now[0] += 600_000
    expected = [('Trail-X', pytest.approx(0.002)), ('Trail-Y', pytest.approx(0.002))]
    if delivery == 'adoption':
        fresh = __test_helper_restart(plugin, store, identity)
        monkeypatch.setattr(fresh, '_drain_deriv_exec_window', __test_helper_window_drain([fire]))

        assert asyncio.run(fresh._unbooked_venue_stop_executions(
            fresh._market, now[0])) == [fire]
        claims, ambiguous = fresh._attribute_venue_bracket_execution(fire, fresh._market)
        assert not ambiguous
        assert [(pine_id, qty) for pine_id, _entry, _leg, qty in claims] == expected
        return
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(fire, plugin._market)

    assert [(event.pine_id, event.fill_qty) for event in events] == expected
    assert entered == []


@pytest.mark.parametrize('order', __test_helper_TWO_EXIT_ORDERS)
def __test_bybit_stop_loss_fire_after_another_exits_write_took_it_off_is_the_failsafes__(
        tmp_path, monkeypatch, order):
    """With a native fail-safe stop standing, that stop-loss fire is the fail-safe's.

    Once the venue took the first write no exit's stop-loss stood on the
    position, while the fail-safe stop of the ``Long`` entry's partial
    bracket did (the merge keeps it): the fire is booked as the parent's
    stop-loss, never as the exit whose row still declares one.
    """
    plugin, _store, _identity, first, second = __test_helper_two_exit_writes(
        tmp_path, monkeypatch, f"two-exit-failsafe-{order}", order)
    __test_helper_other_stop(plugin, monkeypatch, 'failsafe_journalled', 1_752_600_000_000)
    assert first.answered_ms is not None
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', (first.answered_ms + second.sent_ms) // 2), plugin._market)

    assert [(event.pine_id, event.from_entry, event.leg_type) for event in events] == [
        ('SL-part', 'Long', LegType.STOP_LOSS)]
    assert entered == []


@pytest.mark.parametrize('carrier', ['none', 'failsafe_journalled', 'unproven_journalled'])
@pytest.mark.parametrize('at', ['start_band', 'attach_band'])
def __test_bybit_stop_fire_in_a_second_exits_attach_band_is_split_between_both__(
        tmp_path, monkeypatch, at, carrier):
    """A fire around a second netting exit's attach is the run's: both stops carried the field.

    ``Trail-X`` stood long before ``Trail-Y`` attached. Before the venue took
    ``Trail-Y``'s write the position carried ``Trail-X``'s stop-loss, after
    it ``Trail-Y``'s: whichever it was, the run's stop fired, and nothing else
    on the position can have been what fired, whatever else stood there.
    The fire covering both exits while ``Trail-Y``'s write was in flight is
    split between them oldest first. One stamped before ``Trail-Y``'s row
    was written (within the venue clock trail bound) is ``Trail-X``'s alone
    or split, by which side of the writing it executed on: ambiguous.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin(responses=[{}, {}])
    _attach_store(plugin, tmp_path, f"second-attach-band-{at}-{carrier}")
    asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    asyncio.run(plugin.execute_exit(__test_helper_trail_y()))
    second = next(row for row in _active_netting_ownership_rows(plugin)
                  if row.pine_entry_id == 'Trail-Y')
    attach = __test_helper_attach_writes(plugin, second)[-1]
    __test_helper_other_stop(plugin, monkeypatch, carrier, attach.sent_ms - 1)
    now[0] += 600_000
    exec_ms = (bracket_stood_since_ms(second) - 500 if at == 'start_band'
               else attach.sent_ms + 100)
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', exec_ms) | {'execQty': '0.004', 'closedSize': '0.004'}, plugin._market)

    if at == 'start_band':
        assert events == []
        assert entered == [True]
        return
    assert [(event.pine_id, event.fill_qty) for event in events] == [
        ('Trail-X', pytest.approx(0.002)), ('Trail-Y', pytest.approx(0.002))]
    assert entered == []


@pytest.mark.parametrize('retirement', ['landed', 'unknown_then_retried'])
@pytest.mark.parametrize('at', ['retirement_band', 'before_release', 'after_release'])
def __test_bybit_hedge_co_owner_retirement_keeps_the_legs_stop_and_splits_by_what_stood__(
        tmp_path, monkeypatch, retirement, at):
    """A hedge leg's stop fire while one of two exits owning it is retired.

    The core sends the retirement as the leg's whole protection merged over
    the exits still owning it: ``Y``'s stop-loss stays on the leg, so the
    field never left the venue and the fire is the leg's. Up to the retired
    row's release both exits stood and the fire covering both is split
    between them. Within the venue clock bound after the release it may have
    executed before or after it, and the two book differently: ambiguous. An
    unknown-outcome retirement retried minutes later changes none of that.
    """
    from pynecore.core.broker.store_helpers import (
        BRACKET_OWN_STATE_CLEARING, EXTRAS_KEY_BRACKET_OWN_CLEAR_COID,
    )
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, f"hedge-retire-{retirement}-{at}")
    __test_helper_hedge_attach(plugin, exit_id='X', from_entry='S', attach_coid='attach-x')
    __test_helper_hedge_attach(plugin, exit_id='Y', from_entry='S2', attach_coid='attach-y')
    now[0] += 600_000
    __test_helper_answer_trading_stop_after(plugin, monkeypatch, now)
    update_bracket_ownership_state(
        plugin.store_ctx, coid='attach-x:2', new_state=BRACKET_OWN_STATE_CLEARING,
        extras_patch={EXTRAS_KEY_BRACKET_OWN_CLEAR_COID: 'clear-attach-x'})

    def retire() -> None:
        asyncio.run(plugin.amend_bracket('BTCUSDT', '2', side='buy', tp_price=1879.0,
                                         sl_price=1887.0, trail_offset=None, qty=0.02,
                                         coid='clear-attach-x'))

    retired_ms = now[0]
    if retirement == 'unknown_then_retried':
        plugin._responses.append(BybitAPIError("server timeout", ret_code=10016))
        with pytest.raises(OrderDispositionUnknownError):
            retire()
        now[0] += 180_000
    plugin._responses.append({})
    retire()
    update_bracket_ownership_state(
        plugin.store_ctx, coid='attach-x:2', new_state=BRACKET_OWN_STATE_RELEASED,
        close_row=True)
    released = plugin.store_ctx.get_order('attach-x:2')
    assert released is not None and released.closed_ts_ms is not None
    exec_ms = {'retirement_band': retired_ms + 100, 'before_release': released.closed_ts_ms - 1,
               'after_release': released.closed_ts_ms + 5_000}[at]
    now[0] += 600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(_venue_stop_execution(
        execId='fire', orderId='venue-fire', stopOrderType='StopLoss', side='Buy',
        execQty='0.04', closedSize='0.04', execTime=str(exec_ms)), plugin._market)

    if at == 'after_release':
        assert events == []
        assert entered == [True]
        return
    assert [(event.pine_id, event.fill_qty) for event in events] == [
        ('X', pytest.approx(0.02)), ('Y', pytest.approx(0.02))]
    assert entered == []


@pytest.mark.parametrize('guard_record', [False, True])
def __test_bybit_fire_soon_after_a_legacy_attach_its_guard_record_shows_landed__(
        tmp_path, monkeypatch, guard_record):
    """A row written before the journal held its writes, its attach shown landed by its guard record.

    Its write's answer is known only from facts: the protection guard's
    record on the row holds a landed write, last written right after the
    attach. A fire two minutes later, with a native fail-safe stop standing,
    is then the exit's own; without that record the attach may still have
    been in flight (up to the bound on an attach's answer), and the fire may
    be the fail-safe's: ambiguous.
    """
    from pynecore.core.broker.store_helpers import create_bracket_ownership_row
    now = __test_helper_pin_clocks(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, f"legacy-attach-{guard_record}")
    coid = 'legacy-attach:0'
    create_bracket_ownership_row(
        plugin.store_ctx, coid=coid, symbol='BTCUSDT.P', side='sell', qty=0.002,
        intent_key='Trail-X\x00Long', pine_entry_id='Trail-X', from_entry='Long', leg_id='0',
        attach_coid='legacy-attach', tp_price=110000.0, sl_price=90000.0, trail_price=None,
        trail_offset=50.0)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None
    if guard_record:
        now[0] += 300
        levels = trading_stop_levels(110000.0, 90000.0, 5.0)
        write = plugin._expect_protection(trading_stop_key(0), levels, row_coid=coid)
        plugin._settle_protection(trading_stop_key(0), levels, write=write)
    __test_helper_other_stop(plugin, monkeypatch, 'failsafe_journalled', row.created_ts_ms - 60_000)
    now[0] += 3_600_000
    entered = __test_helper_record_verdicts(plugin, monkeypatch)

    events = plugin._backfill_one_execution(__test_helper_netting_stop_fire(
        'fire', bracket_stood_since_ms(row) + 120_000), plugin._market)

    assert [event.pine_id for event in events] == (['Trail-X'] if guard_record else [])
    assert entered == ([] if guard_record else [True])


@pytest.mark.parametrize('case', ['before_cancel', 'after_cancel_bound', 'pending_old_stop'])
def __test_bybit_restart_adoption_keeps_what_the_live_attribution_books__(
        tmp_path, monkeypatch, case):
    """The restart adoption keeps a fire exactly when the live attribution books it.

    Read from the same rows, handovers and writes: a fire of an exit's stop
    before its cancel released the row, one past the venue clock bound after
    that release, and one of a stop whose re-attach's write was in flight,
    all while the run holds the entry the exit protects.
    """
    now = __test_helper_pin_clocks(monkeypatch)
    verdicts = []
    for path in ('live', 'adoption'):
        plugin, store, identity = __test_helper_open_probe_run(
            tmp_path, f"equivalence-{case}-{path}")
        plugin.store_ctx.upsert_order(
            'entry-1', symbol='BTCUSDT', side='buy', qty=0.002, filled_qty=0.002,
            state='confirmed', intent_key='entry-1', pine_entry_id='Long',
            extras={'kind': ENTRY_KIND_POSITION})
        plugin._responses.extend([{}, {}])
        asyncio.run(plugin.execute_exit(_trail_exit_envelope()))
        coid = _active_netting_ownership_rows(plugin)[0].client_order_id
        now[0] += 600_000
        if case == 'pending_old_stop':
            fired_ms = now[0] - 60_000
            plugin._responses[:] = [BybitAPIError("Server Timeout", ret_code=10000),
                                    BybitConnectionError("down"), BybitConnectionError("down")]
            with pytest.raises(BracketAttachAfterFillRejectedError):
                asyncio.run(plugin.modify_exit(_trail_exit_envelope(),
                                               _trail_exit_envelope(sl_price=None)))
        else:
            fired_ms = now[0]
            now[0] += 60_000
            assert __test_helper_cancel_trail_exit(plugin) is True
            released = plugin.store_ctx.get_order(coid)
            assert released is not None and released.closed_ts_ms is not None
            if case == 'after_cancel_bound':
                fired_ms = released.closed_ts_ms + VENUE_CLOCK_LEAD_MAX_MS + 1
        now[0] += 600_000
        fired = __test_helper_netting_stop_fire(f"fire-{path}", fired_ms)
        if path == 'live':
            verdicts.append(bool(plugin._backfill_one_execution(fired, plugin._market)))
            continue
        fresh = __test_helper_restart(plugin, store, identity)

        monkeypatch.setattr(fresh, '_drain_deriv_exec_window',
                            __test_helper_window_drain([fired]))
        verdicts.append(bool(asyncio.run(fresh._unbooked_venue_stop_executions(
            fresh._market, now[0]))))

    assert verdicts == {'before_cancel': [True, True], 'after_cancel_bound': [False, False],
                        'pending_old_stop': [True, True]}[case]


def __test_bybit_netting_venue_trailing_fill_attributes__(tmp_path, monkeypatch):
    """A coid-less TrailingStop execution books as the netting exit's leg.

    The one-way mirror of the hedge attribution test: the ownership row
    keyed on leg id '0' is the proof, and ``stopOrderType`` TrailingStop
    maps to the TRAILING_STOP leg type.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    _attach_store(plugin, tmp_path, "net-attr")
    # The trailing exit's row carries the trailing distance the fire comes
    # from: the venue fires it under its own ``stopOrderType``.
    _seed_bracket_ownership(plugin, exit_id='Trail-X', from_entry='Long',
                            leg_id='0', attach_coid='attach-n', trail_offset=50.0)

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(stopOrderType='TrailingStop')],
    }, plugin._market)

    assert len(events) == 1
    assert events[0].leg_type is LegType.TRAILING_STOP
    assert events[0].pine_id == 'Trail-X'
    assert events[0].from_entry == 'Long'
    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored')) == []


def __test_bybit_pyramid_shared_stop_fill_splits_across_owners__(tmp_path, monkeypatch):
    """One 'Full' stop closing a pyramid books EVERY owning exit's slice.

    Measured live (cycle 31): three pyramid exits amended the ONE shared
    hedge-leg trading stop; when it fired, the single venue order closed
    all 0.06 and the old refuse-on-ambiguity left the whole journal
    exposure stale — the reversal then netted against phantom longs and
    the run ended venue -0.06 vs book +0.02. Same-leg candidates whose
    quantities sum to the execution are the pyramid shape and must split
    FIFO, one fill event per exit.
    """
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "pyramid-split")
    for exit_id, from_entry, coid in (
            ('L1-X', 'L1', 'attach-1'),
            ('L2-X', 'L2', 'attach-2'),
            ('L3-X', 'L3', 'attach-3'),
    ):
        _seed_bracket_ownership(plugin, side='sell', exit_id=exit_id,
                                from_entry=from_entry, leg_id='1',
                                attach_coid=coid)

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(
            side='Sell', execQty='0.06', closedSize='0.06',
            execFee='0.03', execId='vs-split',
        )],
    }, plugin._market)

    assert [e.pine_id for e in events] == ['L1-X', 'L2-X', 'L3-X']
    assert [e.from_entry for e in events] == ['L1', 'L2', 'L3']
    assert all(e.leg_type is LegType.STOP_LOSS for e in events)
    assert [e.fill_qty for e in events] == pytest.approx([0.02, 0.02, 0.02])
    # The core dedups fills on ``fill_id``: slices sharing the venue id would
    # book only the first exit (cycle 219: book stuck two legs short of flat).
    assert [e.fill_id for e in events] == [
        'vs-split#L1-X#L1', 'vs-split#L2-X#L2', 'vs-split#L3-X#L3',
    ]
    attributed = list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'venue_bracket_fill_attributed'))
    assert len(attributed) == 3
    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored')) == []


def __test_bybit_partial_shared_stop_slice_still_refuses__(tmp_path):
    """A slice smaller than the owners' total stays refused (no guessing)."""
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "pyramid-partial")
    _seed_bracket_ownership(plugin, side='sell', exit_id='L1-X',
                            from_entry='L1', leg_id='1', attach_coid='a1')
    _seed_bracket_ownership(plugin, side='sell', exit_id='L2-X',
                            from_entry='L2', leg_id='1', attach_coid='a2')

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(
            side='Sell', execQty='0.03', closedSize='0.03',
            execId='vs-partial',
        )],
    }, plugin._market)

    assert events == []
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1


def __test_bybit_cross_leg_owners_still_refuse__(tmp_path):
    """Same-side owners on DIFFERENT legs never split — that is a real
    ambiguity (mid-reversal double-sided state), not the pyramid shape."""
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "cross-leg")
    _seed_bracket_ownership(plugin, side='sell', exit_id='L1-X',
                            from_entry='L1', leg_id='1', attach_coid='a1')
    _seed_bracket_ownership(plugin, side='sell', exit_id='Z-X',
                            from_entry='Z', leg_id='0', attach_coid='a2')

    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [_venue_stop_execution(
            side='Sell', execQty='0.04', closedSize='0.04',
            execId='vs-crossleg',
        )],
    }, plugin._market)

    assert events == []
    assert len(list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored'))) == 1


def __test_bybit_pyramid_shared_stop_splits_in_backfill__(tmp_path, monkeypatch):
    """The reconnect backfill splits the shared-stop fill the same way."""
    _pin_store_clock(monkeypatch)
    plugin = _linear_plugin()
    plugin._position_mode = POSITION_MODE_HEDGE
    _attach_store(plugin, tmp_path, "pyramid-split-bf")
    for exit_id, from_entry, coid in (
            ('S1-X', 'S1', 'attach-1'),
            ('S2-X', 'S2', 'attach-2'),
    ):
        _seed_bracket_ownership(plugin, side='buy', exit_id=exit_id,
                                from_entry=from_entry, leg_id='2',
                                attach_coid=coid)

    events = plugin._backfill_one_execution(_venue_stop_execution(
        side='Buy', execQty='0.04', closedSize='0.04', execId='vs-split-bf',
    ), plugin._market)

    assert [e.pine_id for e in events] == ['S1-X', 'S2-X']
    assert [e.fill_qty for e in events] == pytest.approx([0.02, 0.02])
    assert [e.fill_id for e in events] == [
        'vs-split-bf#S1-X#S1', 'vs-split-bf#S2-X#S2',
    ]
    assert list(plugin.store_ctx.iter_events_by_kind_for_run_id(
        'external_activity_ignored')) == []


def __test_bybit_hung_read_resolves_as_connection_error_within_deadline__(monkeypatch):
    """A transport-hung GET must resolve as a retryable connection error.

    The sync engine serializes reads behind the in-flight one, so a GET that
    outlives the bridge timeout parks every later read (measured live: bybit
    cycle 94 and inverse cycle 49 — a venue REST outage left the first read
    in flight for 90 s while nothing fresh could go out). ``_READ_DEADLINE_S``
    must abandon the wait and surface ``BybitConnectionError`` (the state
    reads map it to ``ExchangeConnectionError``) so the engine parks the
    cycle and retries with a fresh read.
    """
    from pynecore_bybit import rest as rest_mod

    release = threading.Event()

    class _HungGet(_FakeBrokerBybit):
        def __call__(self, endpoint, params=None, *, method='get', body=None, auth=False):
            release.wait(1.0)
            raise AssertionError("released after the deadline fired")

    plugin = _HungGet()
    monkeypatch.setattr(rest_mod, '_READ_DEADLINE_S', 0.1)
    try:
        with pytest.raises(BybitConnectionError, match="did not complete"):
            asyncio.run(plugin._call('/v5/position/list', {'category': 'linear'}, auth=True))
    finally:
        release.set()


def __test_bybit_write_call_is_not_deadline_bounded__(monkeypatch):
    """Writes must NOT inherit the read deadline.

    Abandoning a slow POST mid-flight manufactures disposition-unknown
    ambiguity; the dispatch sites own write timeouts. A POST slower than
    ``_READ_DEADLINE_S`` must still complete normally.
    """
    from pynecore_bybit import rest as rest_mod

    class _SlowPost(_FakeBrokerBybit):
        def __call__(self, endpoint, params=None, *, method='get', body=None, auth=False):
            threading.Event().wait(0.3)
            return {'orderId': '1'}

    plugin = _SlowPost()
    monkeypatch.setattr(rest_mod, '_READ_DEADLINE_S', 0.1)
    result = asyncio.run(
        plugin._call('/v5/order/create', method='post', body={'symbol': 'BTCUSDT'}, auth=True)
    )
    assert result == {'orderId': '1'}


def __test_bybit_cancel_type_maps_to_venue_driven_cancel_reason__():
    """``cancelType`` rides on the cancelled event as the engine's cancel reason.

    ``CancelByReduceOnly`` (the venue squeezed a reduce-only order after the
    net position shrank — measured live on the inverse pyramid) and the OCO
    sibling-trigger types are venue-driven; a user cancel or a missing field
    carries no reason, so the engine's unexpected-cancel policy still applies.
    """
    from pynecore.core.broker.models import (
        CANCEL_REASON_VENUE_OCA, CANCEL_REASON_VENUE_REDUCE_ONLY,
    )
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None
    plugin._record_identity('coid-tp', pine_id='TP/SL', from_entry='Long',
                            leg_type=LegType.TAKE_PROFIT, qty=0.002)

    def cancelled(cancel_type: str | None) -> dict:
        row = {'symbol': 'BTCUSDT', 'orderId': '403', 'orderLinkId': 'coid-tp',
               'orderStatus': 'Cancelled', 'side': 'Sell', 'orderType': 'Limit',
               'qty': '0.002', 'cumExecQty': '0', 'price': '110000',
               'reduceOnly': True, 'createdTime': '1752600000000'}
        if cancel_type is not None:
            row['cancelType'] = cancel_type
        return {'topic': 'order', 'data': [row]}

    reduce_only = plugin._translate_order_rows(cancelled('CancelByReduceOnly'), market)
    assert reduce_only[0].event_type == 'cancelled'
    assert reduce_only[0].cancel_reason == CANCEL_REASON_VENUE_REDUCE_ONLY
    oco = plugin._translate_order_rows(
        cancelled('CancelByOCOTpCanceledBySlTriggered'), market,
    )
    assert oco[0].cancel_reason == CANCEL_REASON_VENUE_OCA
    assert plugin._translate_order_rows(cancelled('CancelByUser'), market)[0].cancel_reason is None
    assert plugin._translate_order_rows(cancelled(None), market)[0].cancel_reason is None


def _inverse_entry_and_fill(plugin, *, pine_id: str, price: float, qty: float = 0.002,
                            exec_id: str) -> str:
    """Dispatch a LIMIT entry anchored at ``price`` and fill it whole; returns the coid."""
    market = plugin._market
    asyncio.run(plugin.execute_entry(_entry_envelope(
        symbol='BTCUSD', pine_id=pine_id, qty=qty,
        order_type=OrderType.LIMIT, limit=price,
    )))
    _, _, body = plugin.calls[-1]
    coid = body['orderLinkId']
    plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': exec_id, 'orderId': exec_id, 'orderLinkId': coid,
            'side': 'Buy', 'execQty': body['qty'], 'execPrice': str(price),
            'execTime': '1752600000000',
        }],
    }, market)
    return coid


def _inverse_exit_envelope(*, exit_id: str, from_entry: str, qty: float) -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=ExitIntent(
            pine_id=exit_id, from_entry=from_entry, symbol='BTCUSD', side='sell',
            qty=qty, tp_price=78000.0, sl_price=76000.0,
        ),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )


def __test_bybit_inverse_exit_leg_anchors_on_its_parent_entry__():
    """A per-entry bracket converts at ITS entry's anchor, not the position average.

    Replays the 2026-09-02 pyramid shape: L1 at 76713.2 and L2 at 76819.8, both
    0.002 base -> 153 contracts each. L2's bracket must land on 153 at L2's
    anchor (the mirror average would put it a contract short after the amend),
    and the amend to the entry's filled base (153 / 76819.8) must stay at 153.
    """
    plugin = _inverse_plugin(responses=[{'orderId': str(n)} for n in range(1, 7)])
    _inverse_entry_and_fill(plugin, pine_id='L1', price=76713.2, exec_id='x1')
    l2_coid = _inverse_entry_and_fill(plugin, pine_id='L2', price=76819.8, exec_id='x2')
    assert plugin._inverse_net_contracts == 306.0

    old = _inverse_exit_envelope(exit_id='L2-X', from_entry='L2', qty=0.002)
    legs = asyncio.run(plugin.execute_exit(old))
    _, _, tp_body = plugin.calls[-2]
    _, _, sl_body = plugin.calls[-1]
    assert tp_body['qty'] == '153' and sl_body['qty'] == '153'
    tp_coid = tp_body['orderLinkId']
    assert plugin._wire_anchor[tp_coid] == plugin._wire_anchor[l2_coid] == Decimal('76819.8')
    # The core-facing base is exactly the entry's reported base.
    assert legs[0].qty == pytest.approx(153 / 76819.8)

    filled_base = 153 / 76819.8
    new = _inverse_exit_envelope(exit_id='L2-X', from_entry='L2', qty=filled_base)
    asyncio.run(plugin.modify_exit(old, new))
    _, _, tp_amend = plugin.calls[-2]
    _, _, sl_amend = plugin.calls[-1]
    assert tp_amend['qty'] == '153' and sl_amend['qty'] == '153'


def __test_bybit_inverse_exit_amend_rounds_to_the_nearest_contract__():
    """An amend at a pinned anchor below the entry price must not drop a contract.

    Replays bybit-inverse cycle 53 exactly: the L2-X legs were pinned at the
    mirror anchor 76713.2 while L2 had filled 153 contracts at 76819.8; the
    engine amended the bracket to the filled base (0.00199167) and the floor
    at the pinned anchor produced 152 — one contract short, the bracket
    outlived its SL fill and the venue's reduce-only cap cancelled its TP.
    """
    plugin = _inverse_plugin(responses=[{'orderId': str(n)} for n in range(1, 6)])
    _inverse_entry_and_fill(plugin, pine_id='L', price=76713.2, exec_id='x1')
    old = _inverse_exit_envelope(exit_id='L-X', from_entry='L', qty=0.002)
    asyncio.run(plugin.execute_exit(old))
    _, _, tp_body = plugin.calls[-1]
    # Pin the legacy (mirror) anchor the live legs carried.
    for kind_coid in (plugin.calls[-2][2]['orderLinkId'], tp_body['orderLinkId']):
        plugin._wire_anchor[kind_coid] = Decimal('76713.2')
    plugin._inverse_net_contracts = 306.0
    plugin._inverse_net_base = 153 / 76713.2 + 153 / 76819.8

    new = _inverse_exit_envelope(exit_id='L-X', from_entry='L', qty=153 / 76819.8)
    asyncio.run(plugin.modify_exit(old, new))
    _, _, tp_amend = plugin.calls[-2]
    _, _, sl_amend = plugin.calls[-1]
    assert tp_amend['qty'] == '153' and sl_amend['qty'] == '153'


def __test_bybit_inverse_exit_amend_is_capped_at_the_mirrored_position__():
    """An amend can never ask for more contracts than the venue nets.

    The pinned anchor is a per-leg conversion rate, not a position fact; if the
    mirrored net count is below the converted amend the order would exceed the
    reduce-only position and the venue would shrink or cancel it.
    """
    plugin = _inverse_plugin(responses=[{'orderId': str(n)} for n in range(1, 6)])
    _inverse_entry_and_fill(plugin, pine_id='L', price=76713.2, exec_id='x1')
    old = _inverse_exit_envelope(exit_id='L-X', from_entry='L', qty=0.002)
    asyncio.run(plugin.execute_exit(old))
    plugin._inverse_net_contracts = 100.0
    plugin._inverse_net_base = 100 / 76713.2

    new = _inverse_exit_envelope(exit_id='L-X', from_entry='L', qty=0.002)
    asyncio.run(plugin.modify_exit(old, new))
    _, _, tp_amend = plugin.calls[-2]
    _, _, sl_amend = plugin.calls[-1]
    assert tp_amend['qty'] == '100' and sl_amend['qty'] == '100'


def __test_traceback_wanted_only_for_unclassified_failures__():
    """Retryable venue faults log without a traceback; everything else keeps it"""
    assert traceback_wanted(BybitConnectionError("reset")) is False
    assert traceback_wanted(BybitError("unclassified")) is True
    assert traceback_wanted(RuntimeError("boom")) is True
    wrapped = RuntimeError("wrapped")
    wrapped.__cause__ = BybitConnectionError("dns miss")
    assert traceback_wanted(wrapped) is False


def __test_bybit_spot_port_transient_execution_read_is_one_warning_line__(caplog):
    """Spot port: a transport failure mid-read is one WARNING, no traceback"""
    plugin = _FakeBrokerBybit(responses=[BybitConnectionError("execution list down")])
    market = plugin._market
    assert market is not None
    port = spot_port_for(plugin, market)
    cursor = str(int(time.time() * 1000) - 60_000)
    with caplog.at_level(logging.WARNING, logger='pynecore_bybit'):
        batch = asyncio.run(port.fetch_executions(cursor))
    assert batch.conclusive is False
    records = [r for r in caplog.records if 'execution/list read failed' in r.getMessage()]
    assert len(records) == 1
    assert 'execution list down' in records[0].getMessage()
    assert not records[0].exc_info


def __test_bybit_inverse_restart_resumes_the_mirrored_base_of_the_run__(tmp_path):
    """A restart reports the base the run's fills booked, not the venue average.

    Replays bybit-inverse c432 / c433 / c436: a short of entries anchored at
    different prices survived the cycle rotation, and the next process seeded
    its mirror at the venue's average entry price. The core adopted a base a
    fraction of a contract off the binding book and rejected the stored book.
    The mirror the run stores with every change is resumed while the venue
    still holds its contracts; a venue that holds fewer of them, or none on
    that side, changed while no process ran and converts at its average.
    """
    plugin = _inverse_plugin(responses=[{'orderId': '1'}, {'orderId': '2'}])
    store = BrokerStore(tmp_path / "inverse-mirror.sqlite", plugin_name=plugin.plugin_name)
    identity = RunIdentity(strategy_id="mirror", symbol="BTCUSD", timeframe="1",
                           account_id="inverse-mirror")
    ctx = store.open_run(identity, script_source="// dup")
    plugin.store_ctx = ctx
    _inverse_entry_and_fill(plugin, pine_id='L1', price=76713.2, exec_id='x1')
    _inverse_entry_and_fill(plugin, pine_id='L2', price=77010.9, exec_id='x2')
    contracts = plugin._inverse_net_contracts
    booked = plugin._inverse_net_base
    assert contracts > 0.0 and booked > 0.0
    average = contracts / booked
    venue_average = round(average, 2)
    assert contracts / venue_average != pytest.approx(booked, rel=1e-9, abs=0.0)
    ctx.close()

    for venue_size, side, expected in (
            (contracts, 'Buy', booked),
            (contracts + 10, 'Buy', booked + 10 / venue_average),
            (contracts - 10, 'Buy', (contracts - 10) / venue_average),
            (contracts, 'Sell', -contracts / venue_average),
    ):
        restarted = _inverse_plugin()
        ctx = store.open_run(identity, script_source="// dup")
        restarted.store_ctx = ctx
        restarted._inverse_seed_net([_position_row(
            symbol='BTCUSD', size=str(int(venue_size)), side=side,
            avgPrice=str(venue_average),
        )])
        # What ``get_position`` reports to the core for that venue row.
        reported = restarted._inverse_core_size(side.lower(), venue_size, venue_average)
        signed = reported if side == 'Buy' else -reported
        assert signed == pytest.approx(expected, rel=1e-12, abs=0.0)
        ctx.close()
        # Every case starts from the run's own stored mirror again.
        restarted = _inverse_plugin()
        ctx = store.open_run(identity, script_source="// dup")
        restarted.store_ctx = ctx
        restarted._inverse_net_contracts = contracts
        restarted._inverse_net_base = booked
        restarted._persist_inverse_mirror()
        ctx.close()


def __test_bybit_inverse_coidless_full_close_snaps_to_the_mirrored_base__():
    """A venue trading-stop closing the whole position lands the book on exactly flat.

    Replays bybit-inverse cycle 119: an adopted 155-contract long (average
    77772.98) was closed by its trailing stop at 78155.6. The execution
    carries no ``orderLinkId``, so it has no anchor of its own; converting
    at the fill price reported 155 / 78155.6 base against a book of
    155 / 77772.98 and left a 9.8e-06 phantom the reversal then tried to
    close on a flat venue (rejected 110017 twice).
    """
    plugin = _inverse_plugin()
    market = plugin._market
    assert market is not None
    plugin._inverse_seed_net([_position_row(
        symbol='BTCUSD', size='155', side='Buy', avgPrice='77772.98',
    )])
    adopted_base = plugin._inverse_net_base
    event = plugin._fill_event({
        'execId': 'ts-1', 'orderId': 'venue-ts', 'orderLinkId': '',
        'side': 'Sell', 'execQty': '155', 'execPrice': '78155.6',
        'closedSize': '155', 'stopOrderType': 'TrailingStop',
        'execTime': '1758187500000',
    }, market, coid='', pine_id='L-X', from_entry='L', leg_type=LegType.TRAILING_STOP)
    assert event is not None
    assert event.fill_qty == pytest.approx(adopted_base, rel=1e-12)
    assert event.fill_qty != pytest.approx(155 / 78155.6, rel=1e-9)
    assert plugin._inverse_net_contracts == 0.0
    assert plugin._inverse_net_base == 0.0


def __test_bybit_inverse_coidless_partial_close_anchors_on_its_parent_entry__():
    """A partial coid-less reducing slice converts at the parent entry's anchor."""
    plugin = _inverse_plugin(responses=[{'orderId': '1'}])
    market = plugin._market
    assert market is not None
    _inverse_entry_and_fill(plugin, pine_id='L1', price=76713.2, exec_id='x1')
    assert plugin._inverse_net_contracts == 153.0
    event = plugin._fill_event({
        'execId': 'ts-2', 'orderId': 'venue-ts', 'orderLinkId': '',
        'side': 'Sell', 'execQty': '100', 'execPrice': '77000',
        'closedSize': '100', 'stopOrderType': 'PartialTakeProfit',
        'execTime': '1758187500000',
    }, market, coid='', pine_id='L1-X', from_entry='L1', leg_type=LegType.TAKE_PROFIT)
    assert event is not None
    assert event.fill_qty == pytest.approx(100 / 76713.2, rel=1e-12)
    assert plugin._inverse_net_contracts == 53.0

    # A slice larger than the mirrored position is not a full cover: it
    # keeps the anchor path rather than squeezing the excess into the snap.
    plugin = _inverse_plugin()
    plugin._inverse_seed_net([_position_row(
        symbol='BTCUSD', size='155', side='Buy', avgPrice='77772.98',
    )])
    event = plugin._fill_event({
        'execId': 'ts-3', 'orderId': 'venue-ts', 'orderLinkId': '',
        'side': 'Sell', 'execQty': '200', 'execPrice': '78000',
        'closedSize': '155', 'stopOrderType': 'StopLoss',
        'execTime': '1758187500000',
    }, market, coid='', pine_id='L-X', from_entry=None, leg_type=LegType.STOP_LOSS)
    assert event is not None
    assert event.fill_qty == pytest.approx(200 / 78000, rel=1e-12)


def _cancel_outcome_envelope() -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='BTCUSDT'), run_tag='t3st',
        bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )


def __test_cancel_with_outcome_transport_failure_raises_unknown__():
    """A cancel the venue never answered is not an UNKNOWN outcome.

    The sync engine's cancel-retry loop counts a returned ``UNKNOWN`` as a
    probe the venue answered; a refused connection must surface as
    ``OrderDispositionUnknownError`` instead so the probe is not counted as
    an answer against the stale grace.
    """
    plugin = _FakeBrokerBybit(responses=[BybitConnectionError("connection refused")])
    plugin._order_identity['coid-long'] = ('Long', None, LegType.ENTRY)
    with pytest.raises(OrderDispositionUnknownError) as exc:
        asyncio.run(plugin.execute_cancel_with_outcome(_cancel_outcome_envelope()))
    assert exc.value.client_order_id == 'coid-long'
    assert isinstance(exc.value.__cause__, BybitConnectionError)
    assert plugin.calls[-1][0] == '/v5/order/cancel'


def __test_cancel_addresses_only_the_live_dispatches_of_reused_ids__(tmp_path):
    """A filled or cancelled dispatch under the same Pine ids is not cancelled again.

    Replays bybit-spot cycle 309: the script reuses ``L-X`` / ``L`` for
    every bracket. The identity map still held the TP leg an earlier
    bracket had filled; re-cancelling it read back ``Filled`` and the
    live bracket's cancel came back ``ALREADY_FILLED`` — the spot
    full-close pre-clear then withheld the flat signal's close.
    """
    plugin = _FakeBrokerBybit()
    _attach_store(plugin, tmp_path, "reused-ids")
    plugin._broker_started = True
    store = plugin.store_ctx
    assert store is not None
    dispatches = [
        ('old-tp', 'L-X', 'L', LegType.TAKE_PROFIT, 'sell'),
        ('old-sl', 'L-X', 'L', LegType.STOP_LOSS, 'sell'),
        ('old-entry', 'L', None, LegType.ENTRY, 'buy'),
        ('live-tp', 'L-X', 'L', LegType.TAKE_PROFIT, 'sell'),
        ('live-sl', 'L-X', 'L', LegType.STOP_LOSS, 'sell'),
        ('live-entry', 'L', None, LegType.ENTRY, 'buy'),
    ]
    for coid, pine_id, from_entry, leg_type, side in dispatches:
        plugin._record_identity(coid, pine_id=pine_id, from_entry=from_entry,
                                leg_type=leg_type, qty=0.01)
        store.upsert_order(coid, symbol='BTCUSDT', side=side, qty=0.01, state='working')
    for coid in ('old-tp', 'old-sl', 'old-entry'):
        store.close_order(coid)

    plugin._responses = [{}, {}]
    outcome = asyncio.run(plugin.execute_cancel_with_outcome(DispatchEnvelope(
        intent=CancelIntent(pine_id='L-X', symbol='BTCUSDT', from_entry='L'),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    assert outcome is CancelDispositionOutcome.CANCEL_CONFIRMED
    assert [body['orderLinkId'] for _, _, body in plugin.calls] == ['live-tp', 'live-sl']

    plugin.calls.clear()
    plugin._responses = [{}]
    assert asyncio.run(plugin.execute_cancel(DispatchEnvelope(
        intent=CancelIntent(pine_id='L', symbol='BTCUSDT'),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    ))) is True
    assert [body['orderLinkId'] for _, _, body in plugin.calls] == ['live-entry']


def __test_cancel_with_outcome_server_side_failure_stays_unknown__():
    """An ambiguous server-side reply is a venue answer: UNKNOWN is returned."""
    plugin = _FakeBrokerBybit(responses=[BybitAPIError("server error", ret_code=10016)])
    plugin._order_identity['coid-long'] = ('Long', None, LegType.ENTRY)
    outcome = asyncio.run(plugin.execute_cancel_with_outcome(_cancel_outcome_envelope()))
    assert outcome is CancelDispositionOutcome.UNKNOWN


def __test_bybit_fill_events_carry_the_journal_quantity__(tmp_path):
    """The fill's ``journal_fill_qty`` is what the order's journal row ``filled_qty`` rises by.

    The core's restart check compares the booked cursor with the row, so the
    figure is the wire-domain execution: gross of a spot base-coin fee where
    ``fill_qty`` is fee-net, in contracts on inverse where ``fill_qty`` is base.
    """
    plugin = _FakeBrokerBybit()
    market = plugin._market
    assert market is not None and market.category == 'spot'
    store = BrokerStore(tmp_path / "journal_qty.sqlite", plugin_name=plugin.plugin_name)
    plugin.store_ctx = store.open_run(RunIdentity(
        strategy_id="journal_qty", symbol="BTCUSDT", timeframe="1", account_id="acct",
    ), script_source="// journal qty")
    plugin.store_ctx.upsert_order(
        'coid-buy', symbol='BTCUSDT', side='buy', qty=0.001, filled_qty=0.0,
        state='confirmed', pine_entry_id='L', extras={'kind': 'position'})
    plugin._record_identity('coid-buy', pine_id='L', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.001)
    events = plugin._translate_executions({
        'topic': 'execution',
        'data': [{
            'symbol': 'BTCUSDT', 'category': 'spot', 'execType': 'Trade',
            'execId': 'jq-buy', 'orderId': '951', 'orderLinkId': 'coid-buy',
            'side': 'Buy', 'execQty': '0.001', 'execPrice': '64345.6',
            'execFee': '0.000001', 'feeCurrency': 'BTC', 'execTime': '1752600000000',
        }],
    }, market)
    assert len(events) == 1
    assert events[0].fill_qty == pytest.approx(0.000999)
    row = plugin.store_ctx.get_order('coid-buy')
    assert row is not None
    assert events[0].journal_fill_qty == pytest.approx(0.001) == row.filled_qty
    store.close()

    inverse = _inverse_plugin(responses=[{'orderId': '921'}])
    inverse_market = inverse._market
    assert inverse_market is not None
    inverse._last_price = 100000.0
    asyncio.run(inverse.execute_entry(_entry_envelope(symbol='BTCUSD', qty=0.0015)))
    _, _, body = inverse.calls[-1]
    events = inverse._translate_executions({
        'topic': 'execution',
        'data': [{
            'category': 'inverse', 'symbol': 'BTCUSD', 'execType': 'Trade',
            'execId': 'jq-inv', 'orderId': '921', 'orderLinkId': body['orderLinkId'],
            'side': 'Buy', 'execQty': '100', 'execPrice': '100500',
            'execFee': '0.0000006', 'execTime': '1752600000000',
        }],
    }, inverse_market)
    assert len(events) == 1
    assert events[0].fill_qty == pytest.approx(0.001)
    assert events[0].journal_fill_qty == 100.0


__test_helper_ENTRY_COID = 'coid-entry'

__test_helper_ORDER_NOT_FOUND = 170213

#: The cancel probe's answer per entry-order state, the same in the running
#: process and after a restart (the probe has one verdict for both).
__test_helper_CANCEL_PROBE_EXPECTED = {
    'working': CancelDispositionOutcome.UNKNOWN,
    'partially_filled_working': CancelDispositionOutcome.ALREADY_FILLED,
    'cancelled_zero_fill': CancelDispositionOutcome.CANCEL_CONFIRMED,
    'cancelled_after_partial_fill': CancelDispositionOutcome.ALREADY_FILLED,
    'rejected_at_create': CancelDispositionOutcome.CANCEL_CONFIRMED,
    'rejected_after_ack': CancelDispositionOutcome.CANCEL_CONFIRMED,
    'filled_open': CancelDispositionOutcome.ALREADY_FILLED,
    'filled_open_history_gone': CancelDispositionOutcome.ALREADY_FILLED,
    'filled_closed_flat': CancelDispositionOutcome.FILLED_AND_CLOSED,
    'filled_closed_by_netting': CancelDispositionOutcome.UNKNOWN,
    'never_reached_no_row': CancelDispositionOutcome.UNKNOWN,
    'never_reached_pending_row': CancelDispositionOutcome.UNKNOWN,
    'rejected_on_absence_still_absent': CancelDispositionOutcome.CANCEL_CONFIRMED,
    'rejected_on_absence_shows_filled': CancelDispositionOutcome.UNKNOWN,
}


def __test_helper_open_probe_run(tmp_path, name: str):
    """A linear plugin with a fresh store run; returns ``(plugin, store, identity)``."""
    plugin = _linear_plugin()
    store = BrokerStore(tmp_path / f"{name}.sqlite", plugin_name=plugin.plugin_name)
    identity = RunIdentity(
        strategy_id="probe", symbol="BTCUSDT", timeframe="1", account_id=f"probe-{name}",
    )
    plugin.store_ctx = store.open_run(identity, script_source="// probe")
    return plugin, store, identity


def __test_helper_restart(plugin, store, identity):
    """End the plugin's process instance and start a new one on the same run."""
    plugin.store_ctx.close()
    fresh = _linear_plugin()
    fresh.store_ctx = store.open_run(identity, script_source="// probe")
    return fresh


def __test_helper_entry_row(plugin, *, filled: float = 0.0, state: str = 'confirmed',
                            order_id: str | None = '601') -> None:
    """Journal the working LIMIT entry ``Long`` the cancel aims at."""
    coid = __test_helper_ENTRY_COID
    plugin._record_identity(coid, pine_id='Long', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.01)
    extras: dict = {'kind': ENTRY_KIND_WORKING}
    if order_id is not None:
        extras['order_id'] = order_id
    plugin.store_ctx.upsert_order(
        coid, symbol='BTCUSDT', side='buy', qty=0.01, filled_qty=filled, state=state,
        intent_key='Long', pine_entry_id='Long', exchange_order_id=order_id,
        extras=extras,
    )


def __test_helper_venue_order(plugin, coid: str, status: str, cum_exec: str | None) -> dict:
    """One venue order object of ``coid`` as the order endpoints and push return it."""
    row = plugin.store_ctx.get_order_for_run_id(coid)
    created = row.created_ts_ms if row is not None else int(epoch_time() * 1000)
    order = {
        'symbol': 'BTCUSDT', 'orderId': '601', 'orderLinkId': coid,
        'orderStatus': status, 'side': 'Buy', 'orderType': 'Limit', 'qty': '0.01',
        'price': '90000', 'createdTime': str(created),
    }
    if cum_exec is not None:
        order['cumExecQty'] = cum_exec
    return order


def __test_helper_order_push(plugin, coid: str, status: str, cum_exec: str | None) -> None:
    """Deliver one private ``order`` push of ``coid``."""
    plugin._translate_order_rows({
        'topic': 'order',
        'data': [__test_helper_venue_order(plugin, coid, status, cum_exec)],
    }, plugin._market)


def __test_helper_prepare_cancel_probe(plugin, state: str) -> list:
    """Journal one entry-order state; returns the venue answers the probe will read.

    The answers are what the venue holds for the state: the cancel request's
    reply, then the ``orderLinkId`` read (open set, then history).
    """
    coid = __test_helper_ENTRY_COID
    not_found = BybitAPIError("order not exists", ret_code=__test_helper_ORDER_NOT_FOUND)
    nothing = {'list': []}
    if state == 'working':
        __test_helper_entry_row(plugin)
        return [{}]
    if state == 'partially_filled_working':
        __test_helper_entry_row(plugin, filled=0.004)
        return [{}]
    if state == 'cancelled_zero_fill':
        __test_helper_entry_row(plugin)
        __test_helper_order_push(plugin, coid, 'Cancelled', '0')
        return []
    if state == 'cancelled_after_partial_fill':
        __test_helper_entry_row(plugin, filled=0.004)
        __test_helper_order_push(plugin, coid, 'PartiallyFilledCanceled', '0.004')
        order = __test_helper_venue_order(plugin, coid, 'PartiallyFilledCanceled', '0.004')
        return [not_found, nothing, {'list': [order]}]
    if state == 'rejected_at_create':
        __test_helper_entry_row(plugin, state='submitted', order_id=None)
        mark_rejected(plugin.store_ctx, coid=coid)
        return []
    if state == 'rejected_after_ack':
        __test_helper_entry_row(plugin)
        __test_helper_order_push(plugin, coid, 'Rejected', '0')
        return []
    if state == 'filled_open':
        __test_helper_entry_row(plugin, filled=0.01)
        order = __test_helper_venue_order(plugin, coid, 'Filled', '0.01')
        return [not_found, nothing, {'list': [order]}]
    if state == 'filled_open_history_gone':
        __test_helper_entry_row(plugin, filled=0.01)
        return [not_found, nothing, nothing]
    if state == 'filled_closed_flat':
        __test_helper_entry_row(plugin, filled=0.01)
        plugin._deriv_is_flat = lambda: True
        plugin._sweep_waits_for_ledger = lambda: False
        plugin._close_entry_rows_when_flat(plugin._market)
        assert plugin.store_ctx.get_order(coid).closed_ts_ms is not None
        return []
    if state == 'filled_closed_by_netting':
        __test_helper_entry_row(plugin, filled=0.01)
        plugin._net_entry_row(plugin.store_ctx.get_order(coid), 0.01)
        assert plugin.store_ctx.get_order(coid).closed_ts_ms is not None
        order = __test_helper_venue_order(plugin, coid, 'Filled', '0.01')
        return [nothing, {'list': [order]}]
    if state == 'never_reached_no_row':
        return []
    if state.startswith('rejected_on_absence'):
        # A dispatch whose answer was lost, rejected by the parked-dispatch
        # resolver after three lookups that did not find it: an inference,
        # so the probe reads the venue again before it confirms the cancel.
        __test_helper_entry_row(plugin, state='disposition_unknown', order_id=None)
        aged_now = epoch_time() + 3600.0
        resolver = ParkedDispatchResolver(venue="Bybit", log=logging.getLogger(__name__),
                                          clock=lambda: aged_now)

        async def absent(_row):
            return ParkedVerdict(ParkedOutcome.ABSENT)

        for _ in range(3):
            asyncio.run(resolver.resolve(plugin.store_ctx, absent))
        row = plugin.store_ctx.get_order(coid)
        assert row is not None and row.state == 'rejected' and row.closed_ts_ms is not None
        if state == 'rejected_on_absence_still_absent':
            return [nothing, nothing]
        order = __test_helper_venue_order(plugin, coid, 'Filled', '0.01')
        return [nothing, {'list': [order]}]
    assert state == 'never_reached_pending_row'
    __test_helper_entry_row(plugin, state='submitted', order_id=None)
    return [not_found, nothing, nothing]


@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
@pytest.mark.parametrize('state', list(__test_helper_CANCEL_PROBE_EXPECTED))
def __test_bybit_cancel_probe_answers_from_the_order_state__(tmp_path, state, restart):
    """The cancel probe's answer for every state the entry order can be in.

    The answer is :data:`__test_helper_CANCEL_PROBE_EXPECTED`, in the process
    that journaled the state and in a new process instance of the run alike:
    a row closed before the restart stays with the prior instance, and a live
    one is adopted. An ended order is answered from the journal, reading the
    venue only when the journal proves nothing, and an outcome that neither
    proves stays UNKNOWN. Every venue read the probe makes is one of the
    state's canned answers, and all of them are used.
    """
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, state)
    responses = __test_helper_prepare_cancel_probe(plugin, state)
    if restart:
        plugin = __test_helper_restart(plugin, store, identity)
    plugin._responses = list(responses)
    outcome = asyncio.run(plugin.execute_cancel_with_outcome(_entry_cancel_envelope()))
    assert outcome is __test_helper_CANCEL_PROBE_EXPECTED[state]
    assert plugin._responses == []
    plugin.store_ctx.close()


@pytest.mark.parametrize(('status', 'cum_exec', 'expected'), [
    ('Cancelled', '0', CancelDispositionOutcome.CANCEL_CONFIRMED),
    ('Filled', '0.01', CancelDispositionOutcome.ALREADY_FILLED),
    ('PartiallyFilledCanceled', '0.004', CancelDispositionOutcome.ALREADY_FILLED),
], ids=['cancelled', 'filled_after_ack', 'partially_filled_after_ack'])
def __test_bybit_entry_cancel_ack_is_settled_by_the_next_probe__(
        tmp_path, status, cum_exec, expected):
    """A clean cancel ACK of an entry proves no unfilled end; the next probe settles it.

    Bybit processes a cancel request asynchronously, and a fill can still win
    after the ACK. The first probe therefore answers UNKNOWN (the core keeps
    the legs cancel-tentative); the next one finds the order gone, reads it
    back by ``orderLinkId`` and answers from the ended order.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, f"ack-{status}")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    plugin._responses = [{}]
    outcome = asyncio.run(plugin.execute_cancel_with_outcome(_entry_cancel_envelope()))
    assert outcome is CancelDispositionOutcome.UNKNOWN
    not_found = BybitAPIError("order not exists", ret_code=__test_helper_ORDER_NOT_FOUND)
    order = __test_helper_venue_order(plugin, coid, status, cum_exec)
    plugin._responses = [not_found, {'list': []}, {'list': [order]}]
    outcome = asyncio.run(plugin.execute_cancel_with_outcome(_entry_cancel_envelope()))
    assert outcome is expected
    assert plugin._responses == []
    plugin.store_ctx.close()


def __test_bybit_entry_cancel_ack_then_unfilled_push_confirms_the_cancel__(tmp_path):
    """After a cancel ACK, the terminal push proving zero fills lets the probe confirm."""
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, "ack-push")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    plugin._responses = [{}]
    outcome = asyncio.run(plugin.execute_cancel_with_outcome(_entry_cancel_envelope()))
    assert outcome is CancelDispositionOutcome.UNKNOWN
    __test_helper_order_push(plugin, coid, 'Cancelled', '0')
    plugin._responses = []
    outcome = asyncio.run(plugin.execute_cancel_with_outcome(_entry_cancel_envelope()))
    assert outcome is CancelDispositionOutcome.CANCEL_CONFIRMED
    plugin.store_ctx.close()


@pytest.mark.parametrize('status', ['PartiallyFilledCanceled', 'Filled'])
def __test_bybit_executed_status_with_zero_cum_exec_is_no_unfilled_proof__(tmp_path, status):
    """An ended entry whose status states an execution but whose figure is zero proves nothing.

    Neither the push nor the disappearance readback may journal the zero as
    the proof that the entry never executed: the cancel probe would confirm
    the cancel from it and the core would abort the entry's protection.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, f"contradictory-{status}")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    if status == 'PartiallyFilledCanceled':
        __test_helper_order_push(plugin, coid, status, '0')
    order = __test_helper_venue_order(plugin, coid, status, '0')

    async def lookup(_market, _coid):
        return order, True

    plugin._confirm_lookup = lookup
    row = plugin.store_ctx.get_order(coid)
    assert row is not None
    confirmation = asyncio.run(plugin._confirm_vanished_order(plugin._market, row))
    assert confirmation.resolution.name == 'INCONCLUSIVE'
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert ENTRY_CANCEL_CUM_EXEC_EXTRA not in (row.extras or {})
    assert plugin._entry_cancel_verdict(row, None) is CancelDispositionOutcome.UNKNOWN
    plugin.store_ctx.close()


def __test_helper_close_row(plugin) -> str:
    """Dispatch a one-way market close through the plugin; returns its client order id."""
    plugin._responses = [{'orderId': '701'}]
    asyncio.run(plugin.execute_close(DispatchEnvelope(
        intent=CloseIntent(pine_id='Long', symbol='BTCUSDT', side='sell', qty=0.004),
        run_tag='t3st', bar_ts_ms=1_752_600_000_000, coid_max_len=36,
    )))
    _, _, body = plugin.calls[-1]
    return body['orderLinkId']


def __test_helper_held_close_outcome(store_ctx, coid: str) -> str:
    """The core's verdict on a held partial-bracket close, read from ``store_ctx``."""
    engine = SimpleNamespace(_store_ctx=store_ctx, _broker=SimpleNamespace())
    engine._held_order_close_outcome = (
        lambda close_coid: OrderSyncEngine._held_order_close_outcome(engine, close_coid))
    return OrderSyncEngine._held_trigger_close_outcome(engine, coid).outcome


@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
@pytest.mark.parametrize(('ending', 'expected'), [
    (None, 'working'),
    (('fill', '0.004'), 'sent'),
    (('Cancelled', '0'), 'refused'),
    (('Deactivated', '0'), 'refused'),
    (('Rejected', '0'), 'refused'),
    (('PartiallyFilledCanceled', '0.002'), 'partial'),
    (('Cancelled', '0.002'), 'partial'),
    (('Cancelled', '0.004'), 'sent'),
    (('PartiallyFilledCanceled', '0'), 'working'),
    (('Cancelled', None), 'working'),
], ids=['working', 'filled', 'cancelled_zero_fill', 'deactivated_zero_fill',
        'rejected_zero_fill', 'cancelled_after_partial_fill', 'cancelled_with_fill',
        'cancelled_after_full_fill', 'contradictory_partial', 'no_cum_exec'])
def __test_bybit_close_row_ending_settles_the_held_close__(tmp_path, ending, expected, restart):
    """How a close's venue order ended decides the core's held-close verdict.

    The core settles a held partial-bracket close only from the close's
    journal: a filled quantity or a ``confirmed`` event is ``'sent'``, the
    core's ended-unfilled mark ``'refused'`` (the leg re-arms), its
    ended-partially mark ``'partial'`` (the leg re-arms for the rest), a live
    row the venue acknowledged ``'working'``, and an ended row with none of
    them ``'unknown'`` (quarantine). A cancel push with a zero ``cumExecQty``
    proves nothing executed (the row keeps its state: the venue did not
    refuse the order); a positive one proves the close executed that much,
    journaled as the completion event when it is the whole close and as the
    ended-partially mark with the figure otherwise, while the fill cursor is
    left to the bookings; a push without a ``cumExecQty``, or a contradictory
    one, proves nothing and leaves the row live (``'working'``) for a later
    push or the disappearance readback. A second copy of the push changes
    nothing.
    """
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, f"close-{expected}")
    coid = __test_helper_close_row(plugin)
    if ending is not None:
        status, cum_exec = ending
        if status == 'fill':
            plugin._translate_executions(_execution_push(coid, 'e-close', cum_exec),
                                         plugin._market)
        else:
            for _ in range(2):
                __test_helper_order_push(plugin, coid, status, cum_exec)
            row = plugin.store_ctx.get_order(coid)
            assert row is not None
            assert (row.closed_ts_ms is None) == (expected == 'working')
            assert row.filled_qty == 0.0
            executed_events = [
                key for key, event_coid, _xid, _payload
                in plugin.store_ctx.iter_events_by_kind_for_run_id('confirmed')
                if event_coid == coid]
            assert len(executed_events) == (1 if expected == 'sent' else 0)
            ended = {kind: [payload for _key, event_coid, _xid, payload
                            in plugin.store_ctx.iter_events_by_kind_for_run_id(kind)
                            if event_coid == coid]
                     for kind in (CLOSE_ENDED_UNFILLED_EVENT, CLOSE_ENDED_PARTIALLY_EVENT)}
            assert len(ended[CLOSE_ENDED_UNFILLED_EVENT]) == (1 if expected == 'refused' else 0)
            assert [payload[CLOSE_EXECUTED_QTY_KEY]
                    for payload in ended[CLOSE_ENDED_PARTIALLY_EVENT]] == (
                [float(cum_exec)] if expected == 'partial' else [])
            assert row.state != 'rejected'
    if restart:
        plugin = __test_helper_restart(plugin, store, identity)
    assert __test_helper_held_close_outcome(plugin.store_ctx, coid) == expected
    plugin.store_ctx.close()


@pytest.mark.parametrize(('cum_exec', 'expected'), [
    ('0', 'refused'), ('0.002', 'unknown'), (None, 'working'),
], ids=['zero_fill', 'unbooked_fill', 'no_cum_exec'])
def __test_bybit_vanished_close_row_journals_its_ending__(tmp_path, cum_exec, expected):
    """The disappearance pass settles a close whose cancel push went missing.

    It reads the order by ``orderLinkId``; a dead order with a zero
    ``cumExecQty`` is journaled as executing nothing before the row is
    retired, so the core re-arms the held leg instead of quarantining. A
    fill the row has not booked yet keeps the row live (the fill recovery
    books it), and so does an order without a ``cumExecQty``: it proves
    neither a fill nor its absence, so nothing is journaled or retired.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, f"vanish-{expected}")
    coid = __test_helper_close_row(plugin)
    order = __test_helper_venue_order(plugin, coid, 'Cancelled', cum_exec)

    async def lookup(_market, _coid):
        return order, True

    plugin._confirm_lookup = lookup
    row = plugin.store_ctx.get_order(coid)
    assert row is not None
    confirmation = asyncio.run(plugin._confirm_vanished_order(plugin._market, row))
    if cum_exec in ('0.002', None):
        assert confirmation.resolution.name == 'INCONCLUSIVE'
        assert plugin.store_ctx.get_order(coid).closed_ts_ms is None
        assert __test_helper_held_close_outcome(plugin.store_ctx, coid) == 'working'
        plugin.store_ctx.close()
        return
    assert confirmation.resolution.name == 'CANCELLED'
    plugin._retire_vanished_cancelled_row(row)
    assert plugin.store_ctx.get_order(coid).closed_ts_ms is not None
    assert __test_helper_held_close_outcome(plugin.store_ctx, coid) == expected
    plugin.store_ctx.close()


@pytest.mark.parametrize('status', ['Cancelled', 'Filled'])
@pytest.mark.parametrize('cum_exec', [None, 'nan', '-0.004', 'inf'],
                         ids=['missing', 'nan', 'negative', 'infinite'])
def __test_bybit_vanished_entry_without_cum_exec_is_not_proven_unfilled__(
        tmp_path, status, cum_exec):
    """An ended entry order without a readable ``cumExecQty`` keeps its row live.

    The disappearance verdict would otherwise retire the row with its empty
    fill cursor as the terminal figure, journal a zero as the proof that the
    entry never executed, and the cancel probe would then confirm the cancel
    from that proof without reading the venue again.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(
        tmp_path, f"vanish-entry-{status}-{cum_exec}")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    order = __test_helper_venue_order(plugin, coid, status, cum_exec)

    async def lookup(_market, _coid):
        return order, True

    plugin._confirm_lookup = lookup
    row = plugin.store_ctx.get_order(coid)
    assert row is not None
    confirmation = asyncio.run(plugin._confirm_vanished_order(plugin._market, row))
    assert confirmation.resolution.name == 'INCONCLUSIVE'
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert ENTRY_CANCEL_CUM_EXEC_EXTRA not in (row.extras or {})
    assert coid not in plugin._unbooked_fill_orders
    plugin.store_ctx.close()


@pytest.mark.parametrize('cum_exec', ['nan', '-0.002', 'inf'])
def __test_bybit_close_push_with_invalid_cum_exec_journals_nothing__(tmp_path, cum_exec):
    """A close's cancel push with a non-finite or negative ``cumExecQty`` proves nothing.

    No ending is journaled and the row stays live, so the core's held-close
    verdict stays ``'working'`` instead of reading a fabricated zero as
    ``'refused'``, and the later push that carries the figure still settles
    the close (a closed row would be read by neither that push nor the
    disappearance readback).
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, f"close-invalid-{cum_exec}")
    coid = __test_helper_close_row(plugin)
    __test_helper_order_push(plugin, coid, 'Cancelled', cum_exec)
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    for kind in (CLOSE_ENDED_UNFILLED_EVENT, CLOSE_ENDED_PARTIALLY_EVENT, 'confirmed'):
        assert [event_coid for _key, event_coid, _xid, _payload
                in plugin.store_ctx.iter_events_by_kind_for_run_id(kind)
                if event_coid == coid] == []
    assert __test_helper_held_close_outcome(plugin.store_ctx, coid) == 'working'
    __test_helper_order_push(plugin, coid, 'Cancelled', '0')
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is not None
    assert __test_helper_held_close_outcome(plugin.store_ctx, coid) == 'refused'
    plugin.store_ctx.close()


def __test_bybit_close_push_ahead_of_its_cursor_queues_the_fill_recovery__(tmp_path):
    """A terminal close push reporting executions the row has not booked queues them.

    The row closes on the push, but its trade and fee records are still owed:
    the per-order recovery must read the order's executions by ``orderId``,
    since the windowed backfill misses an execution indexed past its overlap.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, "close-recovery")
    coid = __test_helper_close_row(plugin)
    __test_helper_order_push(plugin, coid, 'PartiallyFilledCanceled', '0.002')
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is not None
    assert plugin._unbooked_fill_orders[coid] == ('601', Decimal('0.002'))
    assert plugin.fill_recovery_pending(['Long'])
    plugin.store_ctx.close()


def __test_bybit_close_push_without_unbooked_fills_queues_no_recovery__(tmp_path):
    """A close push whose ``cumExecQty`` the row's cursor already covers queues nothing."""
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, "close-no-recovery")
    coid = __test_helper_close_row(plugin)
    __test_helper_order_push(plugin, coid, 'Cancelled', '0')
    assert coid not in plugin._unbooked_fill_orders
    plugin.store_ctx.close()


# === Terminal events without the venue's executed quantity ===================

def __test_helper_settle_cancelled(plugin) -> list:
    """Run one cancel settlement pass; the events it handed over."""
    events: list = []
    asyncio.run(plugin._settle_cancelled_entries(plugin._market, events))
    return events


def __test_helper_history_readback(plugin, coid: str, status: str, cum_exec: str,
                                   cancel_type: str | None = None) -> list:
    """The ``orderLinkId`` read of an ended order: not open, found in history."""
    order = __test_helper_venue_order(plugin, coid, status, cum_exec)
    if cancel_type is not None:
        order['cancelType'] = cancel_type
    return [{'list': []}, {'list': [order]}]


@pytest.mark.parametrize(('status', 'event_type'), [
    ('Cancelled', 'cancelled'), ('Rejected', 'rejected'), ('PartiallyFilledCanceled', 'cancelled'),
], ids=['cancelled', 'rejected', 'contradictory_zero'])
def __test_bybit_terminal_push_without_cum_exec_keeps_the_entry_unproven__(
        tmp_path, status, event_type):
    """A terminal entry push without a usable ``cumExecQty`` proves no unfilled end.

    The event carries ``filled_qty_known=False`` (the core keeps the entry's
    mapping, legs and tentative state), the row stays live and owes the
    terminal event. The cancel settlement's history readback then delivers
    the same terminal event with the venue's quantity, exactly once.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, f"unproven-{status}")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    cum_exec = '0' if status == 'PartiallyFilledCanceled' else None
    order = __test_helper_venue_order(plugin, coid, status, cum_exec)
    order['cancelType'] = 'CancelByUser'
    events = plugin._translate_order_rows({'topic': 'order', 'data': [order]}, plugin._market)
    assert [e.event_type for e in events] == [event_type]
    pushed = events[0].order
    assert pushed.filled_qty_known is False and not pushed.proven_unexecuted
    assert pushed.filled_qty == 0.0 and pushed.client_order_id == coid
    row = plugin.store_ctx.get_order(coid)
    assert row is not None and row.closed_ts_ms is None
    assert row.extras[ENTRY_TERMINAL_EVENT_OWED_EXTRA] == {
        'event_type': event_type, 'cancel_type': 'CancelByUser',
    }

    # The readback is a known figure: the owed event goes out once.
    settled_status = 'Cancelled' if status == 'PartiallyFilledCanceled' else status
    plugin._responses = __test_helper_history_readback(plugin, coid, settled_status, '0')
    settled = __test_helper_settle_cancelled(plugin)
    assert plugin._responses == []
    assert [(e.event_type, e.pine_id, e.order.client_order_id) for e in settled] == \
        [(event_type, 'Long', coid)]
    assert settled[0].order.filled_qty_known is True and settled[0].order.proven_unexecuted
    row = plugin.store_ctx.get_order(coid)
    assert row.closed_ts_ms is not None
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA not in (row.extras or {})
    assert __test_helper_settle_cancelled(plugin) == []
    plugin.store_ctx.close()


def __test_bybit_owed_terminal_event_carries_the_readback_execution__(tmp_path):
    """The re-delivered terminal event carries the execution the history proves."""
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, "owed-executed")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    __test_helper_order_push(plugin, coid, 'Cancelled', None)
    # The obligation survives a restart: it is in the journal row.
    plugin = __test_helper_restart(plugin, store, identity)
    plugin._responses = __test_helper_history_readback(
        plugin, coid, 'PartiallyFilledCanceled', '0.004', cancel_type='CancelByUser')
    settled = __test_helper_settle_cancelled(plugin)
    assert [e.event_type for e in settled] == ['cancelled']
    assert settled[0].order.filled_qty == pytest.approx(0.004)
    assert settled[0].order.filled_qty_known is True
    row = plugin.store_ctx.get_order(coid)
    assert row.closed_ts_ms is None and row.qty == pytest.approx(0.004)
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA not in row.extras
    assert __test_helper_settle_cancelled(plugin) == []
    plugin.store_ctx.close()


def __test_helper_second_owed_entry(plugin) -> str:
    """Journal a second working entry ``Short`` and leave its terminal event owed."""
    coid = 'coid-entry-2'
    plugin._record_identity(coid, pine_id='Short', from_entry=None,
                            leg_type=LegType.ENTRY, qty=0.01)
    plugin.store_ctx.upsert_order(
        coid, symbol='BTCUSDT', side='sell', qty=0.01, filled_qty=0.0, state='confirmed',
        intent_key='Short', pine_entry_id='Short', exchange_order_id='602',
        extras={'kind': ENTRY_KIND_WORKING, 'order_id': '602'},
    )
    order = __test_helper_venue_order(plugin, coid, 'Cancelled', None)
    order['orderId'] = '602'
    plugin._translate_order_rows({'topic': 'order', 'data': [order]}, plugin._market)
    return coid


def __test_bybit_owed_terminal_event_survives_a_later_lookup_failure__(tmp_path, monkeypatch):
    """A settled owed event is handed over before the next row's lookup can fail.

    The first owed entry settles (its mark cleared, its row closed); the
    second entry's lookup raises. The first event is already in the caller's
    list, so the reconcile wrapper moves it to the outbox.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, "owed-two")
    __test_helper_entry_row(plugin)
    first = __test_helper_ENTRY_COID
    __test_helper_order_push(plugin, first, 'Cancelled', None)
    second = __test_helper_second_owed_entry(plugin)
    readback = __test_helper_venue_order(plugin, first, 'Cancelled', '0')

    async def lookup(_market, coid):
        if coid == second:
            raise RuntimeError("lookup failed")
        return readback, True

    monkeypatch.setattr(plugin, '_confirm_lookup', lookup)
    events: list = []
    with pytest.raises(RuntimeError):
        asyncio.run(plugin._settle_cancelled_entries(plugin._market, events))
    assert [(e.event_type, e.order.client_order_id, e.order.filled_qty_known)
            for e in events] == [('cancelled', first, True)]
    assert plugin.store_ctx.get_order(first).closed_ts_ms is not None
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA in plugin.store_ctx.get_order(second).extras
    plugin.store_ctx.close()


def __test_bybit_ready_owed_terminal_event_is_redelivered_after_a_restart__(tmp_path):
    """An owed event the engine never applied goes out once from the next process.

    The engine's durable fill-evidence hold of the entry is what the owed
    event releases: while it stands after a restart, the ready record is
    re-delivered once per process; once the engine released it (it applied
    the event), a restart re-delivers nothing.
    """
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, "owed-ready")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    __test_helper_order_push(plugin, coid, 'Cancelled', None)
    # The engine deferred the unknown-quantity event and persisted its hold.
    plugin.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {
        'Long': {'order_ids': ['601'], 'since_ms': 0, 'expired': False},
    })
    plugin._responses = __test_helper_history_readback(
        plugin, coid, 'Cancelled', '0', cancel_type='CancelByUser')
    settled = __test_helper_settle_cancelled(plugin)
    assert [e.event_type for e in settled] == ['cancelled']
    assert plugin.store_ctx.get_order(coid).closed_ts_ms is not None

    # The process stopped before the engine applied the event: the hold stands.
    plugin = __test_helper_restart(plugin, store, identity)
    redelivered = __test_helper_settle_cancelled(plugin)
    assert [(e.event_type, e.pine_id, e.order.client_order_id, e.order.filled_qty_known,
             e.cancel_reason) for e in redelivered] == \
        [('cancelled', 'Long', coid, True, settled[0].cancel_reason)]
    assert __test_helper_settle_cancelled(plugin) == []

    # The engine applied it and released the hold.
    plugin.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {},
                                          removed=['Long'])
    plugin = __test_helper_restart(plugin, store, identity)
    assert __test_helper_settle_cancelled(plugin) == []
    plugin.store_ctx.close()


def __test_bybit_ready_owed_terminal_event_held_by_intent_key_is_redelivered__(tmp_path):
    """A hold that names the entry by intent key only still gets its owed event."""
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, "owed-key")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    __test_helper_order_push(plugin, coid, 'Cancelled', None)
    plugin.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {
        'Long': {'order_ids': [], 'since_ms': 0, 'expired': False},
    })
    plugin._responses = __test_helper_history_readback(
        plugin, coid, 'Cancelled', '0', cancel_type='CancelByUser')
    assert [e.event_type for e in __test_helper_settle_cancelled(plugin)] == ['cancelled']
    plugin = __test_helper_restart(plugin, store, identity)
    assert [e.order.client_order_id for e in __test_helper_settle_cancelled(plugin)] == [coid]
    plugin.store_ctx.close()


def __test_bybit_ready_owed_terminal_event_without_a_hold_is_not_redelivered__(tmp_path):
    """An owed event whose entry the engine holds nothing for stays applied after a restart."""
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, "owed-free")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    __test_helper_order_push(plugin, coid, 'Cancelled', None)
    plugin._responses = __test_helper_history_readback(
        plugin, coid, 'Cancelled', '0', cancel_type='CancelByUser')
    assert [e.event_type for e in __test_helper_settle_cancelled(plugin)] == ['cancelled']
    plugin = __test_helper_restart(plugin, store, identity)
    assert __test_helper_settle_cancelled(plugin) == []
    plugin.store_ctx.close()


def __test_bybit_known_terminal_push_settles_the_owed_event__(tmp_path):
    """A later push with the figure is the delivery: the settlement owes nothing more."""
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, "owed-push")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    __test_helper_order_push(plugin, coid, 'Cancelled', None)
    events = plugin._translate_order_rows({
        'topic': 'order', 'data': [__test_helper_venue_order(plugin, coid, 'Cancelled', '0')],
    }, plugin._market)
    assert [(e.event_type, e.order.filled_qty_known, e.order.filled_qty) for e in events] == \
        [('cancelled', True, 0.0)]
    row = plugin.store_ctx.get_order(coid)
    assert row.closed_ts_ms is not None
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA not in (row.extras or {})
    assert __test_helper_settle_cancelled(plugin) == []
    plugin.store_ctx.close()


@pytest.mark.parametrize('delivery', ['known_push', 'journaled_figure_push'])
def __test_bybit_owed_event_delivered_by_a_push_is_redelivered_after_a_restart__(
        tmp_path, delivery):
    """A push that clears the owed mark journals its event as ready, like the readback.

    The push is the delivery the core waits for, and the mark is gone with
    it: a process that stops before the core stored the event leaves the
    engine's hold standing and nothing else that would deliver it. The next
    process re-delivers it once from the ready record; once the hold is
    released, nothing goes out.
    """
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, f"owed-{delivery}")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    __test_helper_order_push(plugin, coid, 'Cancelled', None)
    plugin.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {
        'Long': {'order_ids': ['601'], 'since_ms': 0, 'expired': False},
    })
    if delivery == 'known_push':
        pushed = __test_helper_venue_order(plugin, coid, 'Cancelled', '0')
    else:
        # A venue read journaled the figure while the mark still stood.
        row = plugin.store_ctx.get_order(coid)
        plugin.store_ctx.upsert_order(
            coid, extras={**(row.extras or {}), ENTRY_CANCEL_CUM_EXEC_EXTRA: 0.0})
        pushed = __test_helper_venue_order(plugin, coid, 'Cancelled', None)
    events = plugin._translate_order_rows({'topic': 'order', 'data': [pushed]}, plugin._market)
    assert [(e.event_type, e.order.filled_qty_known, e.order.filled_qty) for e in events] == \
        [('cancelled', True, 0.0)]
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA not in (plugin.store_ctx.get_order(coid).extras or {})

    # The process stopped before the core stored the event: the hold stands.
    plugin = __test_helper_restart(plugin, store, identity)
    redelivered = __test_helper_settle_cancelled(plugin)
    assert [(e.event_type, e.pine_id, e.order.client_order_id, e.order.filled_qty_known,
             e.order.filled_qty) for e in redelivered] == \
        [('cancelled', 'Long', coid, True, 0.0)]
    assert __test_helper_settle_cancelled(plugin) == []

    plugin.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {},
                                          removed=['Long'])
    plugin = __test_helper_restart(plugin, store, identity)
    assert __test_helper_settle_cancelled(plugin) == []
    plugin.store_ctx.close()


@pytest.mark.parametrize('delivery', ['known_push', 'journaled_figure_push'])
def __test_bybit_owed_event_push_reports_the_marked_cancel_reason_live_and_on_replay__(
        tmp_path, delivery):
    """The live delivery and the restart's re-delivery report the same cancel reason.

    The incomplete push names the venue's cancel cause, the confirming push
    only the quantity. The ready record keeps the marked cause; the live
    event must carry it too, or the core reads a venue-driven cancel as an
    unexpected one during live processing.
    """
    plugin, store, identity = __test_helper_open_probe_run(tmp_path, f"owed-reason-{delivery}")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    incomplete = __test_helper_venue_order(plugin, coid, 'Cancelled', None)
    incomplete['cancelType'] = 'CancelByReduceOnly'
    plugin._translate_order_rows({'topic': 'order', 'data': [incomplete]}, plugin._market)
    plugin.store_ctx.replace_keyed_events(ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND, {
        'Long': {'order_ids': ['601'], 'since_ms': 0, 'expired': False},
    })
    if delivery == 'known_push':
        pushed = __test_helper_venue_order(plugin, coid, 'Cancelled', '0')
    else:
        row = plugin.store_ctx.get_order(coid)
        plugin.store_ctx.upsert_order(
            coid, extras={**(row.extras or {}), ENTRY_CANCEL_CUM_EXEC_EXTRA: 0.0})
        pushed = __test_helper_venue_order(plugin, coid, 'Cancelled', None)
    live = plugin._translate_order_rows({'topic': 'order', 'data': [pushed]}, plugin._market)
    assert [(e.event_type, e.order.filled_qty_known, e.cancel_reason) for e in live] == \
        [('cancelled', True, CANCEL_REASON_VENUE_REDUCE_ONLY)]

    plugin = __test_helper_restart(plugin, store, identity)
    replayed = __test_helper_settle_cancelled(plugin)
    assert [(e.event_type, e.order.filled_qty_known, e.cancel_reason) for e in replayed] == \
        [('cancelled', True, CANCEL_REASON_VENUE_REDUCE_ONLY)]
    plugin.store_ctx.close()


def __test_bybit_explicit_zero_cancel_push_is_a_proven_unfilled_end__(tmp_path):
    """A pushed ``cumExecQty`` of ``0`` is the venue's word: the cancel is confirmed."""
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, "explicit-zero")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    events = plugin._translate_order_rows({
        'topic': 'order', 'data': [__test_helper_venue_order(plugin, coid, 'Cancelled', '0')],
    }, plugin._market)
    assert len(events) == 1 and events[0].order.proven_unexecuted
    row = plugin.store_ctx.get_order(coid)
    assert row.closed_ts_ms is not None
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA not in (row.extras or {})
    assert (row.extras or {}).get(ENTRY_CANCEL_CUM_EXEC_EXTRA) == 0.0
    plugin.store_ctx.close()


def __test_bybit_unproven_terminal_push_reports_the_booked_execution__(tmp_path):
    """Without the venue's figure the event's quantity is the execution already booked."""
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, "unproven-booked")
    __test_helper_entry_row(plugin, filled=0.004)
    coid = __test_helper_ENTRY_COID
    events = plugin._translate_order_rows({
        'topic': 'order', 'data': [__test_helper_venue_order(plugin, coid, 'Cancelled', None)],
    }, plugin._market)
    order = events[0].order
    assert order.filled_qty_known is False and order.filled_qty == pytest.approx(0.004)
    assert order.remaining_qty == pytest.approx(0.006)
    row = plugin.store_ctx.get_order(coid)
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA not in (row.extras or {}), \
        "a booked execution is proof the core acts on: nothing is owed"
    plugin.store_ctx.close()


@pytest.mark.parametrize(('status', 'cum_exec'), [
    ('Cancelled', '0'), ('PartiallyFilledCanceled', '0.004'),
], ids=['unfilled', 'partially_filled'])
def __test_bybit_late_unproven_push_reports_the_journaled_venue_figure__(
        tmp_path, status, cum_exec):
    """A push without the figure after a readback settled the row reports that figure.

    The REST cancel ACK leaves the entry remainder-cancelled, the cancel
    settlement's readback settles it from the venue's ``cumExecQty`` (no
    event: nothing was owed), and the venue's terminal push arrives late
    without a usable figure. Nothing reads a settled row again, so an
    unproven event would make the core hold the entry for good: the event
    carries the journaled venue figure as known, and nothing is owed.
    """
    plugin, _store, _identity = __test_helper_open_probe_run(tmp_path, f"late-{status}")
    __test_helper_entry_row(plugin)
    coid = __test_helper_ENTRY_COID
    plugin._retire_cancelled_row(coid)
    plugin._responses = __test_helper_history_readback(plugin, coid, status, cum_exec)
    assert __test_helper_settle_cancelled(plugin) == []
    events = plugin._translate_order_rows({
        'topic': 'order', 'data': [__test_helper_venue_order(plugin, coid, status, None)],
    }, plugin._market)
    assert [e.event_type for e in events] == ['cancelled']
    order = events[0].order
    assert order.filled_qty_known is True
    assert order.filled_qty == pytest.approx(float(cum_exec))
    assert order.proven_unexecuted is (cum_exec == '0')
    row = plugin.store_ctx.get_order(coid)
    assert ENTRY_TERMINAL_EVENT_OWED_EXTRA not in (row.extras or {})
    assert __test_helper_settle_cancelled(plugin) == []
    plugin.store_ctx.close()


@pytest.mark.parametrize('cum_exec', [None, 'x', '-1'], ids=['missing', 'unparsable', 'negative'])
def __test_bybit_snapshot_without_cum_exec_is_not_a_known_zero__(cum_exec):
    """``parse_exchange_order`` never turns an unusable ``cumExecQty`` into a known zero."""
    base = {'symbol': 'BTCUSDT', 'orderId': '1', 'orderLinkId': 'c', 'side': 'Buy',
            'orderType': 'Limit', 'qty': '0.01', 'price': '1', 'createdTime': '1'}
    for status in ('New', 'Cancelled', 'Filled'):
        entry = {**base, 'orderStatus': status}
        if cum_exec is not None:
            entry['cumExecQty'] = cum_exec
        order = parse_exchange_order(entry)
        assert order.filled_qty == 0.0 and order.filled_qty_known is False
    known = parse_exchange_order({**base, 'orderStatus': 'Cancelled', 'cumExecQty': '0'})
    assert known.filled_qty_known is True and known.proven_unexecuted

