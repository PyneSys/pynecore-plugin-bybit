"""
@pyne
"""
import asyncio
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
from pynecore.core.broker.idempotency import KIND_ENTRY
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.spot_inventory import SpotInventoryManager
from pynecore.core.broker.storage import (
    ENTRY_FILL_EVIDENCE_HOLD_EVENT_KIND,
    BrokerStore,
    FillReceipt,
)
from pynecore.core.broker.one_way_emulator import close_leg_attempt_client_order_id
from pynecore.core.broker.parked_dispatch import (
    ParkedDispatchResolver, ParkedOutcome, ParkedVerdict,
)
from pynecore.core.broker.store_helpers import (
    CLOSE_ENDED_PARTIALLY_EVENT,
    CLOSE_ENDED_UNFILLED_EVENT,
    CLOSE_EXECUTED_QTY_KEY,
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    create_close_leg_row,
    mark_rejected,
)
from pynecore.core.broker.sync_engine import OrderSyncEngine

import pynecore_bybit.events as events_module
import pynecore_bybit.execution as execution_module
from pynecore_bybit import Bybit, BybitConfig
from pynecore_bybit.exceptions import (
    BybitAPIError, BybitConnectionError, BybitError, traceback_wanted,
)
from pynecore_bybit.helpers import (
    ENTRY_CANCEL_CUM_EXEC_EXTRA,
    ENTRY_REMAINDER_CANCELLED_EXTRA,
    ENTRY_TERMINAL_EVENT_OWED_EXTRA,
    VENUE_CLOCK_TRAIL_MAX_MS,
    base_to_contracts,
    bracket_stood_since_ms,
    bracket_stood_until_ms,
    contracts_to_base,
    format_decimal,
    quantize_qty,
    round_price,
    wire_link_id,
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

