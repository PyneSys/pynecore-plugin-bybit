"""
@pyne

Spot fills the startup position holds and the engine never took.

The inventory ledger folds a fill that executed while the bot was down into the
position the engine adopts, so no other path emits it. The engine still has the
trades it closed, so it is delivered flagged ``journaled_before_restart`` until
the engine has a receipt of it.
"""
import asyncio
import time
from decimal import Decimal

import pytest

from pynecore.core.broker.models import LegType
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.storage import BrokerStore, FillReceipt
from pynecore.core.broker.store_helpers import ENTRY_KIND_POSITION

from pynecore_bybit import Bybit, BybitConfig
from pynecore_bybit.models import InstrumentInfo


def main():
    """Dummy main to make this a valid Pyne script."""
    pass


class _Venue(Bybit):
    """A spot Bybit that executed ``executions`` and holds ``wallet`` ETH."""

    def __init__(self, store: BrokerStore, *, executions=(), wallet='0'):
        super().__init__(config=BybitConfig(), symbol='ETHUSDC', timeframe='1')
        self._market = InstrumentInfo(
            category='spot', symbol='ETHUSDC', base_coin='ETH', quote_coin='USDC',
            settle_coin='', status='Trading', tick_size_str='0.01', tick_size=0.01,
            qty_step_str='0.00001', qty_step=0.00001, min_order_qty=0.0, min_order_amt=5.0,
            min_notional=0.0, max_limit_order_qty=100.0, max_market_order_qty=50.0,
            contract_type='', delivery_time=None,
        )
        self._account_id = 'bybit-demo-1'
        self.executions = list(executions)
        self.wallet = wallet
        self.store_ctx = store.open_run(
            RunIdentity(strategy_id="spot", symbol="ETHUSDC", timeframe="1",
                        account_id="spot-account"), script_source="// spot")

    def __call__(self, endpoint, params=None, *, method='get', body=None, auth=False):
        if endpoint == '/v5/account/wallet-balance':
            return {'list': [{'coin': [{'coin': 'ETH', 'walletBalance': self.wallet}]}]}
        if endpoint == '/v5/execution/list':
            return {'list': [dict(row) for row in self.executions], 'nextPageCursor': ''}
        if endpoint == '/v5/order/realtime':
            return {'list': [], 'nextPageCursor': ''}
        raise AssertionError(f"unexpected REST endpoint {endpoint} {params}")

    async def _recover_in_flight_submissions(self):
        """No pending dispatch to recover."""


def __test_helper_execution(exec_id: str, coid: str, side: str, qty: str, price: str,
                            fee: str, fee_currency: str, offset_ms: int = 0) -> dict:
    return {'symbol': 'ETHUSDC', 'category': 'spot', 'execType': 'Trade', 'execId': exec_id,
            'orderId': f"venue-{coid}", 'orderLinkId': coid, 'side': side, 'execQty': qty,
            'execPrice': price, 'execFee': fee, 'feeCurrency': fee_currency,
            'execTime': str(int(time.time() * 1000) + 1_000 + offset_ms)}


def __test_helper_start(store: BrokerStore, before: _Venue | None = None, **venue) -> _Venue:
    """The next process of the run starts."""
    if before is not None:
        before.store_ctx.close()
    plugin = _Venue(store, **venue)
    asyncio.run(plugin._ensure_broker_started())
    assert not plugin._spot_manager.quarantined
    return plugin


def __test_helper_orders(plugin: _Venue) -> None:
    """The journal rows of an entry of 0.01 and of its resting target."""
    plugin.store_ctx.upsert_order(
        'e1', symbol='ETHUSDC', side='buy', qty=0.01, filled_qty=0.01, state='confirmed',
        intent_key='L', pine_entry_id='L', exchange_order_id='venue-e1',
        extras={'kind': ENTRY_KIND_POSITION})
    plugin.store_ctx.upsert_order(
        't1', symbol='ETHUSDC', side='sell', qty=0.00999, filled_qty=0.0, state='confirmed',
        intent_key='L-X\x00L', from_entry='L', exchange_order_id='venue-t1',
        extras={'kind': 'exit_leg', 'exit_id': 'L-X', 'leg': 'tp'})


def __test_helper_events(plugin: _Venue) -> list:
    return asyncio.run(plugin._run_spot_reconcile(plugin._market))


def __test_a_target_filled_while_down_reaches_the_engine_until_receipted__(tmp_path):
    """bybit-spot c606: the target sold 0.00999 of 0.009995, its profit was never booked."""
    store = BrokerStore(tmp_path / "broker.sqlite", plugin_name=Bybit.plugin_name)
    first = __test_helper_start(store)
    __test_helper_orders(first)
    buy = __test_helper_execution('b-1', 'e1', 'Buy', '0.01', '1560.18', '0.000005', 'ETH')
    sell = __test_helper_execution('s-1', 't1', 'Sell', '0.00999', '1566.99', '0.0156', 'USDC', 1)
    first.wallet = '0.009995'
    [entry] = first._translate_executions({'data': [buy]}, first._market)
    first.store_ctx.record_fill_receipts([FillReceipt('b-1', booked=True, fee=entry.fee)])
    venue = dict(executions=[sell, buy], wallet='0.000005')

    second = __test_helper_start(store, first, **venue)
    assert second._spot_manager.fold.net_base == Decimal('0.000005')
    [event] = __test_helper_events(second)
    assert event.journaled_before_restart
    assert (event.fill_id, event.pine_id, event.from_entry, event.leg_type) == (
        's-1', 'L-X', 'L', LegType.TAKE_PROFIT)
    assert (event.order.side, event.fill_qty, event.fill_price, event.fee, event.fee_currency) == (
        'sell', pytest.approx(0.00999), 1566.99, 0.0156, 'USDC')
    assert event.timestamp == int(sell['execTime']) / 1000.0
    assert __test_helper_events(second) == [], "one process delivers it once"

    # That process ended before the engine took it, the order's row closed with it.
    second.store_ctx.close_order('t1')
    third = __test_helper_start(store, second, **venue)
    [event] = __test_helper_events(third)
    assert (event.fill_id, event.pine_id, event.from_entry) == ('s-1', 'L-X', 'L')
    third.store_ctx.record_fill_receipts([FillReceipt('s-1', booked=True, fee=0.0156)])
    assert __test_helper_events(__test_helper_start(store, third, **venue)) == []


def __test_an_entry_its_process_died_with_goes_out_before_its_close__(tmp_path):
    """The entry event carries the live event's quantities: net of the base-coin fee."""
    store = BrokerStore(tmp_path / "broker.sqlite", plugin_name=Bybit.plugin_name)
    first = __test_helper_start(store)
    __test_helper_orders(first)
    buy = __test_helper_execution('b-1', 'e1', 'Buy', '0.01', '1560.18', '0.000005', 'ETH')
    sell = __test_helper_execution('s-1', 't1', 'Sell', '0.00999', '1566.99', '0.0156', 'USDC', 1)
    first.wallet = '0.009995'
    [live] = first._translate_executions({'data': [buy]}, first._market)

    second = __test_helper_start(store, first, executions=[sell, buy], wallet='0.000005')
    entry, close = __test_helper_events(second)
    assert (entry.fill_id, close.fill_id) == ('b-1', 's-1')
    assert entry.journaled_before_restart and entry.leg_type is LegType.ENTRY
    for name in ('pine_id', 'from_entry', 'fill_price', 'fee', 'fee_currency', 'timestamp'):
        assert getattr(entry, name) == getattr(live, name), name
    assert (entry.fill_qty, entry.journal_fill_qty) == (
        pytest.approx(live.fill_qty), pytest.approx(live.journal_fill_qty))
    assert entry.order.client_order_id == live.order.client_order_id
    assert not entry.order.reduce_only and close.order.reduce_only


def __test_a_fill_without_its_order_in_the_journal_is_named_and_left__(tmp_path, caplog):
    """Its Pine identity is unknown: a warning says what the statistics lack."""
    store = BrokerStore(tmp_path / "broker.sqlite", plugin_name=Bybit.plugin_name)
    first = __test_helper_start(store)
    first.store_ctx.record_spot_execution(
        'bybit-demo-1', 'ETHUSDC', fill_id='x-1', side='buy', base_delta='0.01',
        quote_delta='-15', price='1500', fee_amount='0', fee_currency='USDC',
        ts_ms=int(time.time() * 1000) + 1_000, client_order_id='gone')
    second = __test_helper_start(store, first, wallet='0.01')
    assert __test_helper_events(second) == []
    assert 'x-1' in caplog.text and 'not booked' in caplog.text
