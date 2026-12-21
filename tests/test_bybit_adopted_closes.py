"""
@pyne

Closes of the run's position that executed while the bot was down.

The adoption baseline folds them into the journal, so no stream or backfill
path emits them again; the adopted position holds them already. The engine
still has the trades they closed, so each one is recorded with the baseline
and delivered flagged ``journaled_before_restart`` until the engine has a
receipt of it. The process starts as in production: the in-flight recovery
(whose orphan pass retires the rows on a flat symbol) runs before the baseline.
"""
import asyncio
import time

import pytest

from pynecore.core.broker.models import LegType
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.storage import BrokerStore, FillReceipt
from pynecore.core.broker.store_helpers import ENTRY_KIND_POSITION, create_bracket_ownership_row

from pynecore_bybit import Bybit, BybitConfig
from pynecore_bybit.exceptions import BybitAdoptionBaselineError
from pynecore_bybit.helpers import ADOPTED_CLOSE_EVENT
from pynecore_bybit.models import InstrumentInfo


def main():
    """Dummy main to make this a valid Pyne script."""
    pass


_LINEAR = InstrumentInfo(
    category='linear', symbol='ETHUSDT', base_coin='ETH', quote_coin='USDT',
    settle_coin='USDT', status='Trading', tick_size_str='0.01', tick_size=0.01,
    qty_step_str='0.01', qty_step=0.01, min_order_qty=0.01, min_order_amt=0.0,
    min_notional=5.0, max_limit_order_qty=1500.0, max_market_order_qty=150.0,
    contract_type='LinearPerpetual', delivery_time=None,
)
_INVERSE = InstrumentInfo(
    category='inverse', symbol='BTCUSD', base_coin='BTC', quote_coin='USD',
    settle_coin='BTC', status='Trading', tick_size_str='0.50', tick_size=0.5,
    qty_step_str='1', qty_step=1.0, min_order_qty=1.0, min_order_amt=0.0,
    min_notional=1.0, max_limit_order_qty=1_000_000.0,
    max_market_order_qty=1_000_000.0, contract_type='InversePerpetual', delivery_time=None,
)


class _Venue(Bybit):
    """Bybit over a venue that holds ``positions`` and executed ``executions``."""

    def __init__(self, market: InstrumentInfo, *, executions=(), positions=(), cum_exec=None):
        super().__init__(config=BybitConfig(), symbol=market.symbol, timeframe='1')
        self._market = market
        self._position_mode = 'one_way'
        self.executions = list(executions)
        self.positions = list(positions)
        self.cum_exec = dict(cum_exec or {})
        self.clock_ms = int(time.time() * 1000) + 10_000

    def __call__(self, endpoint, params=None, *, method='get', body=None, auth=False):
        params = dict(params or {})
        if endpoint == '/v5/position/list':
            return {'list': [dict(row) for row in self.positions]}
        if endpoint == '/v5/market/time':
            return {'timeSecond': str(self.clock_ms // 1000),
                    'timeNano': str(self.clock_ms * 1_000_000)}
        if endpoint == '/v5/execution/list':
            order_id = params.get('orderId')
            return {'list': [dict(row) for row in self.executions
                             if (order_id is None or row['orderId'] == order_id)
                             and int(params['startTime']) <= int(row['execTime'])
                             <= int(params['endTime'])],
                    'nextPageCursor': ''}
        if endpoint in ('/v5/order/realtime', '/v5/order/history'):
            coid = str(params.get('orderLinkId') or '')
            if coid not in self.cum_exec:
                return {'list': [], 'nextPageCursor': ''}
            return {'list': [{'orderId': f"venue-{coid}", 'orderLinkId': coid,
                              'symbol': self._market.symbol, 'orderStatus': 'Filled',
                              'cumExecQty': self.cum_exec[coid]}], 'nextPageCursor': ''}
        raise AssertionError(f"unexpected REST endpoint {endpoint} {params}")


def __test_helper_open(tmp_path, plugin) -> None:
    store = BrokerStore(tmp_path / "broker.sqlite", plugin_name=plugin.plugin_name)
    plugin.store_ctx = store.open_run(
        RunIdentity(strategy_id="closes", symbol=plugin._market.symbol, timeframe="1",
                    account_id="closes-account"), script_source="// closes")


def __test_helper_entry(plugin, coid: str, entry_id: str, qty: float, *, side='sell',
                        extras=None) -> None:
    """A filled entry the engine has taken."""
    plugin.store_ctx.upsert_order(
        coid, symbol=plugin._market.symbol, side=side, qty=qty, filled_qty=qty,
        state='confirmed', intent_key=entry_id, pine_entry_id=entry_id,
        exchange_order_id=f"venue-{coid}", extras={'kind': ENTRY_KIND_POSITION, **(extras or {})})


def __test_helper_trailing_bracket(plugin, exit_id: str, entry_id: str, qty: float, *,
                                   side='buy') -> None:
    create_bracket_ownership_row(
        plugin.store_ctx, coid=f"own-{exit_id}", symbol=plugin._market.symbol, side=side,
        qty=qty, intent_key=f"{exit_id}\x00{entry_id}", pine_entry_id=exit_id,
        from_entry=entry_id, leg_id='0', attach_coid=f"attach-{exit_id}", tp_price=None,
        sl_price=None, trail_price=None, trail_offset=5.0, oca_name=None, oca_type=None)


def __test_helper_execution(plugin, exec_id: str, *, side='Buy', qty='0.01', price='1490.5',
                            fee='0.008', order_id='', coid='', **overrides) -> dict:
    """A closing execution, dated after everything the journal holds."""
    return {'symbol': plugin._market.symbol, 'category': plugin._market.category,
            'execType': 'Trade', 'execId': exec_id, 'orderId': order_id or f"order-{exec_id}",
            'orderLinkId': coid, 'side': side, 'execQty': qty, 'closedSize': qty,
            'execPrice': price, 'execFee': fee, 'stopOrderType': '', 'createType': '',
            'execTime': str(int(time.time() * 1000) + 5_000), 'seq': '100', **overrides}


def __test_helper_trailing_fire(plugin, exec_id='ts-1', **overrides) -> dict:
    return __test_helper_execution(
        plugin, exec_id, **{'stopOrderType': 'TrailingStop',
                            'createType': 'CreateByTrailingStop', **overrides})


def __test_helper_restart(before, **venue) -> _Venue:
    """The next process of the run starts: in-flight recovery, then the baseline."""
    store = before.store_ctx._store
    before.store_ctx.close()
    fresh = _Venue(before._market, **venue)
    fresh.store_ctx = store.open_run(
        RunIdentity(strategy_id="closes", symbol=before._market.symbol, timeframe="1",
                    account_id="closes-account"), script_source="// closes")
    if fresh._market.is_inverse:
        fresh._inverse_seed_net(fresh.positions)
    asyncio.run(fresh._recover_in_flight_submissions())
    asyncio.run(fresh._fetch_deriv_position(fresh._market))
    assert fresh._adoption_baselined
    return fresh


def __test_a_trailing_stop_fired_while_down_reaches_the_engine_until_receipted__(tmp_path):
    """The stop flattened the symbol: its fill goes out with its price, fee and exit identity."""
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 0.01)
    __test_helper_trailing_bracket(first, 'S-X', 'S', 0.01)
    venue = dict(executions=[__test_helper_trailing_fire(first)], cum_exec={'e1': '0.01'})

    fresh = __test_helper_restart(first, **venue)
    assert fresh.store_ctx.get_order('e1').closed_ts_ms is not None, "the orphan pass ran first"
    [event] = fresh._inherited_fill_events
    assert (event.fill_id, event.pine_id, event.from_entry, event.leg_type) == (
        'ts-1', 'S-X', 'S', LegType.TRAILING_STOP)
    assert event.journaled_before_restart
    assert (event.order.side, event.fill_qty, event.fill_price, event.fee, event.fee_currency) == (
        'buy', pytest.approx(0.01), 1490.5, pytest.approx(0.008), 'USDT')
    claims = [payload['claim_qty'] for _ik, _coid, _oid, payload
              in fresh.store_ctx.iter_events_by_kind_for_run_id('venue_bracket_fill_attributed')]
    assert claims == [pytest.approx(0.01)]

    # That process ended before the engine took it; the next one owes it still.
    third = __test_helper_restart(fresh, **venue)
    assert [e.fill_id for e in third._inherited_fill_events] == ['ts-1']
    third.store_ctx.record_fill_receipts([FillReceipt('ts-1', booked=True, fee=0.008)])
    assert __test_helper_restart(third, **venue)._inherited_fill_events == []


def __test_only_the_runs_share_of_a_stop_is_delivered__(tmp_path):
    """The stop closed 0.03 of the shared leg, 0.01 of it the run's: a third of the fee too."""
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 0.01)
    __test_helper_trailing_bracket(first, 'S-X', 'S', 0.01)
    fresh = __test_helper_restart(
        first, cum_exec={'e1': '0.01'},
        executions=[__test_helper_trailing_fire(first, qty='0.03', fee='0.024')])
    [event] = fresh._inherited_fill_events
    assert (event.fill_qty, event.fee) == (pytest.approx(0.01), pytest.approx(0.008))


@pytest.mark.parametrize('brackets', [1, 2])
def __test_a_stop_over_two_entries_names_no_entry__(tmp_path, brackets):
    """One stop closed both entries in two slices, bracketed or not: the engine settles FIFO."""
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    for n in (1, 2):
        __test_helper_entry(first, f"e{n}", f"S{n}", 0.01)
        if n <= brackets:
            __test_helper_trailing_bracket(first, f"S{n}-X", f"S{n}", 0.01)
    fresh = __test_helper_restart(
        first, cum_exec={'e1': '0.01', 'e2': '0.01'},
        executions=[__test_helper_trailing_fire(first, f"ts-{n}", order_id='stop-1')
                    for n in (1, 2)])
    assert [(e.fill_id, e.pine_id, e.from_entry, e.leg_type, e.fill_qty)
            for e in fresh._inherited_fill_events] == [
        (f"ts-{n}", None, None, LegType.TRAILING_STOP, pytest.approx(0.01)) for n in (1, 2)]


def __test_a_stop_two_exits_of_an_entry_share_names_neither_exit__(tmp_path):
    """Two exits guard the same 0.01 with the same stop: which one fired cannot be told."""
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 0.01)
    for exit_id in ('X1', 'X2'):
        __test_helper_trailing_bracket(first, exit_id, 'S', 0.01)
    fresh = __test_helper_restart(
        first, cum_exec={'e1': '0.01'}, executions=[__test_helper_trailing_fire(first)])
    [event] = fresh._inherited_fill_events
    assert (event.fill_id, event.pine_id, event.from_entry) == ('ts-1', None, None)


@pytest.mark.parametrize('left', [False, True], ids=['flat', 'position_left'])
@pytest.mark.parametrize('kind', ['exit_leg', 'close'])
def __test_an_own_order_filled_while_down_reaches_the_engine_once__(tmp_path, kind, left):
    """An exit leg or close that filled while down is delivered whether the symbol is flat or not.

    Flat, the orphan pass retired its row before the baseline; with a position
    left the baseline walks the live row itself.
    """
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 0.02 if left else 0.01)
    extras = ({'kind': 'exit_leg', 'exit_id': 'S-X', 'leg': 'tp'} if kind == 'exit_leg'
              else {'kind': 'close', 'close_of_entry': 'S'})
    first.store_ctx.upsert_order(
        'x1', symbol='ETHUSDT', side='buy', qty=0.01, filled_qty=0.0, state='confirmed',
        intent_key='S-X\x00S', from_entry='S', exchange_order_id='venue-x1', extras=extras)
    fill = __test_helper_execution(first, 'x-1', order_id='venue-x1', coid='x1')
    held = [{'symbol': 'ETHUSDT', 'positionIdx': 0, 'size': '0.01', 'side': 'Sell',
             'avgPrice': '1500', 'updatedTime': '1700000000000'}] if left else []
    opened = __test_helper_execution(
        first, 'en-1', side='Sell', qty='0.02' if left else '0.01', order_id='venue-e1',
        coid='e1', closedSize='0')
    fresh = __test_helper_restart(
        first, executions=[opened, fill], positions=held,
        cum_exec={'e1': '0.02' if left else '0.01', 'x1': '0.01'})
    [event] = [e for e in fresh._inherited_fill_events if e.order.side == 'buy']
    expected = (('S-X', LegType.TAKE_PROFIT) if kind == 'exit_leg' else (None, LegType.CLOSE))
    assert (event.pine_id, event.leg_type) == expected
    assert (event.fill_id, event.from_entry, event.fill_qty) == ('x-1', 'S', pytest.approx(0.01))
    assert 'x-1' in fresh._seen_exec_ids, "the backfill must not book it a second time"
    records = list(fresh.store_ctx.iter_events_by_kind_for_run_id(ADOPTED_CLOSE_EVENT))
    assert len(records) == 1


def __test_an_own_order_the_execution_index_lags_behind_blocks_the_baseline__(tmp_path):
    """The venue says the retired order filled but lists no execution yet: nothing is adopted."""
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 0.01)
    first.store_ctx.upsert_order(
        'x1', symbol='ETHUSDT', side='buy', qty=0.01, filled_qty=0.0, state='confirmed',
        intent_key='S-X\x00S', from_entry='S', exchange_order_id='venue-x1',
        extras={'kind': 'exit_leg', 'exit_id': 'S-X', 'leg': 'sl'})
    with pytest.raises(BybitAdoptionBaselineError, match='retired order venue-x1'):
        __test_helper_restart(first, cum_exec={'e1': '0.01', 'x1': '0.01'})


def __test_a_liquidation_while_down_reaches_the_engine_as_a_close__(tmp_path):
    """The venue closed the run's short itself: a close that names no exit."""
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 0.01)
    fresh = __test_helper_restart(
        first, cum_exec={'e1': '0.01'},
        executions=[__test_helper_execution(first, 'liq-1', execType='BustTrade')])
    [event] = fresh._inherited_fill_events
    assert (event.fill_id, event.pine_id, event.leg_type) == ('liq-1', None, LegType.CLOSE)
    assert event.fill_qty == pytest.approx(0.01)


@pytest.mark.parametrize('stop_type', ['', 'TrailingStop'], ids=['plain', 'stop_without_bracket'])
def __test_a_foreign_close_while_down_is_not_delivered__(tmp_path, stop_type):
    """Someone else flattened the position: not the run's fill, so the engine gets none."""
    first = _Venue(_LINEAR)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 0.01)
    fresh = __test_helper_restart(
        first, cum_exec={'e1': '0.01'},
        executions=[__test_helper_execution(first, 'f-1', createType='CreateByUser',
                                            stopOrderType=stop_type)])
    assert fresh._inherited_fill_events == []


def __test_an_inverse_stop_delivers_the_base_the_engine_booked__(tmp_path):
    """165 contracts from two anchors close as exactly their booked base; the fee in USD."""
    first = _Venue(_INVERSE)
    __test_helper_open(tmp_path, first)
    base = 100 / 80000.0 + 65 / 81000.0
    for coid, entry_id, contracts, anchor in (('e1', 'S1', 100.0, 80000.0),
                                              ('e2', 'S2', 65.0, 81000.0)):
        __test_helper_entry(first, coid, entry_id, contracts, extras={'anchor': str(anchor)})
        first._apply_inverse_fill('sell', contracts, contracts / anchor)
        __test_helper_trailing_bracket(first, f"{entry_id}-X", entry_id, contracts / anchor)
    fresh = __test_helper_restart(
        first, cum_exec={'e1': '100', 'e2': '65'},
        executions=[__test_helper_trailing_fire(first, qty='165', price='79000', fee='0.000001')])
    [event] = fresh._inherited_fill_events
    assert event.fill_qty == pytest.approx(base, rel=1e-12)
    assert (event.fee, event.fee_currency) == (pytest.approx(0.079), 'USD')


def __test_an_inverse_close_in_slices_ends_on_the_booked_base__(tmp_path):
    """The first slice converts at the close order's anchor, the last one to the base left."""
    first = _Venue(_INVERSE)
    __test_helper_open(tmp_path, first)
    __test_helper_entry(first, 'e1', 'S', 100.0, extras={'anchor': '80000'})
    first._apply_inverse_fill('sell', 100.0, 100 / 80000.0)
    first.store_ctx.upsert_order(
        'x1', symbol='BTCUSD', side='buy', qty=100.0, filled_qty=0.0, state='confirmed',
        intent_key='Close-S', from_entry='S', exchange_order_id='venue-x1',
        extras={'kind': 'close', 'close_of_entry': 'S', 'anchor': '79000'})
    now = int(time.time() * 1000)
    slices = [__test_helper_execution(
        first, exec_id, qty=qty, price='79000', order_id='venue-x1', coid='x1',
        execTime=str(now + offset), seq=seq)
        for exec_id, qty, offset, seq in (('x-2', '60', 6_000, '101'), ('x-1', '40', 5_000, '100'))]
    fresh = __test_helper_restart(first, cum_exec={'e1': '100', 'x1': '100'}, executions=slices)
    assert [(e.fill_id, e.fill_qty) for e in fresh._inherited_fill_events] == [
        ('x-1', pytest.approx(40 / 79000.0, rel=1e-12)),
        ('x-2', pytest.approx(100 / 80000.0 - 40 / 79000.0, rel=1e-12))]
