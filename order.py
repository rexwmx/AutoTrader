# -*- coding: utf-8 -*-
"""
订单管理模块
"""
import asyncio
from typing import Optional, List
from ib_async import IB, Stock, MarketOrder, Trade
from logger import get_logger


async def get_current_price(ib: IB, symbol: str) -> Optional[float]:
    logger = get_logger()
    try:
        contract = Stock(symbol, 'SMART', 'USD')
        qualified = await ib.qualifyContractsAsync(contract)
        if not qualified: return None
        # 用异步版 reqTickersAsync，避免阻塞事件循环（同步版会让并发请求串行）
        [ticker] = await ib.reqTickersAsync(qualified[0])
        price = ticker.marketPrice()
        if price and price > 0: return float(price)
        price = ticker.close
        if price and price > 0: return float(price)
        return None
    except Exception as e:
        logger.error(f"❌ {symbol}: 获取价格失败: {e}")
        return None


async def submit_sell_order(ib: IB, symbol: str, volume: int) -> Optional[Trade]:
    logger = get_logger()
    try:
        contract = Stock(symbol, 'SMART', 'USD')
        qualified = await ib.qualifyContractsAsync(contract)
        if not qualified:
            logger.error(f"❌ {symbol}: 合约确认失败")
            return None

        contract = qualified[0]
        # 必须显式 tif='DAY'：缺省 TIF 会触发 TWS 10349 警告，ib_async 按硬错误处理并
        # 把本地订单标成假 Cancelled；交易所侧可能仍挂单，迟到成交会变成无对冲裸空头。
        order = MarketOrder('SELL', volume, tif='DAY')
        trade = ib.placeOrder(contract, order)

        # 短暂等待 API 注册订单，不提前判断订单状态
        await asyncio.sleep(0.5)

        logger.info(f"📤 {symbol}: 卖空订单已提交 | {volume}股 | 初始状态: {trade.orderStatus.status}")
        return trade

    except Exception as e:
        logger.error(f"❌ {symbol}: 提交卖空订单失败: {e}")
        return None


async def submit_buy_order(ib: IB, symbol: str, volume: int) -> Optional[Trade]:
    logger = get_logger()
    try:
        contract = Stock(symbol, 'SMART', 'USD')
        qualified = await ib.qualifyContractsAsync(contract)
        if not qualified:
            logger.error(f"❌ {symbol}: 合约确认失败")
            return None

        contract = qualified[0]
        # 同 SELL 单：显式 tif='DAY'，避免 10349 导致本地假 Cancelled
        order = MarketOrder('BUY', volume, tif='DAY')
        trade = ib.placeOrder(contract, order)

        await asyncio.sleep(0.5)

        logger.info(f"📤 {symbol}: 买入订单已提交 | {volume}股 | 初始状态: {trade.orderStatus.status}")
        return trade

    except Exception as e:
        logger.error(f"❌ {symbol}: 提交买入订单失败: {e}")
        return None


async def cancel_order(ib: IB, trade: Trade) -> bool:
    logger = get_logger()
    try:
        symbol = trade.contract.symbol
        if trade.orderStatus.status in ['Filled', 'Cancelled', 'Inactive']:
            return True
        ib.cancelOrder(trade.order)
        await asyncio.sleep(0.5)
        logger.info(f"🚫 {symbol}: 订单已取消")
        return True
    except Exception as e:
        logger.error(f"❌ 取消订单失败: {e}")
        return False


async def cancel_all_orders(ib: IB, trades: List[Trade]) -> int:
    logger = get_logger()
    cancelled = 0
    for trade in trades:
        if trade and trade.orderStatus.status not in ['Filled', 'Cancelled', 'Inactive']:
            if await cancel_order(ib, trade):
                cancelled += 1
    if cancelled > 0:
        logger.info(f"🚫 共取消 {cancelled} 个订单")
    return cancelled

def is_order_active(trade: Trade) -> bool:
    if trade is None: return False
    return trade.orderStatus.status in ['Submitted', 'PendingSubmit', 'PreSubmitted', 'PendingCancel']


def is_order_filled(trade: Trade) -> bool:
    """
    判断订单是否有实际成交
    优先级：filled > 0 > fills列表 > status
    """
    if trade is None:
        return False
    if trade.orderStatus.filled > 0:
        return True
    if hasattr(trade, 'fills') and len(trade.fills) > 0:
        return True
    return False


def get_fill_price(trade: Trade) -> float:
    """获取订单的成交均价（优先使用实际数据）"""
    if trade is None:
        return 0.0
    if trade.orderStatus.avgFillPrice > 0:
        return float(trade.orderStatus.avgFillPrice)
    if hasattr(trade, 'fills') and len(trade.fills) > 0:
        total_shares = sum(f.execution.shares for f in trade.fills)
        if total_shares > 0:
            total_cost = sum(f.execution.shares * f.execution.price for f in trade.fills)
            return float(total_cost / total_shares)
    return 0.0


def get_filled_volume(trade: Trade) -> int:
    """获取订单的成交数量（优先使用实际数据）"""
    if trade is None:
        return 0
    if trade.orderStatus.filled > 0:
        return int(trade.orderStatus.filled)
    if hasattr(trade, 'fills') and len(trade.fills) > 0:
        return int(sum(f.execution.shares for f in trade.fills))
    return 0

