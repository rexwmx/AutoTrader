# -*- coding: utf-8 -*-
"""
数据模型模块
定义程序中使用的数据类（Dataclasses）
"""
from dataclasses import dataclass
from typing import Optional
from datetime import datetime


@dataclass
class StockInfo:
    """
    股票信息数据类
    存储筛选后的股票详细信息
    """
    code: str
    exchange: str
    industry: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    turnover_pct: float
    y: float  # 股价波动幅度百分比 Y=((High-Low)/Low)*100
    date: str = ''
    market_cap: float = 0.0


@dataclass
class TradeRecord:
    """
    交易记录数据类
    存储成交订单的详细信息
    """
    datetime: str
    code: str
    exchange: str
    industry: str
    action: str  # 交易方向: 'buy' 或 'sell'
    entry_price: float
    vol: int
    total_cost: float
    fund_used: float

    # ==================== 平仓数据字段 ====================
    # 建仓时为空，平仓后根据实际数据填入
    close_datetime: str = ''
    close_price: str = ''
    close_vol: str = ''
    close_fund: str = ''  # 平仓价格*股数
    gross_profit: str = ''  # 毛利润 (做空: fund_used - close_fund; 做多: close_fund - fund_used)
    profit: str = ''  # 净利润 (IB Realized PnL)


@dataclass
class HedgeOrder:
    """
    对冲订单数据类
    跟踪单个股票的完整对冲流程
    """
    stock: StockInfo
    sell_trade: object = None  # 账户1卖空Trade对象
    buy_trade: object = None  # 账户2买入Trade对象
    sell_submit_time: Optional[datetime] = None
    buy_submit_time: Optional[datetime] = None
    sell_fill_time: Optional[datetime] = None
    buy_fill_time: Optional[datetime] = None
    sell_price: float = 0.0
    buy_price: float = 0.0
    volume: int = 0
    status: str = 'pending'  # 状态: pending/sell_filled/hedged/cancelled/failed/sell_only