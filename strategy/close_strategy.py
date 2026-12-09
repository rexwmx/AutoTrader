# -*- coding: utf-8 -*-
"""分段动态止盈策略（宝典4 对齐版）

本文件按 `change_plan/规则宝典4（改1）.docx` 重写 I 类规则：
  1-1   常规：按 PEAK 分档的平仓线（1↓ / 20%回撤 / 1/3回撤 / 2%回撤）
  1-1-2 小 PEAK 红升（做空镜像：绿降）视为 1↓/1↑
  1-2   分钟内规则（AB/AC，含 AC/AB 比例）
  1-3   第一分钟特例（1-2-1 命中后等下一分钟开盘再定）
  1-4   一阶过界（平仓线/Open 线）→ 平仓带状态机
  3-1   二出常规（-PEAK 分档）
  3-2   过 Open 线的二出（AD/AC/CD/AE）
  2/4   一出/二出后的追加：文档明确“待定”，本版不实现。

【歧义与本次采用的解释】（对应《规则宝典4_实现对照.md》第 6 节“确认：”）
1. 1-1 表第一行“1↓，红↓0.4%，绿↓0.5%”（确认）：
   区间 (1,2]，1↓ 为红↓时回撤 ≥0.4% 平仓，为绿↓时回撤 ≥0.5% 平仓；
   即平仓线 = PEAK − 0.4（红）/0.5（绿），不是旧版 max(PEAK−1, floor)。
2. 区间边界（确认）：1-2%、2-3%、3-6% 均左开右闭（1<PEAK≤2、2<PEAK≤3、3<PEAK≤6）。
3. PEAK 取 High/Low（确认：High 作为 PEAK）；参考价 A 取当日 Open；取不到时退回建仓均价。
4. 1-1-2 与 1-4 的优先级（确认）：“一阶过界→暂不触发”时走 1-4；
   小 PEAK 的“红升”本身触发，PEAK<2% 采用形态直接平，2%≤PEAK<4% 仍校验 1-1 线；
   PEAK≥4% 由 1-4 接管（6.02 例子）。
5. 1-4-1 判断式（确认）“任一满足 ≥”：与 max(|C−O|,|C−PrevC|) ≥ |PEAK−线| 等价。
6. 3-1-2 表重复行（确认）：只有一行 -PEAK≥6%，回撤 3 个百分点；-50% 为回撤 -PEAK 的 50%。
7. 3-2 的 A/C/D/E（确认）：A=Open，B=开盘至今最高 PEAK，C=一出价（低于做多线、高于 Open），
   D=开盘至今最低，E=二出线（高于做空线、低于 Open）。
8. 1-3（确认）：看下一分钟开盘价；条件1 的平仓线按 PEAK + 常规平仓表计算，不是固定 0.4%。
9. 1-4-1 补充（一）/（二）中“未入带但达新 PEAK”等边角：
   本版用“创新高即重设 PEAK/平仓线”覆盖主要语义；补充条款未单独建模（见 TODO 注释）。

设计原则：
- 策略只接收 Bar + PositionView，不碰 IB/CSV；
- 状态按 symbol/leg 持久化；
- 同一腿同一 bar 最多一个信号；
- 执行失败回滚去重标记（由 on_execution_result 负责）。
"""
import datetime
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import pytz

from strategy.base import BaseStrategy, Bar, PositionView, CloseSignal
from logger import get_logger

_EST = pytz.timezone('US/Eastern')

# 浮点边界容差：0.4/1/1.5/2/3/4/6% 等十进制边界
EPS = 1e-9

# 1 分钟 bar 的时长（用于“bar 收盘时刻”与建仓时刻比较）
BAR_SECONDS = 60


def _to_est(dt: Optional[datetime.datetime]) -> Optional[datetime.datetime]:
    """统一为美东 aware datetime（naive 按本机本地时间解释）。"""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.astimezone(_EST)
    return dt.astimezone(_EST)


def _diff_pct(value: float, base: float) -> float:
    """(value-base)/base*100，base<=0 时返回 0。"""
    if base is None or base <= 0:
        return 0.0
    return (value - base) / base * 100.0


def get_close_pct(peak_pct: float, is_red_down: bool = True) -> float:
    """按宝典4 1-1 表返回“平仓线相对 Open 的百分比”。

    Args:
        peak_pct: PEAK 的百分比（正数）
        is_red_down: 触发 bar 是否为红↓（做多）/绿↑（做空），仅影响 PEAK 1-2% 档回撤

    Returns:
        平仓线百分比；-1 表示不触发。

    【确认：1-1 表第一行】区间为 (1,2]，红↓回撤 >=0.4%、绿↓回撤 >=0.5% 即平仓；
    因此平仓线 = PEAK − 0.4（红）/0.5（绿），不是旧版 max(PEAK−1, 0.4/0.5)。
    【确认：区间边界】1-2%、2-3%、3-6% 均为“左开右闭”：1<PEAK<=2、2<PEAK<=3、3<PEAK<=6。
    """
    if peak_pct <= 1.0:
        return -1.0
    if peak_pct <= 2.0:
        retrace = 0.4 if is_red_down else 0.5
        return peak_pct - retrace
    if peak_pct <= 3.0:
        return peak_pct * 0.80           # 回撤 PEAK*20%
    if peak_pct <= 6.0:
        return peak_pct * (2.0 / 3.0)    # 回撤 PEAK*1/3
    return peak_pct - 2.0                # 回撤 2 个百分点


@dataclass
class LegState:
    """单腿（做多/做空）状态。"""

    entry_price: Optional[float] = None
    entry_time: Optional[datetime.datetime] = None

    # PEAK：做多用 max(high)，做空用 min(low)
    peak_price: Optional[float] = None
    peak_pct: float = 0.0
    bars_since_peak: int = 0          # 0=本 bar 就是 peak；1=peak 后第一根 bar

    # 上一根已评估 bar（1↓ / 红升 / 一阶过界判断）
    prev_close: Optional[float] = None
    prev_high: Optional[float] = None
    prev_low: Optional[float] = None
    prev_dt: Optional[datetime.datetime] = None

    # 1-3 第一分钟：命中 1-2-1 后挂起，等下一根 bar 的 open
    first_minute_pending: bool = False
    first_bar_high: float = 0.0
    first_bar_low: float = 0.0
    first_bar_close: float = 0.0
    first_bar_dt: Optional[datetime.datetime] = None
    first_bar_peak_pct: float = 0.0
    first_bar_is_red: bool = True

    # 1-4 一阶过界平仓带
    band_active: bool = False
    band_type: str = ''               # 'line'=过平仓线；'open'=过 Open 线
    band_lower: float = 0.0
    band_upper: float = 0.0
    band_reentered: bool = False
    band_exited: bool = False

    # 最近一根已评估 bar（用于 on_execution_result 记录一出价）
    last_close: float = 0.0
    last_dt: Optional[datetime.datetime] = None
    last_signal_close: float = 0.0
    last_signal_dt: Optional[datetime.datetime] = None

    # 一出/二出
    closed: bool = False
    two_out_done: bool = False
    post_one_out_peak: Optional[float] = None   # 一出后：做多 max(high)，做空 min(low)


@dataclass
class SymbolState:
    """单标的状态（跨 K 线持久化于策略实例）。"""

    entry_time: Optional[datetime.datetime] = None
    acc1_entry_price: Optional[float] = None
    acc2_entry_price: Optional[float] = None

    # 展示字段（保持原有 CSV 口径：建仓后 close 极值）
    min_close_since_entry: Optional[float] = None
    max_close_since_entry: Optional[float] = None
    prev_bar_dt: Optional[datetime.datetime] = None
    prev_bar_high: Optional[float] = None
    prev_bar_low: Optional[float] = None
    max_high_since_entry: Optional[float] = None
    min_low_since_entry: Optional[float] = None

    # 当日 Open（A）：来自 Bar.day_open；取不到时退回建仓价
    day_open: Optional[float] = None
    day_open_dt: Optional[datetime.datetime] = None
    day_open_source: str = ''          # 'bar' / 'entry'

    # 一出/二出全局状态
    one_out_side: str = ''             # 'long' / 'short'
    one_out_time: Optional[datetime.datetime] = None
    one_out_price: float = 0.0

    long: LegState = field(default_factory=LegState)
    short: LegState = field(default_factory=LegState)


class DynamicTPStrategy(BaseStrategy):
    """宝典4 I 类规则：分段动态止盈 + 一分钟内规则 + 一阶过界 + 二出。"""

    def __init__(self, config: Optional[dict] = None,
                 open_time: Optional[datetime.datetime] = None):
        self.config = config or {}
        self.open_time = _to_est(open_time)
        self.states: Dict[str, SymbolState] = {}
        # 兼容旧接口：按腿去重（信号发出即置位；执行失败由 on_execution_result 回滚）
        self.closed_acc1: set = set()
        self.closed_acc2: set = set()
        self.logger = get_logger()

        # 规则开关（便于灰度/测试；默认全开）
        self.enable_1_1_2 = self.config.get('enable_1_1_2', True)
        self.enable_1_3 = self.config.get('enable_1_3', True)
        self.enable_1_4 = self.config.get('enable_1_4', True)
        self.enable_two_out = self.config.get('enable_two_out', True)

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def set_open_time(self, open_time: Optional[datetime.datetime]) -> None:
        """由 StrategyRunner 注入当日开盘时刻（美东 aware 或 naive）。"""
        self.open_time = _to_est(open_time)

    def on_entry(self, symbol: str, account: str,
                 price: float, volume: int, dt: datetime.datetime) -> None:
        """建仓成交回调：登记入场时间/价格，初始化当日 Open 兜底值。"""
        st = self.states.setdefault(symbol, SymbolState())
        dt_est = _to_est(dt) or datetime.datetime.now(_EST)
        if st.entry_time is None or dt_est < st.entry_time:
            st.entry_time = dt_est

        if account == 'account1' and price > 0:
            st.acc1_entry_price = price
            st.short.entry_price = price
            st.short.entry_time = dt_est
        elif account == 'account2' and price > 0:
            st.acc2_entry_price = price
            st.long.entry_price = price
            st.long.entry_time = dt_est

        # 当日 Open 兜底：优先等 Bar.day_open；在它到达前先用首笔建仓价
        if st.day_open is None and price > 0:
            st.day_open = float(price)
            st.day_open_source = 'entry'

    # ------------------------------------------------------------------
    # 每根 bar
    # ------------------------------------------------------------------
    def on_bar(self, bar: Bar, pos: PositionView) -> List[CloseSignal]:
        st = self.states.setdefault(bar.symbol, SymbolState())
        dt = _to_est(bar.dt) or datetime.datetime.now(_EST)

        # 当日 Open / 第一分钟上下文
        self._update_day_context(st, bar, dt)

        if st.entry_time is None:
            self._remember_bar(st, bar, dt, update_legs=False)
            return []

        # 【关键】建仓时间门控：bar 必须“收盘于建仓之后”才参与决策。
        # 旧实现用 bar.dt <= entry_time，会把 09:30 这根包含建仓时刻的 bar 丢掉；
        # 宝典4 要求建仓 1 分钟内完成、从第一根 bar 开始执行。
        bar_end = dt + datetime.timedelta(seconds=BAR_SECONDS)
        if bar_end <= st.entry_time:
            self._remember_bar(st, bar, dt, update_legs=False)
            return []

        # 展示字段（建仓后 close 极值）
        if st.min_close_since_entry is None:
            st.min_close_since_entry = bar.close
            st.max_close_since_entry = bar.close
        else:
            st.min_close_since_entry = min(st.min_close_since_entry, bar.close)
            st.max_close_since_entry = max(st.max_close_since_entry, bar.close)

        signals: List[CloseSignal] = []

        # 做多腿（账户2）
        if pos.acc2_pos > 0 and bar.symbol not in self.closed_acc2:
            sig = self._evaluate_leg(st, st.long, 'long', bar, dt, int(pos.acc2_pos))
            if sig is not None:
                signals.append(sig)

        # 做空腿（账户1）
        if pos.acc1_pos < 0 and bar.symbol not in self.closed_acc1:
            sig = self._evaluate_leg(st, st.short, 'short', bar, dt, abs(int(pos.acc1_pos)))
            if sig is not None:
                signals.append(sig)

        self._remember_bar(st, bar, dt, update_legs=True)
        return signals

    # ------------------------------------------------------------------
    # 单腿决策
    # ------------------------------------------------------------------
    def _evaluate_leg(self, st: SymbolState, leg: LegState, side: str,
                      bar: Bar, dt: datetime.datetime, volume: int) -> Optional[CloseSignal]:
        if leg.entry_price is None or volume <= 0:
            return None

        a = self._ref_open(st, leg)
        if a <= 0:
            return None

        prev_close = leg.prev_close
        prev_dt = leg.prev_dt

        # ---- 1) 更新 PEAK（High/Low），并处理“创新高重置平仓带” ----
        new_peak = self._update_peak(leg, bar, a, side)
        if new_peak and leg.band_active:
            # 1-4-1-6：PEAK 创新高 → 按常规重设平仓线，旧带作废
            self.logger.debug(
                f"🔄 [{bar.symbol}] {side}: 创新高/新低，重置平仓带/平仓线")
            leg.band_active = False
            leg.band_reentered = False
            leg.band_exited = False
            leg.band_type = ''

        # ---- 2) 已有一出：剩余腿走二出（3-1/3-2）----
        if self.enable_two_out and st.one_out_side and st.one_out_side != side:
            leg.band_active = False
            sig = self._check_two_out(st, leg, side, bar, a, prev_close, volume)
            self._remember_leg_bar(leg, bar, dt)
            if sig is not None:
                return self._mark_signal(st, leg, side, sig, bar, dt)
            return None

        # ---- 3) 平仓带内：按 1-4 处理 ----
        if leg.band_active:
            sig = self._check_band(leg, bar, a, side, prev_close, volume)
            self._remember_leg_bar(leg, bar, dt)
            if sig is not None:
                return self._mark_signal(st, leg, side, sig, bar, dt)
            return None

        # ---- 4) 1-3 第一分钟：上一根挂起，本根开盘裁决 ----
        if leg.first_minute_pending:
            sig = self._decide_first_minute(leg, bar, a, side, volume)
            self._remember_leg_bar(leg, bar, dt)
            if sig is not None:
                # 1-3 的成交价是“下一分钟 open”（近似），不是本 bar close
                return self._mark_signal(st, leg, side, sig, bar, dt,
                                         signal_price=bar.open)
            return None

        # ---- 5) 第一分钟命中 1-2-1：挂起，等下一根 bar 的 open ----
        if self.enable_1_3 and self._is_first_bar(dt) and self._matches_1_2_1(bar, side):
            leg.first_minute_pending = True
            leg.first_bar_high = float(bar.high)
            leg.first_bar_low = float(bar.low)
            leg.first_bar_close = float(bar.close)
            leg.first_bar_dt = dt
            # 【确认：1-3 条件1】低开比较的平仓线按“PEAK + 常规平仓表”计算，不是固定 0.4%
            leg.first_bar_peak_pct = (_diff_pct(bar.high, a) if side == 'long'
                                      else -_diff_pct(bar.low, a))
            leg.first_bar_is_red = self._is_red_down(bar, side)
            self.logger.info(
                f"⏸️ [{bar.symbol}] {side}: 第一分钟命中 1-2-1，"
                f"按 1-3 挂起，等下一分钟 open 裁决")
            self._remember_leg_bar(leg, bar, dt)
            return None

        # ---- 6) 1-2 分钟内规则（含比例）----
        sig = self._check_1_2(bar, side, volume)
        if sig is not None:
            self._remember_leg_bar(leg, bar, dt)
            return self._mark_signal(st, leg, side, sig, bar, dt)

        # ---- 7) 1-1-2 小 PEAK 红升/绿降 ----
        # 【歧义/优先级】文档 1-1-2-1-3（PEAK 3.33/Close 1.91）要求红升直接平，
        # 而同一 bar 也可能满足 1-4 的一阶过界判断（|close-open| >= |peak-line|）。
        # 这里让 1-1-2 先于 1-4：小 PEAK 的红升形态优先；PEAK>=4% 时 1-1-2 不生效，
        # 仍由 1-4 接管（对应 1-1-2-1-4 的 6.02 例子）。
        if self.enable_1_1_2:
            sig = self._check_1_1_2(leg, bar, a, side, prev_close, volume)
            if sig is not None:
                self._remember_leg_bar(leg, bar, dt)
                return self._mark_signal(st, leg, side, sig, bar, dt)

        # ---- 8) 1-4 一阶过界（首根触线/过 Open 线）----
        # 【确认：1-1-2 与 1-4 优先级】“一阶过界→暂不触发”时要走 1-4；
        # 若当前 bar 就是创新高的 PEAK bar（1-1-2-1-4 的 6.02 例子），
        # 其 high→close 也算“一阶”过界，同样允许建带。
        if self.enable_1_4 and (leg.bars_since_peak == 1
                                or (new_peak and leg.bars_since_peak == 0
                                    and leg.peak_pct >= 4.0)):
            started = self._maybe_start_band(leg, bar, a, side, prev_close)
            if started:
                self._remember_leg_bar(leg, bar, dt)
                return None

        # ---- 9) 1-1 常规 ----
        sig = self._check_1_1(leg, bar, a, side, prev_close, volume)
        if sig is not None:
            self._remember_leg_bar(leg, bar, dt)
            return self._mark_signal(st, leg, side, sig, bar, dt)

        self._remember_leg_bar(leg, bar, dt)
        return None

    # ------------------------------------------------------------------
    # 1-1 常规
    # ------------------------------------------------------------------
    def _check_1_1(self, leg: LegState, bar: Bar, a: float, side: str,
                   prev_close: Optional[float], volume: int) -> Optional[CloseSignal]:
        if prev_close is None:
            return None
        if leg.peak_pct <= 1.0:
            return None
        # 正常平仓要求“至少有 peak 之后的一根 bar”，peak 同 bar 的巨幅反转交给 1-4/次日
        if leg.bars_since_peak < 1:
            return None
        if not self._is_one_down(bar, prev_close, side):
            return None

        line_pct = get_close_pct(leg.peak_pct, self._is_red_down(bar, side))
        if line_pct < 0:
            return None
        line_price = self._line_price(a, line_pct, side)

        if side == 'long':
            if bar.close <= a + EPS:
                return None
            if bar.close > line_price + EPS:
                return None
        else:
            if bar.close >= a - EPS:
                return None
            if bar.close < line_price - EPS:
                return None

        reason = (
            f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})1-1常规 | "
            f"Open={a:.4f}, PEAK={leg.peak_pct:.2f}%, 平仓线={line_pct:.2f}%({line_price:.4f}), "
            f"本bar close={bar.close:.4f}, prev_close={prev_close:.4f}"
        )
        return self._make_signal(bar, side, volume, reason)

    # ------------------------------------------------------------------
    # 1-1-2 红升/绿降
    # ------------------------------------------------------------------
    def _check_1_1_2(self, leg: LegState, bar: Bar, a: float, side: str,
                     prev_close: Optional[float], volume: int) -> Optional[CloseSignal]:
        if prev_close is None:
            return None
        if not (1.0 < leg.peak_pct < 4.0):
            return None
        # 注：文档 1-1-2 的“红升”bar 本身可能就是创新高的 PEAK bar
        # （1-1-2-1-2：High(PEAK)=2.65% 即该红升 bar 的 high），
        # 因此这里不要求 bars_since_peak>=1。

        if side == 'long':
            # 红升：红 bar（close<open）但 close > 上一根 close
            if not (bar.close < bar.open - EPS and bar.close > prev_close + EPS):
                return None
            if bar.close <= a + EPS:
                return None
        else:
            # 做空镜像：绿降（close>open）但 close < 上一根 close
            if not (bar.close > bar.open + EPS and bar.close < prev_close - EPS):
                return None
            if bar.close >= a - EPS:
                return None

        # 【确认冲突】确认 4 说“红升本身触发，使用常规 1↓ 平仓线”；
        # 但文档 1-1-2-1-1 的 PEAK=1.80/Close=1.50 按新 1-1 线（PEAK-0.4=1.4）不会触发。
        # 为满足该例子，PEAK<2% 仍按“红升本身”直接平；2%≤PEAK<4% 才校验平仓线。
        if leg.peak_pct < 2.0:
            reason = (
                f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})1-1-2红升 | "
                f"PEAK={leg.peak_pct:.2f}%<2%, 红升/绿降视为1↓/1↑ → 平仓"
            )
            return self._make_signal(bar, side, volume, reason)

        line_pct = get_close_pct(leg.peak_pct, self._is_red_down(bar, side))
        line_price = self._line_price(a, line_pct, side)
        if side == 'long':
            if bar.close > line_price + EPS:
                return None
        else:
            if bar.close < line_price - EPS:
                return None

        reason = (
            f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})1-1-2红升 | "
            f"PEAK={leg.peak_pct:.2f}%, 红升/绿降视为1↓/1↑, "
            f"平仓线={line_pct:.2f}%({line_price:.4f}), close={bar.close:.4f}"
        )
        return self._make_signal(bar, side, volume, reason)

    # ------------------------------------------------------------------
    # 1-2 分钟内规则
    # ------------------------------------------------------------------
    def _check_1_2(self, bar: Bar, side: str, volume: int) -> Optional[CloseSignal]:
        ab, ac = self._ab_ac(bar, side)
        if ab <= 0:
            return None

        hit = None
        if 1.0 - EPS <= ab < 2.0 - EPS and 0.4 - EPS <= ac <= 1.0 + EPS:
            hit = '1-2-1'
        elif 2.0 - EPS <= ab < 3.0 - EPS and 1.0 - EPS <= ac <= 2.0 + EPS:
            ratio = ac / ab
            # 【歧义】原文 AC/AB ∈ (50%,80%)；边界按含端点处理（浮点容差）
            if 0.50 - EPS <= ratio <= 0.80 + EPS:
                hit = '1-2-2'
        if hit is None:
            return None

        reason = (
            f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'}){hit}分钟内规则 | "
            f"AB={ab:.2f}%, AC={ac:.2f}%"
            + (f", AC/AB={ac / ab * 100:.1f}%" if hit == '1-2-2' else '')
            + f" → 平仓"
        )
        return self._make_signal(bar, side, volume, reason)

    def _matches_1_2_1(self, bar: Bar, side: str) -> bool:
        ab, ac = self._ab_ac(bar, side)
        return (1.0 - EPS <= ab < 2.0 - EPS
                and 0.4 - EPS <= ac <= 1.0 + EPS)

    @staticmethod
    def _ab_ac(bar: Bar, side: str):
        """AB/AC 百分比：做多 AB=High-Open, AC=Close-Open；做空镜像 Low。"""
        o = float(bar.open)
        if o <= 0:
            return 0.0, 0.0
        if side == 'long':
            return _diff_pct(bar.high, o), _diff_pct(bar.close, o)
        return -_diff_pct(bar.low, o), -_diff_pct(bar.close, o)

    # ------------------------------------------------------------------
    # 1-3 第一分钟
    # ------------------------------------------------------------------
    def _decide_first_minute(self, leg: LegState, bar: Bar, a: float,
                             side: str, volume: int) -> Optional[CloseSignal]:
        expected_dt = (leg.first_bar_dt + datetime.timedelta(seconds=BAR_SECONDS)
                       if leg.first_bar_dt else None)
        if expected_dt is None or _to_est(bar.dt) != expected_dt:
            # 下一分钟缺失/跨日：放弃挂起，避免用过期信息裁决
            leg.first_minute_pending = False
            self.logger.warning(
                f"⚠️ [{bar.symbol}] {side}: 1-3 挂起后未等到连续下一分钟 bar，放弃本次裁决")
            return None

        first_high = leg.first_bar_high
        first_low = leg.first_bar_low
        # 【确认：1-3 条件1】平仓线按第一分钟 PEAK 与常规平仓表计算
        line_pct = get_close_pct(leg.first_bar_peak_pct, leg.first_bar_is_red)
        if line_pct < 0:
            line_pct = 0.4          # 兜底（1-2-1 的 PEAK 必 >1%，正常不会走到）
        line_price = self._line_price(a, line_pct, side)
        leg.first_minute_pending = False

        if side == 'long':
            # 1) 低开至平仓线下 → 不平；2) 高开至 High 之上 → 不平；其它 → 平
            if bar.open <= line_price + EPS:
                return None
            if bar.open >= first_high - EPS:
                return None
        else:
            # 做空镜像
            if bar.open >= line_price - EPS:
                return None
            if bar.open <= first_low + EPS:
                return None

        reason = (
            f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})1-3第一分钟 | "
            f"bar1 H/L={first_high:.4f}/{first_low:.4f}, 下一分钟 open={bar.open:.4f}, "
            f"平仓线={line_pct:.2f}%({line_price:.4f}) → 平仓"
        )
        # 注意：1-3 在下一根 bar 上执行，但价格是下一分钟 open，信号仍以本 bar 记录
        return self._make_signal(bar, side, volume, reason)

    # ------------------------------------------------------------------
    # 1-4 一阶过界 / 平仓带
    # ------------------------------------------------------------------
    def _maybe_start_band(self, leg: LegState, bar: Bar, a: float,
                          side: str, prev_close: Optional[float]) -> bool:
        if leg.peak_pct < 1.0:
            return False
        line_pct = get_close_pct(leg.peak_pct, self._is_red_down(bar, side))
        if line_pct < 0:
            return False
        line_price = self._line_price(a, line_pct, side)

        band_type = ''
        if side == 'long':
            if bar.close <= a + EPS:
                # 1-4-2：首根跌破 Open 线
                band_type = 'open'
            elif bar.close <= line_price + EPS:
                move = self._first_order_move(bar, prev_close)
                drop = abs((leg.peak_price or a) - line_price)
                if move + EPS >= drop:
                    band_type = 'line'
        else:
            if bar.close >= a - EPS:
                band_type = 'open'
            elif bar.close >= line_price - EPS:
                move = self._first_order_move(bar, prev_close)
                drop = abs((leg.peak_price or a) - line_price)
                if move + EPS >= drop:
                    band_type = 'line'

        if not band_type:
            return False

        leg.band_active = True
        leg.band_type = band_type
        leg.band_lower = min(line_price, leg.peak_price or line_price)
        leg.band_upper = max(line_price, leg.peak_price or line_price)
        leg.band_reentered = False
        leg.band_exited = False
        self.logger.info(
            f"🧱 [{bar.symbol}] {side}: 1-4 一阶过界({band_type}) 建平仓带 "
            f"[{leg.band_lower:.4f}, {leg.band_upper:.4f}]，暂不平仓")
        return True

    @staticmethod
    def _first_order_move(bar: Bar, prev_close: Optional[float]) -> float:
        """一阶过界判断：|close-open| 与 |close-prev_close| 任一满足 >= 阈值。

        【确认】“任一满足 >=”在数学上等价于 max(|C-O|, |C-PrevC|) >= 阈值。
        """
        a = abs(float(bar.close) - float(bar.open))
        b = abs(float(bar.close) - float(prev_close)) if prev_close is not None else 0.0
        return max(a, b)

    def _check_band(self, leg: LegState, bar: Bar, a: float, side: str,
                    prev_close: Optional[float], volume: int) -> Optional[CloseSignal]:
        if not leg.band_active:
            return None
        in_band = (leg.band_lower - EPS <= bar.close <= leg.band_upper + EPS)

        if not leg.band_reentered:
            if in_band:
                leg.band_reentered = True
                self.logger.info(
                    f"↩️ [{bar.symbol}] {side}: 平仓带首次回带，等待 1↓/1↑ 再平")
            return None

        if in_band:
            # 1-4-1-3(5)：回带后 1↓ 跌出带，再回带 → 直接平（不再等 1↓）
            if leg.band_type == 'line' and leg.band_exited:
                reason = (
                    f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})"
                    f"1-4平仓带 | 回带后跌出再回带 → 直接平仓"
                )
                leg.band_active = False
                return self._make_signal(bar, side, volume, reason)
            if prev_close is not None and self._is_one_down(bar, prev_close, side):
                reason = (
                    f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})"
                    f"1-4平仓带 | 回带后 1↓/1↑ → 平仓"
                )
                leg.band_active = False
                return self._make_signal(bar, side, volume, reason)
            return None

        # 回带后又跌出带
        leg.band_exited = True
        return None

    # ------------------------------------------------------------------
    # 3-1 / 3-2 二出
    # ------------------------------------------------------------------
    def _check_two_out(self, st: SymbolState, leg: LegState, side: str,
                       bar: Bar, a: float, prev_close: Optional[float],
                       volume: int) -> Optional[CloseSignal]:
        # 跟踪一出后的 PEAK（做多 max high / 做空 min low）
        if side == 'long':
            leg.post_one_out_peak = (bar.high if leg.post_one_out_peak is None
                                     else max(leg.post_one_out_peak, bar.high))
            peak_price = leg.post_one_out_peak
            peak_pct = _diff_pct(peak_price, a)
        else:
            leg.post_one_out_peak = (bar.low if leg.post_one_out_peak is None
                                     else min(leg.post_one_out_peak, bar.low))
            peak_price = leg.post_one_out_peak
            peak_pct = -_diff_pct(peak_price, a)

        one_out_price = st.one_out_price
        opposite = False
        if one_out_price > 0:
            if side == 'short':
                opposite = one_out_price > a and peak_price < a
            else:
                opposite = one_out_price < a and peak_price > a

        if opposite:
            # 3-2 覆盖 |AD|=(0-2)% 各档，不要求 -PEAK>=2%
            sig = self._check_3_2(st, leg, bar, side, a, peak_price, one_out_price,
                                  peak_pct, volume)
            if sig is not None:
                return sig
            return None

        # 3-1 常规要求 -PEAK >= |2%|
        if peak_pct < 2.0:
            return None

        # 3-1 常规
        if peak_pct < 6.0:
            line_pct = peak_pct * 0.50
        else:
            line_pct = peak_pct - 3.0
        line_price = self._line_price(a, line_pct, side)

        if side == 'short':
            if bar.close < line_price - EPS:
                return None
            if bar.close >= a - EPS:
                return None
        else:
            if bar.close > line_price + EPS:
                return None
            if bar.close <= a + EPS:
                return None

        reason = (
            f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})3-1二出 | "
            f"Open={a:.4f}, -PEAK/PEAK={peak_pct:.2f}%, 平仓线={line_pct:.2f}%({line_price:.4f}), "
            f"close={bar.close:.4f}"
        )
        leg.two_out_done = True
        return self._make_signal(bar, side, volume, reason)

    def _check_3_2(self, st: SymbolState, leg: LegState, bar: Bar, side: str, a: float,
                   peak_price: float, one_out_price: float, peak_pct: float,
                   volume: int) -> Optional[CloseSignal]:
        """过 Open 线的二出：AD/AC/CD/AE。

        A=Open，C=一出价，D=一出后的 -PEAK/PEAK，E=二出平仓线。
        """
        if side == 'short':
            ad = -_diff_pct(peak_price, a)    # Open - D
            ac = _diff_pct(one_out_price, a)  # C - Open
            cd = ac + ad
            line_price = None
            if ad >= 2.0:
                line_price = a * (1.0 - (ad / 2.0) / 100.0)
            elif ad >= 1.0:
                if cd >= 2.0:
                    line_price = a * (1.0 - 1.0 / 100.0)
            elif ad >= 0.0:
                if cd >= 2.0:
                    if ad >= 0.5:
                        line_price = a * (1.0 - 0.5 / 100.0)
                    else:
                        # 【确认：3-2 E 点低于 Open】回 1/2CD 从 Open 量起，
                        # 保证 E<Open（不用 D+CD/2，否则 AD<0.5 时 E 可能高于 Open）
                        line_price = a * (1.0 - (cd / 2.0) / 100.0)
            if line_price is None:
                return None
            if bar.close < line_price - EPS:
                return None
            line_pct = (a - line_price) / a * 100.0
        else:
            ad = _diff_pct(peak_price, a)
            ac = -_diff_pct(one_out_price, a)
            cd = ac + ad
            line_price = None
            if ad >= 2.0:
                line_price = a * (1.0 + (ad / 2.0) / 100.0)
            elif ad >= 1.0:
                if cd >= 2.0:
                    line_price = a * (1.0 + 1.0 / 100.0)
            elif ad >= 0.0:
                if cd >= 2.0:
                    if ad >= 0.5:
                        line_price = a * (1.0 + 0.5 / 100.0)
                    else:
                        # 【确认：3-2 E 点高于 Open】做多镜像
                        line_price = a * (1.0 + (cd / 2.0) / 100.0)
            if line_price is None:
                return None
            if bar.close > line_price + EPS:
                return None
            line_pct = (line_price - a) / a * 100.0

        reason = (
            f"账户{2 if side == 'long' else 1}({'做多' if side == 'long' else '做空'})3-2二出 | "
            f"AD={ad:.2f}%, AC={ac:.2f}%, CD={cd:.2f}%, AE线={line_pct:.2f}%"
            f"({line_price:.4f}), close={bar.close:.4f}"
        )
        leg.two_out_done = True
        return self._make_signal(bar, side, volume, reason)

    # ------------------------------------------------------------------
    # 信号/状态辅助
    # ------------------------------------------------------------------
    def _make_signal(self, bar: Bar, side: str, volume: int, reason: str) -> CloseSignal:
        if side == 'long':
            return CloseSignal(
                symbol=bar.symbol, account='account2', side='sell',
                volume=int(volume), open_action='buy', reason=reason,
                strategy='dynamic_tp',
            )
        return CloseSignal(
            symbol=bar.symbol, account='account1', side='buy',
            volume=int(volume), open_action='sell', reason=reason,
            strategy='dynamic_tp',
        )

    def _mark_signal(self, st: SymbolState, leg: LegState, side: str,
                     sig: CloseSignal, bar: Bar, dt: datetime.datetime,
                     signal_price: Optional[float] = None) -> CloseSignal:
        """信号发出即置去重标记（执行失败由 on_execution_result 回滚）。"""
        if side == 'long':
            self.closed_acc2.add(bar.symbol)
        else:
            self.closed_acc1.add(bar.symbol)
        leg.last_signal_close = float(signal_price if signal_price is not None
                                      else bar.close)
        leg.last_signal_dt = dt
        leg.last_close = float(bar.close)
        leg.last_dt = dt
        return sig

    def _remember_leg_bar(self, leg: LegState, bar: Bar,
                          dt: datetime.datetime) -> None:
        leg.prev_close = float(bar.close)
        leg.prev_high = float(bar.high)
        leg.prev_low = float(bar.low)
        leg.prev_dt = dt
        leg.last_close = float(bar.close)
        leg.last_dt = dt

    def _remember_bar(self, st: SymbolState, bar: Bar, dt: datetime.datetime,
                      update_legs: bool) -> None:
        st.prev_bar_dt = dt
        st.prev_bar_high = float(bar.high)
        st.prev_bar_low = float(bar.low)
        if update_legs:
            # 已建仓的腿在 _remember_leg_bar 中更新；这里不重复
            pass

    def _update_peak(self, leg: LegState, bar: Bar, a: float, side: str) -> bool:
        """更新 PEAK；返回是否创新高/新低。"""
        if side == 'long':
            if leg.peak_price is None or bar.high > leg.peak_price + EPS:
                leg.peak_price = float(bar.high)
                leg.peak_pct = _diff_pct(leg.peak_price, a)
                leg.bars_since_peak = 0
                return True
            leg.bars_since_peak += 1
            return False
        else:
            if leg.peak_price is None or bar.low < leg.peak_price - EPS:
                leg.peak_price = float(bar.low)
                leg.peak_pct = -_diff_pct(leg.peak_price, a)
                leg.bars_since_peak = 0
                return True
            leg.bars_since_peak += 1
            return False

    def _update_day_context(self, st: SymbolState, bar: Bar,
                            dt: datetime.datetime) -> None:
        # 优先使用 realtime 注入的当日正式开盘价
        if bar.day_open and bar.day_open > 0 and st.day_open_source != 'bar':
            st.day_open = float(bar.day_open)
            st.day_open_source = 'bar'
        # 第一根 bar 的时间戳
        if st.day_open_dt is None and self.open_time is not None and dt == self.open_time:
            st.day_open_dt = dt
        if st.day_open is None:
            st.day_open = st.acc1_entry_price or st.acc2_entry_price
            if st.day_open:
                st.day_open_source = 'entry'

    def _is_first_bar(self, dt: datetime.datetime) -> bool:
        return self.open_time is not None and dt == self.open_time

    def _ref_open(self, st: SymbolState, leg: LegState) -> float:
        if st.day_open and st.day_open > 0:
            return float(st.day_open)
        return float(leg.entry_price or 0.0)

    @staticmethod
    def _line_price(a: float, line_pct: float, side: str) -> float:
        if side == 'long':
            return a * (1.0 + line_pct / 100.0)
        return a * (1.0 - line_pct / 100.0)

    @staticmethod
    def _is_red_down(bar: Bar, side: str) -> bool:
        """做多：红 bar(close<open)；做空镜像：绿 bar(close>open)。"""
        return bar.close < bar.open if side == 'long' else bar.close > bar.open

    @staticmethod
    def _is_one_down(bar: Bar, prev_close: Optional[float], side: str) -> bool:
        if prev_close is None:
            return False
        if side == 'long':
            return bar.close < prev_close - EPS
        return bar.close > prev_close + EPS

    # ------------------------------------------------------------------
    # 执行结果回传
    # ------------------------------------------------------------------
    def on_execution_result(self, signal: CloseSignal, success: bool) -> None:
        st = self.states.get(signal.symbol)
        if st is None:
            return
        side = 'long' if signal.account == 'account2' else 'short'
        leg = st.long if side == 'long' else st.short

        if not success:
            # 执行失败：回滚去重标记，下一根 bar 可重试
            if side == 'long':
                self.closed_acc2.discard(signal.symbol)
            else:
                self.closed_acc1.discard(signal.symbol)
            return

        leg.closed = True
        if not st.one_out_side:
            st.one_out_side = side
            st.one_out_time = leg.last_signal_dt or leg.last_dt
            st.one_out_price = leg.last_signal_close or leg.last_close
            other = st.short if side == 'long' else st.long
            other.post_one_out_peak = None
            other.band_active = False
            other.band_reentered = False
            other.band_exited = False
            self.logger.info(
                f"🏁 [{signal.symbol}] {side} 一出成交价≈{st.one_out_price:.4f}；"
                f"另一腿转入二出（3-1/3-2）")
        else:
            leg.two_out_done = True
            self.logger.info(f"🏁 [{signal.symbol}] {side} 二出完成")

    # ------------------------------------------------------------------
    # 展示字段
    # ------------------------------------------------------------------
    def get_display_state(self, symbol: str) -> dict:
        st = self.states.get(symbol)
        if st is None:
            return {
                'day_max_since_entry': '',
                'day_min_since_entry': '',
                'day_max_since_entry_pct': '',
                'day_min_since_entry_pct': '',
            }

        min_since = st.min_close_since_entry
        max_since = st.max_close_since_entry
        sell_entry = st.acc1_entry_price
        buy_entry = st.acc2_entry_price

        day_min_since_entry = round(min_since, 4) if min_since is not None else ''
        day_max_since_entry = round(max_since, 4) if max_since is not None else ''

        if min_since is not None and sell_entry and sell_entry > 0:
            day_min_since_entry_pct = round((min_since - sell_entry) / sell_entry * 100, 4)
        else:
            day_min_since_entry_pct = ''

        if max_since is not None and buy_entry and buy_entry > 0:
            day_max_since_entry_pct = round((max_since - buy_entry) / buy_entry * 100, 4)
        else:
            day_max_since_entry_pct = ''

        return {
            'day_max_since_entry': day_max_since_entry,
            'day_min_since_entry': day_min_since_entry,
            'day_max_since_entry_pct': day_max_since_entry_pct,
            'day_min_since_entry_pct': day_min_since_entry_pct,
        }
