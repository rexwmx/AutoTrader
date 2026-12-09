# -*- coding: utf-8 -*-
"""策略运行器（框架↔策略适配层）

职责：
1. 每个新 bar 从 TWS 拉取权威持仓快照，注入策略
2. 调用策略获取 CloseSignal 列表
3. 执行信号（下单、CSV 回写）
4. 把执行结果回传给策略（失败时策略回滚去重标记）

设计要点：
- 策略完全不感知 IB / CSV / 全局状态
- 建仓时间在此处登记，用于跳过建仓前的历史 bar（避免无谓的拉持仓）
- active / activate_at 与收市前强制平仓窗口联动：强制平仓开始时 stop()

并发模型（2026-10-19 修订，废除"全局锁包住评估+下单等待"的旧设计）：
- 旧设计：on_bar 用一把全局 asyncio.Lock 串行所有标的，且锁内包含平仓执行
  （等成交 120s + 重试 10s + 再等 120s）——一只标的平仓期间，其余全部标的的
  bar 都排队等待最坏约 4 分钟；且 asyncio.Lock 的等待队列是 LIFO，争抢时
  后到的同标的 bar 可能先被评估，破坏策略的时序状态机（前bar判定/极值/去重）。
- 新设计：
  1) 稳态路径【同标的严格 FIFO、跨标的并发】：每标的一条 Event 门链
     （_with_symbol_gate），同一标的的"拉快照→策略决策→执行平仓→结果回传"
     严格保序且互斥（保证同标的不会并发下单/账本交叉），不同标的完全并发
     （各自 IB 请求/订单独立，trade_store 的账户×标的级 threading.Lock
     与同步 append_close/汇总重建已保证账本安全）；
  2) 并发度有界：仅"拉快照+策略决策"的快速阶段受 _eval_sem 限流
     （避免分钟边界数百只标的的持仓快照同时轰 TWS）；慢速的下单等待阶段
     不占并发名额，不拖累其他标的；
  3) 过渡路径保持旧的全局独占语义（一次性）：激活前 bar 入队、激活后首次
     补评估（early-bars 队列）仍在 _bar_lock 内按到达顺序串行完成，
     之后稳态路径不再触碰全局锁。
- 死锁规避：信号量只在"同标的队列已排到自己"之后获取（门内、执行前），
  等待前驱的任务绝不持有信号量 → 无环路等待。
"""
import asyncio
import datetime
from typing import Optional

import pytz
from ib_async import IB

from strategy.base import BaseStrategy, Bar, PositionView, CloseSignal
from position import get_positions
from logger import get_logger

_EST = pytz.timezone('US/Eastern')

# 快速阶段（拉持仓快照+策略决策）的最大并发数：
# 分钟边界会瞬间到达几十~上百只标的的 bar，不加限流会同时打出 2×N 个 TWS
# 持仓请求；慢速的平仓下单等待不受此限，不占名额。
DEFAULT_MAX_CONCURRENT_EVALS = 8


class StrategyRunner:
    def __init__(self, strategy: BaseStrategy,
                 ib1: IB, ib2: IB, account1: str, account2: str,
                 sell_csv_path, buy_csv_path,
                 close_manager,
                 open_time: Optional[datetime.datetime] = None,
                 max_concurrent_evals: int = DEFAULT_MAX_CONCURRENT_EVALS):
        self.strategy = strategy
        self.ib1 = ib1
        self.ib2 = ib2
        self.account1 = account1
        self.account2 = account2
        self.sell_csv_path = sell_csv_path
        self.buy_csv_path = buy_csv_path
        self.close_manager = close_manager
        self.logger = get_logger()
        # 当日开盘时间（美东 aware，整分钟）：开盘前两分钟的窗口 bar（第一分钟 bar 的
        # dt=开盘时刻，早于开盘+20s 的建仓时刻）需放行建仓前门控，供开盘特殊策略评估
        self.open_time = open_time
        # 宝典4：把当日 Open 注入策略（PEAK/平仓线以 Open 为基准；1-3 需要第一分钟判定）
        if hasattr(self.strategy, 'set_open_time'):
            try:
                self.strategy.set_open_time(open_time)
            except Exception as e:
                self.logger.warning(f"⚠️ 向策略注入开盘时间失败: {e}")

        # 让路开关：强制平仓窗口内/结束后不再触发运行时信号
        self.active = False
        self.activate_at: Optional[datetime.datetime] = None
        # 【R5 标的级调平暂停】取代旧的全局 bool 开关。
        # 每轮调平只把"本轮实际在调的标的"加入该集合；集合之外的标的 bar 照常评估执行。
        # 被暂停标的：信号不丢弃，先排队，本轮解除暂停时重放（走既有 dispatch 失败/回滚语义）。
        self._paused_symbols: set = set()
        self._paused_pending: list = []   # [(CloseSignal, PositionView), ...]
        # 每只标的的最早建仓时间（用于跳过建仓前的历史 bar），统一为美东 aware
        self.entry_times: dict = {}

        # 【2026-09-27 修复：开盘第一根 bar 永久丢失】
        # bar 事件是一次性消费（realtime 每个 bar 下标只处理一次，后续 tick 不再触发），
        # 旧代码在 `now < activate_at` 时直接 return —— 开盘第一/二根 bar 若在该时刻前
        # 到达（确认时点 ~09:30:20 与激活时刻 ~09:31:00 之间，账户2收敛尚未结束、
        # TWS 历史回放先落地），就被永久跳过，开盘窗口特殊策略的 bar1 判定永远不成立。
        # 现在：激活前到达的 bar 进入等待队列，激活到点后立即按序补评估（不丢弃）。
        self._early_bars: list = []
        self._bar_lock = asyncio.Lock()
        self._early_flush_scheduled = False
        # 激活后的一次性补评估（early-bars 队列）是否已完成；
        # 仅用于过渡阶段的全局独占判定，稳态路径不再依赖它。
        # 默认 False（未激活过）：无论 activate_at 经 start() 设置还是外部直接赋值，
        # 激活后的首次评估/定时冲刷都保证先补队列（activate_at 为 None 时补空队列，无副作用）
        self._activation_done: bool = False

        # ==================== 稳态并发结构（2026-10-19） ====================
        # 每标的严格 FIFO 门链：symbol -> 当前队尾任务的 asyncio.Event。
        # 不用 asyncio.Lock：其等待队列是 LIFO（release 时 pop 最新等待者），
        # 多任务争抢时后到的同标的 bar 可能先执行，破坏策略时序；
        # Event 链保证 T2 必然在 T1（先入队者）完成之后才启动。
        self._symbol_gate: dict = {}
        # 快速阶段（拉快照+策略决策）并发上限；下单等待阶段不占名额
        self._eval_sem = asyncio.Semaphore(max(1, int(max_concurrent_evals)))

    # ------------------------------------------------------------------
    # 时区归一化
    # ------------------------------------------------------------------
    @staticmethod
    def _to_est(dt: datetime.datetime) -> datetime.datetime:
        """统一为美东 aware datetime。

        关键：hedge.py 的建仓成交时间用的是 naive 本地时间
        （datetime.datetime.now()），而 Bar.dt 是美东 aware datetime——
        naive 与 aware 直接比较会抛 TypeError（每根 bar 都炸一次，策略永远无法触发）。
        因此在 runner 边界统一归一化：
        - aware 输入 → 转换为美东；
        - naive 输入 → astimezone 按 CPython 语义视为系统本地时间，再换算美东。
        """
        if dt.tzinfo is None:
            return dt.astimezone(_EST)
        return dt.astimezone(_EST)

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def start(self, delay_seconds: int = 60,
              first_bar_boundary: Optional[datetime.datetime] = None) -> None:
        """激活运行时策略，两种生效时点设置：

        - first_bar_boundary（优先）：在第一根 1 分钟 bar 的收盘边界（开市+60s）生效——
          此时恰好收到"第一根新 bar"事件（其开盘价即第一根 bar 的最终收盘价），
          立即对第一根 bar 之后的行情做出反应，不再像旧的固定 delay 那样多等半分钟
          错过第一根 bar；
        - delay_seconds：兼容旧语义，now + delay 后生效。

        若就绪时刻晚于边界（结算慢），自动顺延为"立即生效"：
        此时第一根 bar 已过，从下一根新 bar 开始处理即可，既不误等也不提前激活。

        注意：activate_at 必须保持 naive 系统本地时间，
        因为 on_bar() 用 datetime.datetime.now()（naive）与其比较 ——
        aware/naive 混比会抛 TypeError。aware 边界先转本地 naive 再参与比较。
        """
        now = datetime.datetime.now()  # naive 系统本地时间
        if first_bar_boundary is not None:
            boundary = first_bar_boundary
            if boundary.tzinfo is not None:
                boundary = boundary.astimezone().replace(tzinfo=None)
            activate_at = boundary if boundary > now else now
            mode = (f"第一根bar边界 {boundary.strftime('%H:%M:%S')}"
                    + ("" if boundary > now else "（结算慢，顺延为立即生效）"))
        else:
            activate_at = now + datetime.timedelta(seconds=delay_seconds)
            mode = f"延迟 {delay_seconds} 秒"
        # 新一轮激活周期从干净状态开始：清掉上一周期遗留的早到 bar 与定时任务，
        # 防止跨周期把过期行情补评估进新状态
        self._early_bars.clear()
        self._early_flush_scheduled = False
        self._activation_done = False   # 新一轮激活：过渡补评估尚未执行
        self.active = True
        self.activate_at = activate_at
        self.logger.info(
            f"🟢 运行时策略已激活 | 模式: {mode} | "
            f"生效时间: {activate_at.strftime('%H:%M:%S')}"
        )

    def stop(self) -> None:
        """让路：强制平仓窗口内不再触发运行时信号"""
        self.active = False
        self.logger.info("🔴 运行时策略已停用（强制平仓窗口接管）")

    def pause_symbols(self, symbols) -> None:
        """【R5】标的级调平暂停：只把本轮实际在调的标的加入暂停集合。

        背景（2026-09-14 OKLO 实例 + 2026-09-21 事故）：
        - 调平窗口内策略基于中间快照（0→28→84 剧烈变化过程）发出平仓单，会与调平单
          （补买/反向补卖）交叉撮合 → 超卖/裸仓，必须在"正在调的标的"上禁发平仓单；
        - 旧的全局 bool 一刀切暂停，副作用是 2026-09-21 里 RDW/MARA/TRLV/BTDR/KEEL
          这 5 只标的开盘窗口 bar1 判定被整根丢弃（特殊策略状态永久丢失）。
        标的级暂停消除了这个副作用：不在集合里的标的 bar 照常评估执行。
        """
        added = [s for s in (symbols or []) if s and s not in self._paused_symbols]
        for s in added:
            self._paused_symbols.add(s)
        if added:
            self.logger.info(f"⏸️ 标的级调平暂停: {sorted(added)}（其余标的 bar 正常评估执行）")

    def unpause_symbols(self, symbols=None) -> None:
        """【R5】解除标的级调平暂停（symbols=None → 全部解除）"""
        if symbols is None:
            cleared = sorted(self._paused_symbols)
            self._paused_symbols.clear()
        else:
            cleared = [s for s in (symbols or []) if s in self._paused_symbols]
            for s in cleared:
                self._paused_symbols.discard(s)
        if cleared:
            self.logger.info(f"▶️ 标的级调平暂停解除: {cleared}")

    async def replay_paused_signals(self) -> int:
        """【R5】轮末重放暂停期间排队的信号。

        严格走既有 dispatch 失败/回滚语义：
        - 成功 → on_execution_result(sig, True)（保留去重标记）；
        - 失败/异常 → on_execution_result(sig, False)（策略回滚去重标记，下一根 bar 可重试）。
        绝不做"评估了但不执行"：信号在生成时已按既有语义设置去重标记，
        这里要么执行、要么回滚，二者必居其一。

        并发契约（2026-10-19）：每个标的的重放执行经同标的门链串行，
        与该标的正在执行平仓的新 bar 严格保序，绝不并发双下单。
        """
        if not self._paused_pending:
            return 0
        pending, self._paused_pending = self._paused_pending, []
        self.logger.info(f"▶️ 轮末重放 {len(pending)} 个调平期间排队的平仓信号")
        # 按 PositionView 分组（同一根 bar 的信号共享同一快照视图）后统一分发
        groups: dict = {}
        order: list = []
        for sig, pos in pending:
            if pos not in groups:
                groups[pos] = []
                order.append(pos)
            groups[pos].append(sig)
        for pos in order:
            await self._with_symbol_gate(
                pos.symbol, self._execute_signals(groups[pos], pos))
        return len(pending)

    def _queue_paused_signals(self, signals, pos) -> None:
        for sig in signals:
            self._paused_pending.append((sig, pos))
        self.logger.info(
            f"⏸️ [{pos.symbol}] 该标的正在调平：{len(signals)} 个平仓信号已排队，"
            f"本轮解除暂停后按 dispatch 语义重放（不会静默丢弃）"
        )

    # ------------------------------------------------------------------
    # 开盘窗口判定
    # ------------------------------------------------------------------
    def _in_open_window(self, bar: Bar) -> bool:
        """bar 是否落在当日开盘前两分钟窗口内 [open, open+2min)（美东 aware 比较）"""
        if self.open_time is None:
            return False
        try:
            t = self._to_est(bar.dt)
            o = self._to_est(self.open_time)
        except Exception:
            return False
        delta = (t - o).total_seconds()
        return 0 <= delta < 120

    # ------------------------------------------------------------------
    # 事件入口
    # ------------------------------------------------------------------
    def on_entry(self, symbol: str, account: str,
                 price: float, volume: int, dt: datetime.datetime) -> None:
        """建仓成交时由 hedge 模块回调

        注意 dt 使用真实成交时间（原代码用订阅时刻近似，现在修好）。
        无论上游传入 naive（本地）还是 aware，都归一化为美东 aware 后再存储/透传，
        保证与 Bar.dt（美东 aware）的比较永远安全。
        """
        dt = self._to_est(dt)
        old = self.entry_times.get(symbol)
        if old is None or dt < old:
            self.entry_times[symbol] = dt
        self.strategy.on_entry(symbol, account, price, volume, dt)

    async def on_bar(self, bar: Bar) -> None:
        """每根新 1 分钟 bar 调用

        【2026-09-27 修复：开盘第一根 bar 永久丢失】bar 事件是一次性消费
        （realtime 处理器对每个 bar 下标只处理一次，后续 tick 更新不再触发）——
        旧代码在 `now < activate_at` 时直接 return 丢弃：开盘第一/二根 bar 若在
        激活时刻前到达（确认时点 ~09:30:20 与激活时刻 ~09:31:00 之间，账户2收敛
        尚未结束、TWS 历史回放先落地），开盘窗口内这条 bar 就永远没有参与判断，
        开盘特殊策略的 bar1 判定永远不成立。
        现在：激活前到达的 bar 进入早到队列，激活到点后立即按序补评估，不丢弃。

        【2026-10-19 并发修订】
        - 过渡阶段（每激活周期一次性）：入队/补评估仍在 _bar_lock 内全局串行
          （early 队列顺序敏感；阶段只持续一次）；
        - 稳态：不再持全局锁——同一标的经 _eval_symbol 的 FIFO 门链严格保序
          （拉快照→决策→执行平仓→结果回传 互斥），不同标的完全并发；
          某标的平仓等待（最坏 ≈4 分钟）不再阻塞其他标的的 bar 评估。
        """
        if not self.active:
            return

        # ---- 过渡阶段：全局独占（一次性）----
        async with self._bar_lock:
            if self.activate_at and datetime.datetime.now() < self.activate_at:
                self._enqueue_early_bar(bar)
                return
            if not self._activation_done:
                self._activation_done = True
                await self._drain_early_bars()   # （需在持锁状态下调用）

        # ---- 稳态：同标的 FIFO、跨标的并发（无全局锁）----
        await self._eval_symbol(bar)

    def _enqueue_early_bar(self, bar: Bar) -> None:
        """激活前到达的 bar 入队等待（按 (symbol, dt) 去重，防重放重复入队）"""
        for b in self._early_bars:
            if b.symbol == bar.symbol and b.dt == bar.dt:
                return
        self._early_bars.append(bar)
        self.logger.info(
            f"⏸️ [{bar.symbol}] bar(dt={bar.dt.strftime('%H:%M:%S')}) 在策略激活前到达 —— "
            f"排队等待（激活到点后立即按序补评估，不再直接跳过）"
        )
        if not self._early_flush_scheduled and self.activate_at is not None:
            self._early_flush_scheduled = True
            try:
                asyncio.ensure_future(self._flush_early_bars())
            except RuntimeError as e:
                # 兜底：即使定时任务没排上，下一根 bar 事件进入 on_bar 时也会立即冲刷
                self.logger.error(f"❌ 无法调度早到 bar 冲刷任务（将由下一根 bar 事件触发冲刷）: {e}")

    async def _flush_early_bars(self) -> None:
        """激活到点 → 按序冲刷早到队列（下一根 bar 事件的 on_bar 同样会冲刷；
        两者在同一把锁上竞争，先到者完成补评估，后到者见 _activation_done 直接跳过）"""
        try:
            now = datetime.datetime.now()
            if self.activate_at is not None and now < self.activate_at:
                await asyncio.sleep((self.activate_at - now).total_seconds())
        except asyncio.CancelledError:
            return
        except Exception as e:
            self.logger.warning(f"⚠️ 早到 bar 冲刷等待异常（改由 bar 事件触发冲刷）: {e}")
            return
        async with self._bar_lock:
            if not self._activation_done:
                self._activation_done = True
                await self._drain_early_bars()

    # ------------------------------------------------------------------
    # 稳态并发原语（2026-10-19）
    # ------------------------------------------------------------------
    async def _with_symbol_gate(self, symbol: str, coro) -> None:
        """同一标的的异步任务严格 FIFO 串行执行（跨标的并发）。

        - 先用 asyncio.Event 门链取代 asyncio.Lock：asyncio.Lock 的等待队列是
          LIFO（release 时唤醒最新入队者），争抢时后到的同标的任务可能先执行
          ——策略是时序状态机（前bar判定/极值/去重标记），越序会静默失效；
          Event 链保证 T2 必然在 T1（先入队者）完整执行后才启动。
        - 单任务失败（含 CancelledError）只影响自己：门照常放行后续任务。
        - 调用方保证同一标的不会从两个入口并发申请（本类内 bar 路径与
          replay 路径都用同一个门，天然互斥）。
        """
        prev = self._symbol_gate.get(symbol)
        gate = asyncio.Event()
        self._symbol_gate[symbol] = gate      # 同步赋值：单线程事件循环内原子
        if prev is not None:
            await prev.wait()
        try:
            await coro
        finally:
            if self._symbol_gate.get(symbol) is gate:
                self._symbol_gate.pop(symbol, None)   # 队尾且无后续排队 → 清理
            gate.set()                                  # 严格放行下一个同标的任务

    async def _eval_symbol(self, bar: Bar) -> None:
        """稳态入口：单标的单 bar 全流程（快照→决策→执行→回传），同标的保序"""
        await self._with_symbol_gate(bar.symbol, self._evaluate_bar(bar))

    async def _drain_early_bars(self) -> None:
        """冲刷早到队列（调用方须已持有 _bar_lock）：按入队顺序补评估，单根异常隔离"""
        early = list(self._early_bars)
        if not early:
            return
        self._early_bars.clear()
        self._early_flush_scheduled = False
        self.logger.info(f"▶️ 激活时刻已到 —— 按序补评估 {len(early)} 根激活前早到的 bar")
        for b in early:
            try:
                await self._evaluate_bar(b)
            except Exception as e:
                self.logger.error(
                    f"❌ 早到 bar 补评估异常 [{b.symbol}] dt={b.dt}: {e}", exc_info=True)

    async def _evaluate_bar(self, bar: Bar) -> None:
        """单根 bar 的实际评估：建仓门控 → 权威持仓 → 策略 → 信号执行（原 on_bar 主体）

        并发契约（2026-10-19）：
        - 快速阶段（门控/拉快照/策略决策/调平排队判断）持 _eval_sem —— 分钟边界
          全组合约的快照请求受限流，不轰 TWS；
        - 慢速阶段（_execute_signals 下单等待，最坏 ≈4 分钟）不占并发名额，
          只由同标的门链保证该标的下一根 bar 排队等待、不同标的照常并发。
        调用方：稳态经 _eval_symbol（持标的门）；过渡排空在 _bar_lock 全局独占下调用。
        """
        # 【R5 标的级暂停】不再整根跳过 bar（旧逻辑会把开盘窗口 bar1 的判定整根丢弃）；
        # 暂停只作用于"信号执行"：被暂停标的照常评估（策略状态/极值正常更新），
        # 信号排队、本轮解除暂停时重放。见 _queue_paused_signals / replay_paused_signals。

        # ---------------- 快速阶段（受限流） ----------------
        async with self._eval_sem:
            # 建仓前的历史 bar 直接跳过（不拉持仓，省 TWS 请求）
            # 【宝典4】门控改为“bar 收盘时刻 <= 建仓时刻”才跳过：
            # 09:30 这根 bar 的 dt 早于开盘后 ~20-30s 的建仓，但它收盘于 09:31，
            # 包含了建仓后的行情，必须让策略看到（1-3 第一分钟规则依赖它）。
            # 例外：开盘前两分钟窗口内的 bar —— 旧注释保留，供 OpenWindowStrategy。
            et = self.entry_times.get(bar.symbol)
            bar_end = bar.dt + datetime.timedelta(seconds=60)
            if et is None or bar_end <= et:
                if self._in_open_window(bar):
                    self.logger.debug(
                        f"🪟 [{bar.symbol}] bar dt={bar.dt.strftime('%H:%M:%S')} 落在开盘前两分钟窗口"
                        f"（建仓前门控例外放行，供开盘特殊策略评估）"
                    )
                else:
                    return

            # 1. 拉取权威持仓快照
            try:
                snap1 = await get_positions(self.ib1, self.account1)
                snap2 = await get_positions(self.ib2, self.account2)
            except Exception as e:
                self.logger.warning(f"⚠️ [{bar.symbol}] 策略取持仓失败，跳过本次 bar: {e}")
                return

            p1 = snap1.get(bar.symbol, {'position': 0, 'avgCost': 0.0})
            p2 = snap2.get(bar.symbol, {'position': 0, 'avgCost': 0.0})
            pos = PositionView(
                symbol=bar.symbol,
                acc1_pos=int(p1['position']), acc1_avg_cost=float(p1['avgCost']),
                acc2_pos=int(p2['position']), acc2_avg_cost=float(p2['avgCost']),
            )

            # 2. 问策略：现在该做什么？
            try:
                signals = self.strategy.on_bar(bar, pos)
            except Exception as e:
                self.logger.error(f"❌ [{bar.symbol}] 策略执行异常: {e}", exc_info=True)
                return

            if not signals:
                return

            # 【R5】本标的正在调平 → 信号排队，轮末 replay_paused_signals 重放
            if bar.symbol in self._paused_symbols:
                self._queue_paused_signals(signals, pos)
                return

        # ---------------- 慢速阶段：执行平仓（不占并发名额） ----------------
        await self._execute_signals(signals, pos)

    async def _execute_signals(self, signals, pos) -> None:
        """并发执行信号（异常隔离）+ 结果回传策略（失败回滚去重标记）

        正常 bar 路径与【R5】轮末重放路径共用同一套执行/回滚语义。"""
        results = await asyncio.gather(
            *(self._dispatch(sig, pos) for sig in signals),
            return_exceptions=True
        )
        for sig, r in zip(signals, results):
            if isinstance(r, BaseException):
                self.logger.error(
                    f"❌ 执行信号异常 {sig.symbol} {sig.account}: {r!r}"
                )
                success = False
            else:
                success = bool(r)
            # 把结果回传给策略（失败时回滚去重标记）
            try:
                self.strategy.on_execution_result(sig, success)
            except Exception as e:
                self.logger.error(f"❌ 策略回传结果异常: {e}")

    # ------------------------------------------------------------------
    # 展示字段（给实时 CSV）
    # ------------------------------------------------------------------
    def get_display_state(self, symbol: str) -> dict:
        try:
            return self.strategy.get_display_state(symbol)
        except Exception as e:
            self.logger.debug(f"⚠️ [{symbol}] 拉展示字段失败: {e}")
            return {}

    # ------------------------------------------------------------------
    # 内部分发
    # ------------------------------------------------------------------
    async def _dispatch(self, sig: CloseSignal, pos: PositionView) -> bool:
        self.logger.info(f"⚡ 策略信号: {sig.symbol} | {sig.reason}")
        if sig.account == 'account1':
            ib, acct, csv = self.ib1, self.account1, self.sell_csv_path
            open_price = pos.acc1_avg_cost
        else:
            ib, acct, csv = self.ib2, self.account2, self.buy_csv_path
            open_price = pos.acc2_avg_cost

        return await self.close_manager.run_close_signal(
            ib, acct, sig.symbol, sig.side, sig.volume,
            open_price, sig.open_action, csv,
            target_lot_id=sig.target_lot_id,
            strategy=sig.strategy,
            reason=sig.reason,
        )
