# -*- coding: utf-8 -*-
"""宝典4 I 类规则回归测试（1-1 / 1-1-2 / 1-2 / 1-3 / 1-4 / 3-1 / 3-2）。

运行：python test/test_baodian4_rules.py
"""
import datetime
import sys
from pathlib import Path

import pytz

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

from strategy import DynamicTPStrategy, Bar, PositionView          # noqa: E402
from strategy.close_strategy import get_close_pct                 # noqa: E402

EST = pytz.timezone('US/Eastern')
OPEN = EST.localize(datetime.datetime(2026, 12, 7, 9, 30, 0))


def bar(minute: int, o: float, h: float, l: float, c: float,
        day_open: float = 100.0, symbol: str = 'X') -> Bar:
    return Bar(symbol, OPEN + datetime.timedelta(minutes=minute),
               o, h, l, c, 1000, day_open=day_open)


def long_setup(entry: float = 100.0):
    s = DynamicTPStrategy(open_time=OPEN)
    s.on_entry('X', 'account2', entry, 10, OPEN)
    return s, PositionView('X', 0, 0.0, 10, entry)


def short_setup(entry: float = 100.0):
    s = DynamicTPStrategy(open_time=OPEN)
    s.on_entry('X', 'account1', entry, 10, OPEN)
    return s, PositionView('X', -10, entry, 0, 0.0)


def feed(s, pos, bars):
    out = []
    for b in bars:
        out.extend(s.on_bar(b, pos))
    return out


def main():
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    except Exception:
        pass

    failures = []

    def check(name, ok, detail=''):
        print(f'[{"ok" if ok else "FAIL"}] {name}{(": " + str(detail)) if detail else ""}')
        if not ok:
            failures.append(name)

    # ---------- 1-1 平仓线表 ----------
    table = [
        (0.5, True, -1.0),
        (1.0, True, -1.0),
        (1.2, True, 0.8), (1.2, False, 0.7),
        (1.8, True, 1.4),
        (2.0, True, 1.6),
        (2.5, True, 2.0),
        (2.65, True, 2.12),
        (3.0, True, 2.4),
        (3.33, True, 3.33 * 2 / 3),
        (4.5, True, 3.0),
        (6.0, True, 4.0),
        (6.02, True, 4.02),
        (6.5, True, 4.5),
    ]
    ok_table = all(abs(get_close_pct(p, red) - exp) < 1e-9 for p, red, exp in table)
    check('T1 get_close_pct 与宝典4 1-1 表一致', ok_table,
          [(p, round(get_close_pct(p, r), 4)) for p, r, _ in table])

    # ---------- 1-1 常规（做多）----------
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 103.0, 99.9, 102.5),   # PEAK 3%
        bar(2, 102.5, 102.6, 102.4, 102.5),  # peak 后第 1 根，未触线
        bar(3, 102.5, 102.6, 101.7, 101.8),  # 1↓，触 2% 线
    ])
    check('T2 1-1 常规：PEAK 3% → 平仓线 2.4%（(2,3] 档），close 1.8% 平仓',
          len(sigs) == 1 and '1-1常规' in sigs[0].reason and '平仓线=2.40%' in sigs[0].reason,
          [x.reason for x in sigs])

    # ---------- 1-1 常规：PEAK 6.5% → 线 4.5% ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 106.5, 99.9, 105.0),
        bar(2, 105.0, 105.2, 104.4, 104.8),
        bar(3, 104.8, 104.9, 103.9, 104.0),  # 4.0% < 4.5%
    ])
    check('T3 1-1 常规：PEAK 6.5% → 平仓线 4.5%，close 4.0% 平仓',
          len(sigs) == 1 and '平仓线=4.50%' in sigs[0].reason,
          [x.reason for x in sigs])

    # ---------- 1-1-2 红升 ----------
    cases = [
        ('T4a 1-1-2 PEAK1.8 Close1.5', 101.8, 100.2, 101.6, 101.5, True),
        ('T4b 1-1-2 PEAK2.65 Close2.11', 102.65, 100.2, 102.6, 102.11, True),
        ('T4c 1-1-2 PEAK3.33 Close1.91', 103.33, 101.5, 103.3, 101.91, True),
        ('T4d 1-1-2 PEAK6.02 Close3.91(应不平)', 106.02, 102.0, 106.0, 103.91, False),
    ]
    for name, h1, c1, o2, c2, should in cases:
        s, pos = long_setup()
        sigs = feed(s, pos, [
            bar(1, 100, h1, 99.9, c1),
            bar(2, o2, h1, min(o2, c2) - 0.1, c2),
        ])
        hit = any('1-1-2' in x.reason for x in sigs)
        check(name, hit == should, [x.reason for x in sigs])

    # ---------- 1-2 分钟内规则 ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [bar(1, 100, 101.5, 99.9, 100.8)])
    check('T5 1-2-1：H1.5/C0.8 平仓',
          len(sigs) == 1 and '1-2-1' in sigs[0].reason, [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [bar(1, 100, 102.5, 99.9, 101.1)])
    check('T6 1-2-2：H2.5/C1.1（比例44%）不触发',
          sigs == [], [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [bar(1, 100, 102.5, 99.9, 101.9)])
    check('T7 1-2-2：H2.5/C1.9（比例76%）触发',
          len(sigs) == 1 and '1-2-2' in sigs[0].reason, [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [bar(1, 100, 103.5, 99.9, 101.8)])
    check('T8 1-2 不再有文档外的 H3-4/C1.5-2 档',
          sigs == [], [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [bar(1, 100, 101.5, 99.9, 101.0)])
    check('T28 1-2-1 边界：AC=1.0 含在 (0.4-1)% 内',
          len(sigs) == 1 and '1-2-1' in sigs[0].reason, [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [bar(1, 100, 102.5, 99.9, 102.0)])
    check('T29 1-2-2 边界：AC=2.0、AC/AB=80% 触发',
          len(sigs) == 1 and '1-2-2' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 1-3 第一分钟 ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(0, 100, 101.5, 99.9, 100.8),   # bar1 命中 1-2-1；PEAK1.5、绿 → 1-2 线 1.0%=101.0
        bar(1, 101.2, 101.3, 101.0, 101.2),  # 下一分钟 open 101.2（线 101.0 上方、High 下方）→ 平
    ])
    check('T9 1-3：bar1 命中 1-2-1，下一分钟 open 101.2 → 平仓',
          len(sigs) == 1 and '1-3第一分钟' in sigs[0].reason, [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(0, 100, 101.5, 99.9, 100.8),
        bar(1, 100.2, 100.5, 100.0, 100.3),  # 低开至 1-2 线 101.0 下 → 不平
    ])
    check('T10 1-3：下一分钟低开至平仓线下 → 不平',
          sigs == [], [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(0, 100, 101.5, 99.9, 100.8),
        bar(1, 101.6, 101.8, 101.4, 101.7),  # 高开至 bar1 High 之上 → 不平
    ])
    check('T11 1-3：下一分钟高开至 bar1 High 之上 → 不平',
          sigs == [], [x.reason for x in sigs])

    # ---------- 1-4 一阶过平仓线 ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 103.0, 99.9, 102.9),
        bar(2, 102.8, 102.8, 101.4, 101.5),  # 首根过 2.4% 线，move>=drop → 建带
        bar(3, 101.5, 102.6, 101.4, 102.5),  # 回带
        bar(4, 102.5, 102.6, 102.4, 102.45),  # 1↓ → 平
    ])
    check('T12 1-4-1：首根过线建带 → 回带 + 1↓ 平仓',
          len(sigs) == 1 and '1-4平仓带' in sigs[0].reason, [x.reason for x in sigs])

    # 回带后跌出带、再回带 → 直接平
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 103.0, 99.9, 102.9),
        bar(2, 102.8, 102.8, 101.4, 101.5),  # 建带
        bar(3, 101.5, 102.6, 101.4, 102.5),  # 回带
        bar(4, 102.5, 102.6, 101.6, 101.7),  # 跌出带
        bar(5, 101.7, 102.5, 101.6, 102.45),  # 再回带 → 直接平
    ])
    check('T13 1-4-1：回带后跌出、再回带 → 直接平仓',
          len(sigs) == 1 and '直接平仓' in sigs[0].reason, [x.reason for x in sigs])

    # 1-4-2 过 Open 线
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 103.0, 99.9, 102.9),
        bar(2, 102.8, 102.8, 99.4, 99.5),   # 首根跌破 Open → open 带
        bar(3, 99.5, 102.5, 99.4, 102.5),   # 回带
        bar(4, 102.5, 102.6, 102.4, 102.45),  # 1↓ → 平
    ])
    check('T14 1-4-2：首根跌破 Open 建带 → 回带 + 1↓ 平仓',
          len(sigs) == 1 and '1-4平仓带' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 一出/二出 3-1 / 3-2 ----------
    s, pos = short_setup()
    st = s.states['X']
    st.one_out_side = 'long'
    st.one_out_time = OPEN
    st.one_out_price = 103.0
    sigs = feed(s, pos, [
        bar(1, 100, 100.1, 97.0, 97.2),    # -PEAK 3%
        bar(2, 97.2, 98.6, 97.1, 98.55),   # 回抽到 1.5% 线
    ])
    check('T15 3-2 二出：-PEAK3%，AD=3 → 回1/2AD=1.5% 平仓',
          len(sigs) == 1 and '二出' in sigs[0].reason, [x.reason for x in sigs])

    # 3-2 AD 1.5%（1-2 档），CD=AC+AD>=2 → AE<1% 平仓
    s, pos = short_setup()
    st = s.states['X']
    st.one_out_side = 'long'
    st.one_out_time = OPEN
    st.one_out_price = 103.0
    sigs = feed(s, pos, [
        bar(1, 100, 100.1, 98.5, 98.6),    # -PEAK 1.5%
        bar(2, 98.6, 99.05, 98.5, 99.02),  # AE≈0.98%<1% → 平
    ])
    check('T16 3-2 二出：AD=1.5，CD>=2 → AE<1% 平仓',
          len(sigs) == 1 and '二出' in sigs[0].reason, [x.reason for x in sigs])

    # 3-2 AD<0.5（回 1/2CD，E 从 Open 量起保证 E<Open）: AD=0.3, AC=3, CD=3.3 → E=98.35
    s, pos = short_setup()
    st = s.states['X']
    st.one_out_side = 'long'
    st.one_out_time = OPEN
    st.one_out_price = 103.0
    sigs = feed(s, pos, [
        bar(1, 100, 100.1, 99.7, 99.8),    # -PEAK 0.3%
        bar(2, 99.8, 99.9, 98.3, 98.4),    # <= A - 1/2CD = 98.35
    ])
    check('T18 3-2 二出：AD=0.3 → 回1/2CD（E=A-CD/2=98.35）平仓',
          len(sigs) == 1 and '3-2二出' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 文档 1-1 数值例子 ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 102.9, 99.9, 102.4),   # PEAK 2.9%
        bar(2, 102.5, 102.6, 102.1, 102.2),  # 1↓，2.2% <= 2.32%
    ])
    check('T19 1-1：PEAK2.9 → 线2.32%，Close2.2 平仓',
          len(sigs) == 1 and '平仓线=2.32%' in sigs[0].reason, [x.reason for x in sigs])

    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 103.3, 99.9, 102.5),   # PEAK 3.3%
        bar(2, 102.5, 102.6, 102.2, 102.3),  # 2.3% > 2.2% 线，不平
    ])
    check('T20 1-1：PEAK3.3 → 线2.2%，Close2.3 不平',
          sigs == [], [x.reason for x in sigs])

    # 做空镜像 1-1-2：绿降（close>open 且 close<prev）视为 1↑
    s, pos = short_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 100.1, 97.35, 99.1),   # -PEAK 2.65%，Close0.9% 避免命中 1-2
        bar(2, 97.7, 98.0, 97.6, 97.89),   # 绿降，回抽到 2.12% 线(97.88)
    ])
    check('T21 1-1-2 做空镜像：绿降视为1↑，PEAK2.65/Close2.11 平仓',
          len(sigs) == 1 and '1-1-2' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 第一根 bar 门控：建仓于开盘+20s，09:30 bar 收盘于 09:31，必须参与 1-3 ----------
    s = DynamicTPStrategy(open_time=OPEN)
    s.on_entry('X', 'account2', 100.0, 10, OPEN + datetime.timedelta(seconds=20))
    pos = PositionView('X', 0, 0.0, 10, 100.0)
    sigs = feed(s, pos, [
        bar(0, 100, 101.5, 99.9, 100.8),   # 09:30-09:31 bar，建仓 09:30:20
        bar(1, 101.2, 101.3, 101.0, 101.2),
    ])
    check('T22 第一根 bar 不被建仓时间门控丢弃（1-3 可触发）',
          len(sigs) == 1 and '1-3第一分钟' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 1-4 创新高重置平仓带 ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 103.0, 99.9, 102.9),
        bar(2, 102.8, 102.8, 101.4, 101.5),  # 建带 [102,103]
        bar(3, 103.0, 104.0, 102.8, 103.5),  # 创新高 → 重置（AB<1，避开1-2）
        bar(4, 103.5, 103.6, 102.4, 102.5),  # 按 PEAK4% 的 2/3 线 102.667 平仓
    ])
    check('T23 1-4：创新高重置平仓带，按新 PEAK 常规线平仓',
          len(sigs) == 1 and '1-1常规' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 做空 1-4 镜像 ----------
    s, pos = short_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 100.1, 97.0, 97.2),     # -PEAK 3%
        bar(2, 97.5, 98.5, 97.4, 98.5),     # 首根反弹过 97.6 线 → 建带
        bar(3, 98.5, 98.6, 97.4, 97.5),     # 回带
        bar(4, 97.5, 97.7, 97.3, 97.55),    # 1↑ → 平
    ])
    check('T24 做空 1-4：首根反弹过线建带 → 回带 + 1↑ 平仓',
          len(sigs) == 1 and '1-4平仓带' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 3-1 同侧（非过 Open 线）----------
    s, pos = short_setup()
    st = s.states['X']
    st.one_out_side = 'long'
    st.one_out_time = OPEN
    st.one_out_price = 99.0      # 一出价在 Open 下（同侧）
    sigs = feed(s, pos, [
        bar(1, 100, 100.1, 97.0, 97.2),    # -PEAK 3%
        bar(2, 97.2, 98.6, 97.1, 98.55),   # 3-1 线 98.5
    ])
    check('T25 3-1 二出（同侧）：-PEAK3% → 回撤50%=1.5% 平仓',
          len(sigs) == 1 and '3-1二出' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 3-2 做多镜像 ----------
    s, pos = long_setup()
    st = s.states['X']
    st.one_out_side = 'short'
    st.one_out_time = OPEN
    st.one_out_price = 97.0      # 做空一出在 Open 下
    sigs = feed(s, pos, [
        bar(1, 100, 103.0, 99.9, 102.9),   # PEAK 3%
        bar(2, 102.9, 103.0, 101.4, 101.4),  # <= 101.5 → 3-2 平多
    ])
    check('T26 3-2 做多镜像：AD=3 → 回1/2AD=1.5% 平仓',
          len(sigs) == 1 and '3-2二出' in sigs[0].reason, [x.reason for x in sigs])

    # ---------- 1-1 必须“1↓”才触发 ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [
        bar(1, 100, 103.3, 99.9, 102.0),   # PEAK 3.3%
        bar(2, 102.0, 102.2, 101.9, 102.1),  # 绿 bar 且 close>prev，不是 1↓
    ])
    check('T27 1-1：未出现 1↓（up bar）不触发，即使 close 低于平仓线',
          sigs == [], [x.reason for x in sigs])

    # ---------- 去重/回滚 ----------
    s, pos = long_setup()
    sigs = feed(s, pos, [bar(1, 100, 101.5, 99.9, 100.8)])
    s.on_execution_result(sigs[0], False)
    again = s.on_bar(bar(2, 100, 101.5, 99.9, 100.8), pos)
    check('T17 1-2 执行失败回滚后可重试', len(again) == 1, [x.reason for x in again])

    if failures:
        print('❌ 失败用例:', ', '.join(failures))
        sys.exit(1)
    print('✅ 宝典4 I 类规则测试全部通过')


if __name__ == '__main__':
    main()
