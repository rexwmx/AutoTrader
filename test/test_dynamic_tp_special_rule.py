# -*- coding: utf-8 -*-
"""旧“特殊规则A/B”测试已由《规则宝典4》实现取代。

历史：
  - 特殊规则A：新 peak + 反向 bar → 即时平仓；
  - 特殊规则B：逐 bar C/H 形态 → 平仓。
宝典4 对齐后：
  - A 不再单独存在：小 PEAK 的“红升”归入 1-1-2，其余由 1-4 一阶过界/平仓带处理；
  - B 归入 1-2 分钟内规则（含 AC/AB∈50%~80% 比例，删除文档外的 H3-4/C1.5-2 档）。
完整回归见 test/test_baodian4_rules.py；本文件保留少量“新旧语义”冒烟检查，避免旧测试空跑失败。

运行：python test/test_dynamic_tp_special_rule.py
"""
import datetime
import sys
from pathlib import Path

import pytz

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

from strategy import DynamicTPStrategy, Bar, PositionView      # noqa: E402
from strategy.close_strategy import get_close_pct               # noqa: E402

EST = pytz.timezone('US/Eastern')
OPEN = EST.localize(datetime.datetime(2026, 12, 7, 9, 30, 0))


def bar(minute, o, h, l, c):
    return Bar('X', OPEN + datetime.timedelta(minutes=minute), o, h, l, c,
               1000, day_open=100.0)


def run_long(bars):
    s = DynamicTPStrategy(open_time=OPEN)
    s.on_entry('X', 'account2', 100.0, 10, OPEN)
    pos = PositionView('X', 0, 0.0, 10, 100.0)
    out = []
    for b in bars:
        out.extend(s.on_bar(b, pos))
    return out


def main():
    failures = []

    def check(name, ok, detail=''):
        print(f'[{"ok" if ok else "FAIL"}] {name}{(": " + str(detail)) if detail else ""}')
        if not ok:
            failures.append(name)

    check('S1 1-1 表：PEAK 2.65% → 平仓线 2.12%',
          abs(get_close_pct(2.65) - 2.12) < 1e-9, get_close_pct(2.65))
    check('S2 1-1 表：PEAK 6.5% → 平仓线 4.5%',
          abs(get_close_pct(6.5) - 4.5) < 1e-9, get_close_pct(6.5))

    sigs = run_long([
        bar(1, 100, 102.65, 99.9, 100.2),
        bar(2, 102.6, 102.65, 102.0, 102.11),
    ])
    check('S3 红升归入 1-1-2：PEAK2.65/Close2.11 → 平仓',
          len(sigs) == 1 and '1-1-2' in sigs[0].reason, [x.reason for x in sigs])

    sigs = run_long([bar(1, 100, 102.5, 99.9, 101.1)])
    check('S4 1-2-2 比例 44% 不再触发（旧规则B会触发）', sigs == [],
          [x.reason for x in sigs])

    sigs = run_long([
        bar(1, 100, 103.0, 99.9, 102.9),
        bar(2, 102.8, 102.8, 101.4, 101.5),
    ])
    check('S5 首根过线改为 1-4 建带（不再即时平仓）', sigs == [],
          [x.reason for x in sigs])

    if failures:
        print('❌ 失败用例:', ', '.join(failures))
        sys.exit(1)
    print('✅ 旧特殊规则A/B 已由宝典4 1-1-2/1-2/1-4 取代；冒烟检查通过')


if __name__ == '__main__':
    main()
