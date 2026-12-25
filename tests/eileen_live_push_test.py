# -*- coding: utf-8 -*-
"""eileen 六档实盘下单层的纯逻辑单测(不连网关/不碰真账户)。

覆盖 2026-12-25 接线的关键语义:
  1. _live_legs: 目标量−实盘持仓 → 手数 → T+1 卖帽 → 执行闸 → 资金护栏
  2. 资金护栏: 买入总额 > (现金+卖出回款)×ratio 时等比缩买单(2026-12-25
     老链路 51.5 万缺口的结构性封堵)
  3. T+1 卖帽被剪的腿进 recon(不再静默)
  4. 双闸: EILEEN_LIVE_PUSH=1 且 DRY_RUN 未显式置 0 → 拒绝推单
  5. schedule 互锁: LIVE_PUSH=1 时老链路下单调度拒载(防新老双推)
"""
import os
from datetime import datetime
from types import SimpleNamespace
from unittest import mock

import numpy as np
import pandas as pd
import pytest


# ── fixtures ─────────────────────────────────────────────────────────


def _mk_ctx(vols, avails, cash):
    """伪 PortfolioContext: positions 列用全指命名(current_volume/available_volume)。"""
    pos = pd.DataFrame({
        "code": list(vols),
        "current_volume": list(vols.values()),
        "available_volume": [avails.get(c, v) for c, v in vols.items()],
        "last_price": [10.0] * len(vols),
    })
    acct = pd.DataFrame([{"total_asset": cash + 1e6, "available_cash": cash,
                          "market_value": 1e6}])
    return SimpleNamespace(positions=pos, account=acct, meta={})


def _mk_tb(rows):
    """伪档位目标表: rows = [(code, target_volume)]。"""
    return pd.DataFrame(rows, columns=["code", "target_volume"]).assign(
        position=0.0, buy_volume=0, sell_volume=0)


PX = pd.Series({"600000": 10.0, "000001": 20.0, "688001": 50.0})
LIMITS = {}


# ── 1. 基础出腿: 手数 / 买卖方向 / 清仓腿 ─────────────────────────────


def test_legs_delta_lots_and_exit():
    from quant_platform.inference.eileen_shadow import _live_legs

    ctx = _mk_ctx({"600000": 1000, "000001": 500}, {"600000": 1000, "000001": 500}, cash=50000)
    tb = _mk_tb([("600000", 1550),   # 买 550 → 手数取整 500
                 ("000001", 0),      # 清仓卖 500
                 ("688001", 460)])   # 科创板买 460 整股(≥200)
    orders, recon = _live_legs(tb, ctx, PX, LIMITS, set())
    side = {(r.code, r.side): r.volume for r in orders.itertuples()}
    assert side[("600000", "buy")] == 500
    assert side[("000001", "sell")] == 500
    assert side[("688001", "buy")] == 460


def test_legs_kcb_buy_below_200_dropped():
    from quant_platform.inference.eileen_shadow import _live_legs

    ctx = _mk_ctx({}, {}, cash=100000)
    orders, _ = _live_legs(_mk_tb([("688001", 150)]), ctx, PX, LIMITS, set())
    assert orders.empty


# ── 2. T+1 卖帽: 卖 ≤ 可用, 被剪腿进 recon ───────────────────────────


def test_legs_t1_sell_cap_recorded():
    from quant_platform.inference.eileen_shadow import _live_legs

    # 今早买入: 持仓 1000 但可用只有 200 → 目标清仓只能卖 200, 剪掉 800 进日志
    ctx = _mk_ctx({"600000": 1000}, {"600000": 200}, cash=0)
    orders, recon = _live_legs(_mk_tb([("600000", 0)]), ctx, PX, LIMITS, set())
    assert orders[orders.side == "sell"].volume.iloc[0] == 200
    assert recon["t1_clip"] == [("600000", 800.0)]
    assert recon["t1_clip_value"] == pytest.approx(8000.0)


def test_legs_exit_beyond_available_capped():
    from quant_platform.inference.eileen_shadow import _live_legs

    # 清仓腿按可用量直接出单, 不可用部分(T+1 锁定)不报无效委托
    ctx = _mk_ctx({"000001": 900}, {"000001": 300}, cash=0)
    orders, recon = _live_legs(_mk_tb([("000001", 0)]), ctx, PX, LIMITS, set())
    assert orders[orders.side == "sell"].volume.iloc[0] == 300


# ── 3. 资金护栏: 买单封顶 (现金+卖出回款)×ratio ───────────────────────


def test_guard_shrinks_buys_to_budget():
    from quant_platform.inference.eileen_shadow import _live_legs

    # 现金 5万, 无卖出 → 预算 4.75万; 想买 600000×6000股=6万 → 砍到 ≤4.75万
    ctx = _mk_ctx({}, {}, cash=50000)
    tb = _mk_tb([("600000", 6000)])
    orders, recon = _live_legs(tb, ctx, PX, LIMITS, set())
    v = orders[orders.side == "buy"].volume.iloc[0]
    assert v * 10.0 <= 47500 + 1e-6          # 不超预算
    assert v < 6000 and v % 100 == 0          # 等比缩 + 手数向下
    assert recon["guard_trimmed"] and recon["guard_trim_value"] > 0


def test_guard_uses_sell_proceeds():
    from quant_platform.inference.eileen_shadow import _live_legs

    # 现金 0 + 卖出回款 1000股×20元=2万 → 预算 1.9万 → 买入 ≤1.9万
    ctx = _mk_ctx({"000001": 1000}, {"000001": 1000}, cash=0)
    tb = _mk_tb([("000001", 0), ("600000", 2500)])   # 卖2万, 买2.5万
    orders, recon = _live_legs(tb, ctx, PX, LIMITS, set())
    buy = orders[orders.side == "buy"].volume.iloc[0]
    assert buy * 10.0 <= 19000 + 1e-6
    assert recon["budget"] == pytest.approx(19000.0)


def test_no_cash_no_sell_all_buys_trimmed():
    from quant_platform.inference.eileen_shadow import _live_legs

    ctx = _mk_ctx({}, {}, cash=0)
    orders, recon = _live_legs(_mk_tb([("600000", 1000)]), ctx, PX, LIMITS, set())
    assert orders.empty
    assert recon["buy_legs"] == 0


# ── 4. 执行闸与无价腿 ────────────────────────────────────────────────


def test_suspended_leg_blocked_and_logged():
    from quant_platform.inference.eileen_shadow import _live_legs

    ctx = _mk_ctx({}, {}, cash=100000)
    orders, recon = _live_legs(_mk_tb([("600000", 1000)]), ctx, PX, LIMITS,
                               frozen={"600000"})
    assert orders.empty
    assert any(b["reason"] == "SUSPENDED_NO_BUY" for b in recon["gate_blocked"])


def test_unpriced_target_dropped_with_log():
    from quant_platform.inference.eileen_shadow import _live_legs

    ctx = _mk_ctx({}, {}, cash=100000)
    orders, recon = _live_legs(_mk_tb([("300001", 1000)]),
                               ctx, PX.drop("300001", errors="ignore"), LIMITS, set())
    assert orders.empty
    assert recon["no_price"] == ["300001"]


# ── 5. 双闸开关 ──────────────────────────────────────────────────────


def test_push_disabled_by_default(monkeypatch):
    from quant_platform.inference import eileen_shadow as es

    monkeypatch.delenv("EILEEN_LIVE_PUSH", raising=False)
    monkeypatch.delenv("EILEEN_SHADOW_DRY_RUN", raising=False)
    es._STATE.pop("live_cfg_alert_at", None)
    assert es._live_push_enabled() is False


def test_push_refused_when_dry_run_not_zero(monkeypatch):
    from quant_platform.inference import eileen_shadow as es

    monkeypatch.setenv("EILEEN_LIVE_PUSH", "1")
    monkeypatch.delenv("EILEEN_SHADOW_DRY_RUN", raising=False)  # 缺省 1
    es._STATE.pop("live_cfg_alert_at", None)
    assert es._live_push_enabled() is False


def test_push_enabled_with_double_gate(monkeypatch):
    from quant_platform.inference import eileen_shadow as es

    monkeypatch.setenv("EILEEN_LIVE_PUSH", "1")
    monkeypatch.setenv("EILEEN_SHADOW_DRY_RUN", "0")
    assert es._live_push_enabled() is True


# ── 6. schedule 互锁: LIVE_PUSH=1 拒载老链路下单调度 ──────────────────


def test_schedule_interlock_drops_old_order_schedules(monkeypatch):
    from quant_platform.live_engine import schedule as sch

    monkeypatch.setenv("EILEEN_LIVE_PUSH", "1")
    monkeypatch.setenv(
        "COMPUTE_SCHEDULES",
        "minute,minute_daily,daily,daily_basic_refresh,daily_position,open_position,"
        "open_precompute,auction_fetch,csi2000_open,csi2000_position,csi2000_signal,"
        "eileen_shadow")
    names = {s.name for s in sch.build_schedules_from_env()}
    assert "eileen_shadow" in names
    for old in ("daily_position", "open_position", "open_precompute",
                "auction_fetch", "csi2000_open", "csi2000_position", "csi2000_signal"):
        assert old not in names, f"{old} 未被互锁拒载"
    for keep in ("minute", "minute_daily", "daily", "daily_basic_refresh"):
        assert keep in names


def test_no_interlock_without_live_push(monkeypatch):
    from quant_platform.live_engine import schedule as sch

    monkeypatch.delenv("EILEEN_LIVE_PUSH", raising=False)
    monkeypatch.setenv("COMPUTE_SCHEDULES", "daily_position,open_position,eileen_shadow")
    names = {s.name for s in sch.build_schedules_from_env()}
    assert {"daily_position", "open_position", "eileen_shadow"} <= names


# ── 7. 队列时序: 093000 pinned 09:30 / 过期放弃 ───────────────────────


def test_enqueue_093000_pinned_to_0930(monkeypatch):
    from quant_platform.inference import eileen_shadow as es

    monkeypatch.setenv("EILEEN_LIVE_PUSH", "1")
    monkeypatch.setenv("EILEEN_SHADOW_DRY_RUN", "0")
    es._STATE.update({"live": {"queue": {}, "pushed": set()}, "day": "20261228"})
    now = datetime(2026, 12, 28, 9, 15, 30)
    es._live_enqueue("20261228", "093000", {"000985": _mk_tb([("600000", 0)])}, now)
    ent = es._STATE["live"]["queue"]["093000"]
    assert (ent["earliest"].hour, ent["earliest"].minute) == (9, 30)
    now2 = datetime(2026, 12, 28, 10, 32, 0)
    es._live_enqueue("20261228", "103000", {"000985": _mk_tb([("600000", 0)])}, now2)
    assert es._STATE["live"]["queue"]["103000"]["earliest"] == now2


def test_push_tick_expiry_drops_label(monkeypatch):
    from quant_platform.inference import eileen_shadow as es

    class _FakeDT:
        def __init__(self, now):
            self._now = now

        def now(self):
            return self._now

    monkeypatch.setenv("EILEEN_LIVE_PUSH", "1")
    monkeypatch.setenv("EILEEN_SHADOW_DRY_RUN", "0")
    eng = mock.MagicMock()
    eng.trading_day = "20261228"
    eng._snapshot_latest_prices.return_value = {}
    es._STATE.update({"live": {
        "queue": {"130000": {"tables": {"000985": _mk_tb([("600000", 0)]),
                                         "932000": _mk_tb([("000751", 0)])},
                             "earliest": datetime(2026, 12, 28, 13, 2)}},
        "pushed": set()}})
    # 15:01 已过期 → 放弃并告警, 不调用推送
    real_dt = es.datetime
    try:
        es.datetime = _FakeDT(datetime(2026, 12, 28, 15, 1, 0))
        with mock.patch.object(es, "_alert") as al, \
             mock.patch.object(es, "_live_push_slot") as slot:
            es._live_push_tick(eng, "20261228")
    finally:
        es.datetime = real_dt
    assert slot.call_count == 0
    assert es._STATE["live"]["queue"] == {}
    assert any("过期" in str(c.args[0]) for c in al.call_args_list)


# ── 护栏对齐老链路: 科创板缩量重查门槛 + 开关 ─────────────────────────


def test_guard_zeroes_kcb_buys_below_200_after_scaling():
    """科创板买缩量后 <200 股 → 剔除(发出去就是废单), 进 guard_trimmed。"""
    from quant_platform.inference.eileen_shadow import _live_legs

    ctx = _mk_ctx({}, {}, cash=1000)          # 预算 950 元, 想买 350 股×50 = 17500
    orders, recon = _live_legs(_mk_tb([("688001", 350)]), ctx, PX, LIMITS, set())
    assert orders.empty
    assert any(c == "688001" and n == 0.0 for c, _b, n in recon["guard_trimmed"])


def test_guard_respects_kcb_min_lot_when_scaling_keeps_leg():
    """科创板缩量后仍 ≥200 → 保留整数股。"""
    from quant_platform.inference.eileen_shadow import _live_legs

    ctx = _mk_ctx({}, {}, cash=11000)         # 预算 10450, 想买 350×50=17500
    orders, _ = _live_legs(_mk_tb([("688001", 350)]), ctx, PX, LIMITS, set())
    v = orders[orders.side == "buy"].volume.iloc[0]
    assert 200 <= v <= 350
    assert v * 50 <= 10450 + 1e-6             # 缩了但保留可委托量(209股)


def test_live_guard_can_be_disabled(monkeypatch):
    from quant_platform.inference.eileen_shadow import _live_legs

    monkeypatch.setenv("EILEEN_LIVE_PUSH_FUND_GUARD", "0")
    ctx = _mk_ctx({}, {}, cash=1000)
    orders, recon = _live_legs(_mk_tb([("688001", 350)]), ctx, PX, LIMITS, set())
    assert orders[orders.side == "buy"].volume.iloc[0] == 350   # 关护栏不缩量
    assert recon["guard_trimmed"] == []
