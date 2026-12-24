# -*- coding: utf-8 -*-
"""minagg/eileen_shadow 时序与安全开关的纯逻辑单测(不连 OSS/MySQL/网关)。

覆盖 2026-12-16 review 提出的问题:
  1. eileen 延迟>60s 的绝对触发时刻(delay=180 → 09:33 触发, 09:32 不触发)
  2. 交易日历缺盘中 T-0(OSS daily_basic 15:30 才传) → 追加 T + 缓存自动失效
  3. minagg 分钟头 0.481s 相位 → 等待而不是丢档
  4. minagg 黑名单窗口(不与老 14:50/14:51/15:10 调仓抢 _compute_lock)
  5. NEW_FACTOR_PAUSE_FILE 运行时总开关(中午收盘应急直接关掉新因子)
  6. 跨日 done_all 复位 / busy 告警限频 / 预热初始化 / 初始化失败只告警一次
"""
import os
import sys
from datetime import datetime
from unittest import mock

import pytest

PAUSE_ENV = {"NEW_FACTOR_PAUSE_FILE": "/tmp/__no_such_pause_file__"}


def _mk_engine(td="20261217"):
    eng = mock.MagicMock()
    eng.trading_day = td
    return eng


def _at(h, m, s=30, us=500000):
    return datetime(2026, 12, 17, h, m, s, us)


class _FakeDT:
    """替代模块里的 datetime 绑定: datetime.now() 返回固定时刻。

    不能 patch datetime 类本身(immutable); 只 patch 模块属性。
    now 仍是真 datetime, .replace() 等运算照常可用。
    """

    def __init__(self, now):
        self._now = now

    def now(self):
        return self._now


# ── eileen_shadow tick ───────────────────────────────────────────────


@pytest.fixture
def shadow(tmp_path_factory):
    # EILEEN_PACKAGE_DIR 指向 tmp 副本: _ensure_service 会重写包内 optimizer
    # 的 ledger_path —— 不隔离的话真跑一次就把仓库文件写脏(b991f96 曾把
    # MagicMock 路径提交进仓库, v27 替换时才清掉)。.so 在 mac 不可导入,
    # _ensure_service 只读 optimizer json, 拷这两个 2KB 文件即完整防护。
    from importlib import reload
    from pathlib import Path
    import shutil

    from quant_platform.inference import eileen_shadow as es

    pkg = tmp_path_factory.mktemp("eileen-pkg") / "eileen"
    pkg.mkdir(parents=True)
    src = Path(es.__file__).resolve().parent / "eileen"
    for f in src.glob("optimizer_*.json"):
        shutil.copy(f, pkg / f.name)
    with mock.patch.dict(os.environ, {"EILEEN_PACKAGE_DIR": str(pkg)}, clear=False):
        reload(es)      # 清模块级 _STATE / _last_busy_alert
        yield es


def _tick(shadow, now, **env):
    ran = []
    st = {"done": set(), "day": "20261217"}
    base = {"EILEEN_SHADOW_ENABLED": "1", "EILEEN_SHADOW_DELAY_SEC": "120"}
    base.update(PAUSE_ENV)
    base.update(env)
    with mock.patch.dict(os.environ, base, clear=False), \
            mock.patch.object(shadow, "datetime", _FakeDT(now)), \
            mock.patch.object(shadow, "_init_state", return_value=st) as init, \
            mock.patch.object(shadow, "run_eileen_shadow_clock",
                              side_effect=lambda e, s, c: ran.append(c)) as run, \
            mock.patch.object(shadow, "_alert"):
        shadow.run_eileen_shadow_tick(_mk_engine())
    return ran, init, run


def _cal_keys(days):
    return [f"{y}/{d[:6]}/{d}/{d}_daily_basic_data.parquet"
            for y in ("2025", "2026") for d in days if d.startswith(y)]


@pytest.fixture
def mc():
    from importlib import reload

    from quant_platform.live_engine import minagg_clock

    reload(minagg_clock)
    return minagg_clock


def _mtick(mc, now, eng=None, **env):
    base = {"MINAGG_CLOCKS": "103000"}          # 黑名单走默认(0928-0935,1447-1521)
    base.update(PAUSE_ENV)
    base.update(env)
    calls = []
    with mock.patch.dict(os.environ, base, clear=False), \
            mock.patch.object(mc, "datetime", _FakeDT(now)), \
            mock.patch.object(mc.time, "sleep", side_effect=lambda s: None), \
            mock.patch.object(mc, "run_minagg_clock",
                              side_effect=lambda e, td, label: calls.append(label)):
        mc.run_minagg_clock_tick(eng or _mk_engine())
    return calls


def test_minagg_runs_normal_label(mc):
    assert _mtick(mc, _at(10, 30, 5)) == ["103000"]


def test_minagg_blackout_skips_tail_windows(mc):
    # 14:47-15:21 内的档全部跳过(不与 14:50/14:51/15:10 老链路抢锁)
    assert _mtick(mc, _at(14, 47, 5), MINAGG_CLOCKS="144700") == []
    assert _mtick(mc, _at(14, 50, 5), MINAGG_CLOCKS="145000") == []
    assert _mtick(mc, _at(15, 0, 5), MINAGG_CLOCKS="150000") == []
    assert _mtick(mc, _at(15, 1, 5), MINAGG_CLOCKS="150100") == []
    # 14:46:05+准入下限60s=14:47:05 已撞窗口开始 → 也不许起(防整轮跨进 14:50)
    assert _mtick(mc, _at(14, 46, 5), MINAGG_CLOCKS="144600") == []


def test_minagg_morning_open_window_blocked(mc):
    # 09:28-09:35 避开两产品 09:30 开盘推单
    assert _mtick(mc, _at(9, 31, 5), MINAGG_CLOCKS="093100") == []
    assert _mtick(mc, _at(9, 34, 5), MINAGG_CLOCKS="093400") == []
    assert _mtick(mc, _at(9, 35, 5), MINAGG_CLOCKS="093500") == ["093500"]


def test_minagg_blackout_can_be_disabled(mc):
    assert _mtick(mc, _at(14, 50, 5), MINAGG_CLOCKS="145000", MINAGG_BLACKOUT="") == ["145000"]


def test_minagg_481ms_phase_waits_instead_of_dropping(mc):
    # tick 落在分钟头 0.2s: 必须睡 ~0.3s 等数据成熟, 且该档不丢
    slept = []
    base = {"MINAGG_CLOCKS": "103000", "MINAGG_BLACKOUT": ""}
    base.update(PAUSE_ENV)
    calls = []
    with mock.patch.dict(os.environ, base, clear=False), \
            mock.patch.object(mc, "datetime", _FakeDT(_at(10, 30, 0, 200000))), \
            mock.patch.object(mc.time, "sleep", side_effect=lambda s: slept.append(s)), \
            mock.patch.object(mc, "run_minagg_clock",
                              side_effect=lambda e, td, label: calls.append(label)):
        mc.run_minagg_clock_tick(_mk_engine())
    assert calls == ["103000"]
    assert slept and 0.29 <= slept[0] <= 0.31


def test_minagg_paused_by_file(mc):
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as d:
        pf = Path(d) / "PAUSE_NEW_FACTOR"
        pf.write_text("早盘异常\n", encoding="utf-8")
        assert _mtick(mc, _at(10, 30, 5), NEW_FACTOR_PAUSE_FILE=str(pf)) == []


def test_minagg_dedup_same_label_once(mc):
    eng = _mk_engine()
    assert _mtick(mc, _at(10, 30, 5), eng=eng) == ["103000"]
    assert _mtick(mc, _at(10, 30, 55), eng=eng) == []     # 同一档第二次跳过


# ── 准入控制: 拦住"跑不完整轮就撞进黑名单窗口"的档 ──────────────────


def _plain_engine(**attrs):
    import types
    eng = types.SimpleNamespace(trading_day="20261217")
    for k, v in attrs.items():
        setattr(eng, k, v)
    return eng


def test_minagg_admission_blocks_round_overlapping_window(mc):
    # 上一轮实测 400s → 预算 600s(10min): 14:46 起跑会持锁跨进 14:47/14:50 → 不许启动
    eng = _plain_engine(_minagg_last_round_secs=400.0)
    assert _mtick(mc, _at(14, 46, 5), eng=eng, MINAGG_CLOCKS="144600") == []
    # 14:30 起跑 10 分钟 14:40 完, 仍在窗口前 → 允许
    assert _mtick(mc, _at(14, 30, 5), eng=eng, MINAGG_CLOCKS="143000") == ["143000"]


def test_minagg_admission_floor_when_no_history(mc):
    # 无实测(首轮) → 用下限 60s: 14:45 允许, 14:46 不允许
    eng = _plain_engine()
    assert _mtick(mc, _at(14, 45, 5), eng=eng, MINAGG_CLOCKS="144500") == ["144500"]
    assert _mtick(mc, _at(14, 46, 5), eng=eng, MINAGG_CLOCKS="144600") == []


def test_minagg_records_round_duration_for_next_admission(mc):
    # 跑完一轮后 engine 上有实测耗时, 下一档准入预算自动放大
    eng = _plain_engine()
    assert _mtick(mc, _at(10, 30, 5), eng=eng) == ["103000"]
    assert isinstance(eng._minagg_last_round_secs, float) and eng._minagg_last_round_secs >= 0


def test_minagg_daily_schedule_defaults_after_old_daily():
    # 默认 15:25(老 daily 15:10 之后), env 可覆盖回 15:02
    from quant_platform.live_engine.schedule import build_schedules_from_env

    with mock.patch.dict(os.environ, {"COMPUTE_SCHEDULES": "minagg_daily"}, clear=False):
        scheds = [s for s in build_schedules_from_env() if s.name == "minagg_daily"]
    assert len(scheds) == 1 and scheds[0].trigger_times == [(15, 25)]

    with mock.patch.dict(os.environ, {"COMPUTE_SCHEDULES": "minagg_daily",
                                      "MINAGG_DAILY_TRIGGER_TIME": "15:02"}, clear=False):
        scheds = [s for s in build_schedules_from_env() if s.name == "minagg_daily"]
    assert scheds[0].trigger_times == [(15, 2)]


def test_eileen_clocks_example_outside_default_blackout(mc):
    # 收窄示例的每一档都不能落在默认黑名单窗口内(否则到点被跳, eileen 档必失败)
    windows = mc._blackout_windows()
    for c in mc.parse_clocks(mc.EILEEN_CLOCKS):
        lab = int(c[:2]) * 60 + int(c[2:4])
        assert not any(a <= lab < b for a, b in windows), c


# ── 股票池: 中证全指成分股(单次调用契约) ─────────────────────────────


def test_market_ident_compact_ts_normalized(mc):
    # OSS daily_basic 2026-12-16 起为紧凑串 "20261216": 合成 T-0 身份帧必须输出带杠形态,
    # 否则策略 CALLBACK_DAILY_IDENTITY_DATE_MISMATCH 整批拒绝
    import pandas as pd
    market = pd.DataFrame({
        "ID_QI": ["600000", "000001"],
        "TS": ["20261216", "20261216 15:00:00"],
        "SECURITY_ID": ["600000.XSHG", "000001.XSHE"],
    })
    ident = mc._market_ident_for_day(market, "20261217")
    assert len(ident) == 2
    assert (ident["TS"].str[:10] == "2026-12-17").all(), ident["TS"].tolist()


def test_market_ident_dashed_and_t0_rows_kept(mc):
    import pandas as pd
    # 带杠来源形态不折腾; 当日已有行的分支同样归一
    market = pd.DataFrame({
        "ID_QI": ["600000", "000001"],
        "TS": ["2026-12-17 15:00:00", "20261217"],
        "SECURITY_ID": ["600000.XSHG", "000001.XSHE"],
    })
    ident = mc._market_ident_for_day(market, "20261217")
    assert len(ident) == 2
    assert (ident["TS"].astype(str).str[:10] == "2026-12-17").all()


# ── pause_switch 本体 ────────────────────────────────────────────────


def test_pause_switch_transition_alerts_once_per_tag(tmp_path):
    from importlib import reload

    from quant_platform.live_engine import pause_switch

    reload(pause_switch)                              # 清 _last_state
    pf = tmp_path / "PAUSE_NEW_FACTOR"
    alerts = []
    with mock.patch.dict(os.environ, {"NEW_FACTOR_PAUSE_FILE": str(pf)}, clear=False), \
            mock.patch("quant_platform.utils.notify.feishu_alert",
                       side_effect=lambda t, x: alerts.append(t)):
        assert pause_switch.new_factor_paused("minagg") == (False, "")   # 初始观测: 静默
        pf.write_text("中午关掉", encoding="utf-8")
        paused, reason = pause_switch.new_factor_paused("minagg")       # 关 → 告警一次
        assert paused is True and "中午关掉" in reason
        pause_switch.new_factor_paused("minagg")                        # 状态未变 → 静默
        pf.unlink()
        assert pause_switch.new_factor_paused("minagg") == (False, "")  # 恢复 → 告警一次
    assert alerts.count("[minagg] 新因子总开关") == 2


# ── 2026-12-16 新版 eileen 包契约适配 ────────────────────────────────



def test_account_evolve_by_returned_volumes(shadow):
    import pandas as pd

    a = shadow._Account("eileen-shadow-000985", 1e7)
    targets = pd.DataFrame({
        "code": ["000001", "600000"],
        "position": [0.30, 0.10],
        "target_volume": [300000, 100000],
        "buy_volume": [300000, 100000],
        "sell_volume": [0, 0],
    })
    px = pd.Series({"000001": 10.0, "600000": 20.0})
    fill = a.apply_targets(targets, px, {"fees": 150.0})
    assert fill["buy_amount"] == 5000000.0 and fill["fees"] == 150.0
    assert a.cash == 1e7 - 5000000.0 - 150.0
    assert int(a.vol["000001"]) == 300000 and int(a.vol["600000"]) == 100000
    # 第二档: 模型要求卖掉 000001 一半 —— 000001 是当日买入, T+1 全天可用为 0
    t2 = pd.DataFrame({"code": ["000001"], "position": [0.15],
                       "target_volume": [150000], "buy_volume": [0], "sell_volume": [150000]})
    fill2 = a.apply_targets(t2, px, None)            # audit 无 fees → 费率兜底
    assert fill2["sell_amount"] == 1500000.0
    assert fill2["fees"] == 0.0005 * 1500000.0
    assert int(a.vol["000001"]) == 150000
    assert int(a.avail["000001"]) == 0                # T+1: 当日买入, 卖出后可用仍为 0
    assert a.cash == 1e7 - 5000000.0 - 150.0 + 1500000.0 - 750.0


def test_account_rejects_table_without_volume_columns(shadow):
    import pandas as pd

    a = shadow._Account("x", 1e6)
    old = pd.DataFrame({"code": ["000001"], "position": [0.5]})
    with pytest.raises(RuntimeError, match="target_volume"):
        a.apply_targets(old, pd.Series({"000001": 10.0}))


def test_worker_strategy_returns_callable(mc, tmp_path):
    # 2026-12-17 测试节点冒烟: 曾返回模块本体 → 调用处 TypeError
    # 'module' object is not callable。真实文件+真实加载(非 mock)断言契约。
    fake = tmp_path / "fake_strategy.py"
    fake.write_text(
        "FACTOR_INFO = {'market_count': 5}\n"
        "def factor_calculation(dm, codes, day, labels):\n"
        "    return {c: {'ID_QI': c} for c in codes}\n"
    )
    mc._WORKER_STRATEGY.clear()
    try:
        fn, info = mc._worker_strategy(str(fake))
        import types
        assert callable(fn) and not isinstance(fn, types.ModuleType)
        assert info == {"market_count": 5}
        out = fn({}, ["600000.XSHG"], "20261217", ["093600"])
        assert out == {"600000.XSHG": {"ID_QI": "600000.XSHG"}}
        # 二次调用走缓存且同对象
        fn2, _ = mc._worker_strategy(str(fake))
        assert fn2 is fn
    finally:
        mc._WORKER_STRATEGY.clear()


def test_minagg_pool_task_uses_args_ident_not_fork_global(mc):
    # 2026-12-17 实盘 10:30: 44 片全空零日志 —— worker 读 NE._market_df
    # (pool 创建时的 fork 快照)拿到空帧静默 return []。修复后身份帧由父进程
    # 经 args 传入, 不再碰模块全局; 策略经 _worker_strategy 路径式加载。
    import pandas as pd

    ident = pd.DataFrame({"ID_QI": ["000001", "600000"],
                          "SECURITY_ID": ["s1", "s2"],
                          "TS": ["2026-12-17 09:30:00"] * 2})
    built = []
    fake_fn = mock.MagicMock(
        return_value={"000001": {"ID_QI": "000001"}, "600000": {"ID_QI": "600000"}})
    with mock.patch.object(mc, "_worker_strategy", return_value=(fake_fn, {})), \
            mock.patch.object(mc, "_build_stock",
                              side_effect=lambda code, *a, **k: built.append(code) or object()), \
            mock.patch("quant_platform.factor.stock_data_builder._ensure_daily_group_cache"):
        rows = mc._minagg_pool_task((["000001", "600000"], "20261217", "103000",
                                     ident, {("000001", 1): ["f"]}, "/x/s.py", {}))
    assert len(rows) == 2
    assert sorted(built) == ["000001", "600000"]


def test_minagg_pool_task_empty_ident_returns_empty(mc):
    # 空身份帧: 安全返回空并留 ERROR 日志(不再静默)
    rows = mc._minagg_pool_task((["000001"], "20261217", "103000",
                                 None, {}, "/x/s.py", {}))
    assert rows == []


def test_minagg_daily_uploads_full_day_to_oss(mc, tmp_path):
    import pandas as pd

    td = "20261217"
    eng = _mk_engine(td)
    eng.output_path = str(tmp_path)
    # 身份帧在父进程合成(2026-12-17 起 pool task 经 args 收身份帧)
    eng._market_df = pd.DataFrame({"ID_QI": ["000001", "600000"],
                                   "SECURITY_ID": ["s1", "s2"],
                                   "TS": ["2026-12-16"] * 2})
    up = []
    with mock.patch.object(mc, "_load_strategy",
                           return_value=(mock.MagicMock(), mock.MagicMock())), \
            mock.patch("quant_platform.data.native_shm_reader.scan_shm_dir",
                       return_value={("000001", 1): ["f"], ("600000", 1): ["f"]}), \
            mock.patch.object(mc, "_pool_codes", side_effect=lambda codes: codes), \
            mock.patch.object(mc, "_minagg_daily_pool_task",
                              side_effect=lambda shard, *a, **k: [
                                  {"ID_QI": c, "TS": "2026-12-17 09:30:00"} for c in shard]), \
            mock.patch.object(mc, "_upload_v2_minute_oss",
                              side_effect=lambda df, d, lab: up.append((d, lab, len(df)))), \
            mock.patch.object(mc, "_alert"), \
            mock.patch.dict(os.environ, PAUSE_ENV, clear=False):
        pool = mock.MagicMock()
        eng._pool = pool
        eng.n_workers = 2
        pool.imap_unordered.return_value = iter(
            [[{"ID_QI": c, "TS": "2026-12-17 09:30:00"} for c in shard]
             for shard in (["000001"], ["600000"])])
        mc.run_minagg_daily(eng)
    assert up == [(td, "daily", 2)]                  # 收盘全天档上传, label=daily
    assert (tmp_path / "minagg-feature" / f"{td}_daily.parquet").is_file()



# ── 会话版影子(eileen 2026-12-17 包) ─────────────────────────────────

def test_shadow_clock_delays_default_around_old_windows(shadow):
    # 0930→-900s=09:15 开盘基准档(全 T-1, 无盘中依赖); 1450→+120s 避开
    # 14:50/14:51 老调仓(v2 窗口 14:50 边界届时已由 minagg_stream 发布完整);
    # 其余 +120s
    assert shadow._clock_delay("093000") == -900.0
    assert shadow._clock_delay("094500") == 120.0
    assert shadow._clock_delay("130000") == 120.0
    assert shadow._clock_delay("145000") == 120.0
    with mock.patch.dict(os.environ, {"EILEEN_SHADOW_DELAY_093000": "-60"}):
        assert shadow._clock_delay("093000") == -60.0


def _session_env(**extra):
    base = {"EILEEN_SHADOW_ENABLED": "1", "EILEEN_SHADOW_CLOCKS": "093000",
            "EILEEN_SHADOW_DELAY_093000": "-3600", "EILEEN_SHADOW_WORK_DIR": "/tmp/esh-t"}
    base.update(extra)
    return base


def test_shadow_tick_runs_slot_and_marks_done(shadow, tmp_path):
    import pandas as pd

    svc = mock.MagicMock()
    svc.status = ("20261218", "ready")
    tb = pd.DataFrame({"code": ["600000"], "position": [0.5],
                       "target_volume": [1000], "buy_volume": [1000], "sell_volume": [0]})
    tb.attrs["audit"] = {"plan_id": "p1", "fees": 5.0, "risk_breach": False}
    svc.run_slot.return_value = {"000985": tb, "932000": tb.copy()}
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {"600000.XSHG": 10.0}
    eng._daily_limit_prices = {}
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe", return_value=pd.DataFrame({"code": ["600000"]})), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "_upload_shadow_oss"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 0, 30))), \
            mock.patch.dict(os.environ, _session_env(
                EILEEN_SHADOW_WORK_DIR=str(tmp_path / "eileen-shadow")), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert svc.run_slot.called and "093000" in shadow._STATE["done_all"]
    a = shadow._STATE["accts"]["000985"]
    assert a.cash == 2e7 - 10000.0 - 5.0
    summary = tmp_path / "eileen-shadow" / "products" / "20261218_093000" / "shadow_summary.json"
    assert summary.is_file()


def test_shadow_tick_px_falls_back_to_prior_close(shadow, tmp_path):
    # 实时快照完全为空(测试节点无 feeder / 行情闪断) → T-1 收盘价兜底,
    # 包内 require("eileen quotes unavailable") 不再饿死(2026-12-17 夜验踩中)
    import json

    import pandas as pd

    svc = mock.MagicMock()
    svc.status = ("20261218", "ready")
    tb = pd.DataFrame({"code": ["600000"], "position": [0.5],
                       "target_volume": [1000], "buy_volume": [1000], "sell_volume": [0]})
    tb.attrs["audit"] = {}
    captured = {}

    def _cap(clock, uni, contexts, **kw):
        captured.update({p: dict(ctx.meta["latest_prices"]) for p, ctx in contexts.items()})
        return {"000985": tb, "932000": tb.copy()}

    svc.run_slot.side_effect = _cap
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {}          # 无行情
    eng._daily_limit_prices = {}
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe", return_value=pd.DataFrame({"code": ["600000"]})), \
            mock.patch.object(shadow, "_fallback_close_prices",
                              return_value=pd.Series({"600000": 9.5, "000001": 11.0})), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "_upload_shadow_oss"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 33, 30))), \
            mock.patch.dict(os.environ, _session_env(
                EILEEN_SHADOW_WORK_DIR=str(tmp_path / "eileen-shadow")), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert "093000" in shadow._STATE["done_all"]
    assert captured["000985"] == {"600000": 9.5, "000001": 11.0}   # 兜底价进了 context
    summary = json.loads((tmp_path / "eileen-shadow" / "products" / "20261218_093000" /
                          "shadow_summary.json").read_text())
    assert summary["price_src"] == "T-1收盘兜底" and summary["prices"] == 2


def test_fallback_close_prices_reads_prior_daily_basic(shadow):
    # T-1 daily_basic 收盘价 → 干净 6 位码, 剔除空/零, 当日缓存
    import io as _io

    import pandas as pd

    buf = _io.BytesIO()
    pd.DataFrame({"ID_QI": ["600000.XSHG", "1.XSHE", "300750.XSHE"],
                  "close": [10.0, 0.0, 333.0]}).to_parquet(buf)
    bucket = mock.MagicMock()
    bucket.get_object.return_value.read.return_value = buf.getvalue()
    shadow._STATE.pop("pxfb", None)
    shadow._STATE.pop("pxfb_day", None)
    try:
        with mock.patch.object(shadow, "_dat_bucket", return_value=bucket):
            s = shadow._fallback_close_prices("20261218")
        assert s.to_dict() == {"600000": 10.0, "300750": 333.0}
        key = bucket.get_object.call_args[0][0]
        assert key.endswith("20261217/20261217_daily_basic_data.parquet")   # T-1
        with mock.patch.object(shadow, "_dat_bucket", return_value=bucket) as mb:
            shadow._fallback_close_prices("20261218")
            assert not mb.called                                           # 命中当日缓存
    finally:
        shadow._STATE.pop("pxfb", None)
        shadow._STATE.pop("pxfb_day", None)


def test_fallback_limits_boards_and_format(shadow):
    # T-1 收盘合成涨跌停: 引擎格式 {code: (high, low)}; 68/30 板 ±20% 其余 ±10%
    import pandas as pd

    with mock.patch.object(shadow, "_fallback_close_prices",
                           return_value=pd.Series({"600000": 10.0, "688001": 50.0, "300750": 100.0})):
        lim = shadow._fallback_limits("20261218")
    assert lim == {"600000": (11.0, 9.0), "688001": (60.0, 40.0), "300750": (120.0, 80.0)}


def test_shadow_tick_empty_limits_fall_back(shadow, tmp_path):
    # 引擎涨跌停表为空(测试节点无 MySQL mkt_limit) → 合成兜底进 context
    import pandas as pd

    svc = mock.MagicMock()
    svc.status = ("20261218", "ready")
    tb = pd.DataFrame({"code": ["600000"], "position": [0.5],
                       "target_volume": [1000], "buy_volume": [1000], "sell_volume": [0]})
    tb.attrs["audit"] = {}
    captured = {}

    def _cap(clock, uni, contexts, **kw):
        captured.update({p: dict(ctx.meta["limit_prices"]) for p, ctx in contexts.items()})
        return {"000985": tb, "932000": tb.copy()}

    svc.run_slot.side_effect = _cap
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {"600000.XSHG": 10.0}
    eng._daily_limit_prices = {}                     # 空 —— 测试节点真实形态
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe", return_value=pd.DataFrame({"code": ["600000"]})), \
            mock.patch.object(shadow, "_fallback_limits",
                              return_value={"600000": (11.0, 9.0)}), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "_upload_shadow_oss"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 33, 30))), \
            mock.patch.dict(os.environ, _session_env(
                EILEEN_SHADOW_WORK_DIR=str(tmp_path / "eileen-shadow")), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert captured["000985"] == {"600000": (11.0, 9.0)}


def test_scan_pool_files_rekeys_exchange_suffix():
    # shm 文件名后缀 _XSHG/_XSHE, 股票池/生产器分桶/冻结快照全按 .SH/.SZ 键。
    # 2026-12-17 夜归档回放实锤: 不归一则池交集恒空 → 启动即"无票可产"。
    # 非沪深后缀(北交所)静默跳过。
    import sys
    import types

    from quant_platform.live_engine import minagg_stream as ms

    fake = types.ModuleType("minute_store")

    def symbol(c):
        c = str(c)
        if c.endswith((".XSHG", ".XSHE")):
            return c.replace(".XSHG", ".SH").replace(".XSHE", ".SZ")
        raise ValueError(c)

    fake.symbol = symbol
    with mock.patch.dict(sys.modules, {"minute_store": fake}), \
            mock.patch("quant_platform.data.native_shm_reader.scan_shm_dir",
                       return_value={("600000.XSHG", 1): "/a",
                                     ("000001.XSHE", 1): ["/b0", "/b1"],
                                     ("430047.BJSE", 1): "/c"}):
        got = ms._scan_pool_files("/any")
    assert got == {("600000.SH", 1): "/a", ("000001.SZ", 1): ["/b0", "/b1"]}


def test_calendar_for_appends_today_before_daily_basic_upload(shadow):
    # 盘前当日 daily_basic 未传(15:30 才有) → 追加当日。2026-12-18 生产实锤:
    # 会话版重写丢失此逻辑, 09:00 prepare 秒挂 "calendar 不足: 含当日=False"。
    import types

    import pandas as pd

    fake_days = list(pd.bdate_range(end="2026-12-17", periods=320).strftime("%Y%m%d"))

    def fake_iter(bucket, prefix):
        ym = prefix.rstrip("/").rsplit("/", 1)[-1]
        for d in fake_days:
            if d[:6] == ym:
                yield types.SimpleNamespace(key=f"{d[:4]}/{ym}/{d}/{d}_daily_basic_data.parquet")

    with mock.patch.object(shadow, "_dat_bucket"), \
            mock.patch.object(shadow, "oss2_iter", side_effect=fake_iter):
        got = shadow._calendar_for("20261218")
    assert got[-1] == "20261218" and got[-2] == "20261217" and len(got) == 318

    # 与最近数据日间隔 >15 天(非交易日/日历服务缺数据)不盲补, 仍报错
    with mock.patch.object(shadow, "_dat_bucket"), \
            mock.patch.object(shadow, "oss2_iter", side_effect=fake_iter):
        with pytest.raises(RuntimeError, match="calendar 不足"):
            shadow._calendar_for("20270115")


def test_boundary_snapshot_rescans_until_complete():
    # 开盘换档毫秒级文件瞬失 → 有界重扫补齐(2026-12-18 09:31 实锤 KeyError)
    from quant_platform.data.native_shm_reader import KIND_DEAL, KIND_ORDER, KIND_TICK
    from quant_platform.live_engine import minagg_stream as ms

    k = ("600000.SH", KIND_TICK), ("600000.SH", KIND_ORDER), ("600000.SH", KIND_DEAL)
    incomplete = {k[0]: "/a", k[1]: "/b"}
    complete = {**incomplete, k[2]: "/c"}
    with mock.patch.object(ms, "_scan_pool_files", side_effect=[incomplete, incomplete, complete]), \
            mock.patch.object(ms, "_boundary_counts", return_value=({"cnt": 1}, {"id": 2})) as bc, \
            mock.patch.object(ms.time, "sleep") as sl:
        files, counts, ids = ms._boundary_snapshot("/any", {"600000.SH"}, "20240102", "093100")
    assert ids == {"id": 2} and bc.call_args[0][2:] == ("20240102","093100")
    assert files == complete and counts == {"cnt": 1}
    assert sl.call_count == 2 and bc.called
    # counts 键必须是 (code,kind) 元组集(2026-12-18 双实锤: 传裸代码集 → counts 恒空)
    assert bc.call_args[0][1] == set(k)


def test_committed_rows_trims_unwritten_tail(tmp_path):
    # 采集器先计数后写数据 → 尾部 Time=0 行剥掉(2026-12-18 竞态实锤:
    # LATE_OR_INVALID_EVENT_REBUILD_REQUIRED 的真根因); 只剥不增
    import struct
    from types import SimpleNamespace

    from quant_platform.data.native_shm_reader import SHM_HEADER_SIZE
    from quant_platform.live_engine import minagg_stream as ms

    f = tmp_path / "x.shm"
    rows = [[36000.0, 1.0, 2.0, 3.0], [36001.0, 1.0, 2.0, 3.0], [0.0] * 4, [0.0] * 4]
    f.write_bytes(b"\0" * SHM_HEADER_SIZE + b"".join(struct.pack("<4d", *r) for r in rows))
    with open(f, "rb") as fh:
        assert ms._committed_rows(fh, SimpleNamespace(row_count=4, n_cols=4)) == 2
        assert ms._committed_rows(fh, SimpleNamespace(row_count=2, n_cols=4)) == 2
        assert ms._committed_rows(fh, SimpleNamespace(row_count=0, n_cols=4)) == 0


def test_shadow_service_not_ready_skips_with_alert(shadow, tmp_path):
    svc = mock.MagicMock()
    svc.status = ("20261218", "failed")
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    alerts = []
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_alert", side_effect=lambda t, x: alerts.append(t)), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 33, 30))), \
            mock.patch.dict(os.environ, _session_env(), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert not svc.run_slot.called
    # 未就绪不跳档(preparing 中等下一 tick 重试), 告警已发
    assert "093000" not in shadow._STATE.get("done_all", set())
    assert any("会话未就绪" in t for t in alerts)


def test_shadow_paused_marks_done_without_run(shadow, tmp_path):
    svc = mock.MagicMock()
    svc.status = ("20261218", "ready")
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch("quant_platform.live_engine.pause_switch.new_factor_paused",
                       return_value=(True, "test")), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 33, 30))), \
            mock.patch.dict(os.environ, _session_env(), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert not svc.run_slot.called and "093000" in shadow._STATE["done_all"]


def test_shadow_opening_slot_preopen_failure_defers(shadow, tmp_path):
    import pandas as pd

    # 开盘档 09:15 触发(全 T-1): 会话包未在 now<09:30 验证过, 盘前 run_slot
    # 抛错不永久跳档 —— 每分钟顺延重试(09:30 恢复原语义)
    svc = mock.MagicMock()
    svc.status = ("20261218", "ready")
    svc.run_slot.side_effect = RuntimeError("pre-open not allowed")
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {}
    eng._daily_limit_prices = {}
    alerts = []
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe", return_value=pd.DataFrame({"code": ["600000"]})), \
            mock.patch.object(shadow, "_fallback_close_prices", return_value={"600000": 10.0}), \
            mock.patch.object(shadow, "_fallback_limits", return_value={}), \
            mock.patch.object(shadow, "_alert", side_effect=lambda t, x: alerts.append(t)), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 16, 5))), \
            mock.patch.dict(os.environ, _session_env(), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert svc.run_slot.called
    assert "093000" not in shadow._STATE.get("done_all", set())
    assert any("顺延重试" in t for t in alerts)


def test_shadow_opening_slot_postopen_failure_marks_done(shadow, tmp_path):
    import pandas as pd

    # 同一失败在 09:30 之后保持原语义: 标 done 不再重试
    svc = mock.MagicMock()
    svc.status = ("20261218", "ready")
    svc.run_slot.side_effect = RuntimeError("boom")
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {}
    eng._daily_limit_prices = {}
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe", return_value=pd.DataFrame({"code": ["600000"]})), \
            mock.patch.object(shadow, "_fallback_close_prices", return_value={"600000": 10.0}), \
            mock.patch.object(shadow, "_fallback_limits", return_value={}), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 31, 5))), \
            mock.patch.dict(os.environ, _session_env(), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert svc.run_slot.called
    assert "093000" in shadow._STATE["done_all"]


def test_shadow_day_rollover_clears_stale_done(shadow, tmp_path):
    import pandas as pd

    shadow._STATE["day"] = "20261215"
    shadow._STATE["done_all"] = {"093000"}
    svc = mock.MagicMock()
    svc.status = ("20261218", "ready")
    tb = pd.DataFrame({"code": ["600000"], "position": [0.0],
                       "target_volume": [0], "buy_volume": [0], "sell_volume": [0]})
    tb.attrs["audit"] = {}
    svc.run_slot.return_value = {"000985": tb, "932000": tb.copy()}
    eng = _mk_engine("20261218")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {}
    eng._daily_limit_prices = {}
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe", return_value=pd.DataFrame({"code": ["600000"]})), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "_upload_shadow_oss"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 18, 9, 33, 30))), \
            mock.patch.dict(os.environ, _session_env(), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    # 旧 done_all 不压制今天: run_slot 实际执行
    assert svc.run_slot.called


def test_v1_adapter_renames_suffix_and_adds_datetime(shadow):
    # 会话包默认 V1 前缀在我们 OSS 不存在; 适配器把 daily-feature 宽表
    # (股票列 code, 值带 XSHE/XSHG 后缀 + F_*_150000 + 若干无关杂列)
    # 转成包期望的分片形态(裸 F_ 列 + datetime=当日 15:00)。
    # 2026-12-17 会话二验实锤: 真实宽表股票列叫 code 而非 ID_QI,
    # 按列名直读 pyarrow 直接 ArrowInvalid(单测合成数据必须按真 schema 造)。
    import pandas as pd

    cfg_f = ["F_aaa", "F_bbb"]
    fake = pd.DataFrame({"code": ["600000.XSHG", "000001.XSHE"],
                         "date": ["2026-12-16"] * 2,
                         "TS_RECORDED_150000": ["2026-12-16 15:00:01"] * 2,
                         "data_latency_ms": [3, 5],
                         "F_aaa_150000": [1.0, 2.0], "F_bbb_150000": [3.0, 4.0]})
    base = mock.MagicMock()
    base.table.return_value = fake
    got = list(shadow._V1Adapter(base).factors("20261216", "v1", fcols=cfg_f))
    assert len(got) == 1
    df = got[0]
    assert list(df.columns) == ["ID_QI", "F_aaa", "F_bbb", "datetime"]
    # 后缀不在此剥 —— 包 v1_snapshot 自带 normalize_code
    assert df["ID_QI"].tolist() == ["600000.XSHG", "000001.XSHE"]
    assert df["datetime"].iloc[0] == pd.Timestamp("2026-12-16 15:00:00")
    base.table.assert_called_once()
    args = base.table.call_args[0]
    assert args[1].endswith("2026/202612/20261216/daily-feature/daily.parquet")
    assert args[2] is None  # 全列读回后自选股票列(code/ID_QI 双兼容)
    # 旧命名 ID_QI 的宽表仍兼容
    base.table.reset_mock()
    base.table.return_value = pd.DataFrame({"ID_QI": ["600000.XSHG"],
                                            "F_aaa_150000": [1.0],
                                            "F_bbb_150000": [3.0]})
    df2 = list(shadow._V1Adapter(base).factors("20261216", "v1", fcols=cfg_f))[0]
    assert list(df2.columns) == ["ID_QI", "F_aaa", "F_bbb", "datetime"]
    # 两个候选列名都没有 → 明确报错
    base.table.return_value = pd.DataFrame({"F_aaa_150000": [1.0], "F_bbb_150000": [3.0]})
    with pytest.raises(ValueError, match="无 ID_QI/code"):
        list(shadow._V1Adapter(base).factors("20261216", "v1", fcols=cfg_f))
    # v2 透传给 base
    with mock.patch.object(base, "factors", return_value=iter(["x"])) as mf:
        assert list(shadow._V1Adapter(base).factors("20261216", "v2")) == ["x"]
        mf.assert_called_once_with("20261216", "v2")


def test_minagg_stream_stamps_naive_local():
    # 流式生产器与 eileen_shadow 同用 naive 本地时间(生产 pod 本地=北京)。
    # 写死 Asia/Shanghai 会让 TZ 模拟的验证 pod 把"现在"判到盘后 →
    # 误退出"已过 150100"(2026-12-17 验证 pod 实锤)。
    from quant_platform.live_engine import minagg_stream as ms

    s = ms._stamp("20261217", "093100")
    assert s.tz is None and str(s) == "2026-12-17 09:31:00"
    assert ms._now().tz is None


def test_initial_last_stop_anchors_to_latest_existing_stop(tmp_path):
    # 盘中重启: 窗口起点锚定"磁盘上已有分钟文件的最近档位"(前一会话所产) ——
    # 旧版锚定本会话首产分钟会发布 101000_103000 这类错名窗口, 会话侧按
    # {前档}_{档} 约定找不到 094500_103000(2026-12-22 10:32 实锤)。正常早启动
    # 仍 000000; 有早间分钟但尚无档位也 000000; 无 store(兼容旧签名)000000。
    from quant_platform.live_engine import minagg_stream as ms

    class _Store:
        def __init__(self, root):
            self.root = root

        def file(self, label):
            return self.root / f"{label}.arrow"

    labels = ("093000", "094500", "103000", "113000")
    store = _Store(tmp_path)
    assert ms._initial_last_stop("093000", labels, store) == "000000"
    assert ms._initial_last_stop("094100", labels) == "000000"
    (tmp_path / "093500.arrow").write_bytes(b"")     # 有早间分钟但无档位
    assert ms._initial_last_stop("101000", labels, store) == "000000"
    (tmp_path / "094500.arrow").write_bytes(b"")     # 前会话产到 09:45 档
    assert ms._initial_last_stop("101000", labels, store) == "094500"
    (tmp_path / "103000.arrow").write_bytes(b"")
    assert ms._initial_last_stop("110100", labels, store) == "103000"


def test_filter_a_share_drops_bse_limits():
    # mkt_limit 2026-12-21 起含北交所行(XBEI), 引擎 _format_code 把 XBEI 兜底
    # 拼成 .XSHG → 包 account_snapshot 抛 exchange mismatch '920000.XSHG'
    # (2026-12-21 09:27 开盘档实锤)。limits 侧滤除北交所段(带/不带后缀)。
    from quant_platform.inference.eileen_shadow import _filter_a_share

    src = {"000001.XSHE": (11.0, 9.0), "920000.XSHG": (12.49, 6.73),
           "600000.XSHG": (1.0, 2.0), "430047": (3.0, 4.0),
           "830799.BJ": (5.0, 6.0), "870357": (7.0, 8.0),
           "899050": (9.0, 9.5)}
    out = _filter_a_share(src)
    assert "920000.XSHG" not in out and "430047" not in out
    assert "830799.BJ" not in out and "870357" not in out
    assert "000001.XSHE" in out and "600000.XSHG" in out and "899050" in out


# ── 2026-12-22 freeze 换代竞态: 驱动层重试(不动 vendor) ───────────────


def test_shm_retry_survives_busy_then_succeeds():
    # 09:35 实锤: 采集器写突发下 freeze._header 100µs 重试不够 →
    # SHM_HEADER_BUSY 杀会话。调用层退避重试两次后成功。
    from quant_platform.live_engine.minagg_stream import _shm_retry

    calls = []

    def flaky(x, *, k):
        calls.append(x)
        if len(calls) < 3:
            raise RuntimeError("SHM_HEADER_BUSY")
        return (x, k)

    with mock.patch("quant_platform.live_engine.minagg_stream.time.sleep") as ms:
        assert _shm_retry(flaky, 7, k="v") == (7, "v")
    assert calls == [7, 7, 7]
    assert [c.args[0] for c in ms.call_args_list] == [0.1, 0.2]


def test_shm_retry_other_errors_propagate_immediately():
    from quant_platform.live_engine.minagg_stream import _shm_retry

    def bad():
        raise RuntimeError("BAD_SHM_HEADER")

    with pytest.raises(RuntimeError, match="BAD_SHM_HEADER"):
        _shm_retry(bad)


def test_shm_retry_exhausted_reraises_last_busy():
    from quant_platform.live_engine.minagg_stream import _shm_retry

    def always_busy():
        raise RuntimeError("SHM_HEADER_BUSY")

    with mock.patch("quant_platform.live_engine.minagg_stream.time.sleep") as ms, \
            pytest.raises(RuntimeError, match="SHM_HEADER_BUSY"):
        _shm_retry(always_busy, attempts=3)
    assert len(ms.call_args_list) == 2  # 最后一次不睡直接抛


# ── 2026-12-22 影子执行层: ST/流式池过滤 + 三态闸门 + 真实持仓 ────────


def test_universe_filters_st_and_stream_pool(shadow, tmp_path):
    import pandas as pd

    shadow._STATE.update({"uni": ["000001", "600000", "600001", "688311"],
                          "uni_day": "20261222"})
    engine = mock.MagicMock()
    engine._st_code6_set = {"600001"}                 # 与老链路同源判定
    pool = tmp_path / "20261222" / "universe.json"
    pool.parent.mkdir(parents=True)
    pool.write_text('{"codes": ["600000.SH", "600001.SZ", "000001.SZ"]}', encoding="utf-8")
    with mock.patch.dict(os.environ, {"MINAGG_STREAM_ROOT": str(tmp_path)}, clear=False):
        uni = shadow._universe("20261222", engine)
    # 600001=ST 剔; 688311 无数据流(不在池内, 不可买)剔
    assert uni["code"].tolist() == ["000001", "600000"]


def test_universe_st_from_daily_basic_fallback(shadow):
    import pandas as pd

    shadow._STATE.update({"uni": ["600000", "000003"], "uni_day": "20261222"})
    bucket = mock.MagicMock()
    bucket.get_object.return_value.read.return_value = pd.DataFrame({
        "ID_QI": ["600000.XSHG", "000003.XSHE", "000004.XSHE"],
        "SEC_SHORT_NAME": ["浦发银行", "*ST东电", "退市西水"],
    }).to_parquet(index=False)
    with mock.patch.object(shadow, "_dat_bucket", return_value=bucket):
        uni = shadow._universe("20261222", None)
    assert uni["code"].tolist() == ["600000"]


def test_execution_gate_old_chain_semantics(shadow):
    import pandas as pd

    tb = pd.DataFrame({
        "code": ["600000", "600519", "000001", "688311", "300750", "000002", "000004"],
        "position": [0.1] * 7,
        "target_volume": [1000, 700, 0, 500, 0, 0, 0],
        "buy_volume": [1000, 200, 0, 500, 0, 0, 0],
        "sell_volume": [0, 0, 2000, 0, 800, 100, 300],
    })
    px = pd.Series({"600000": 11.0, "600519": 100.0, "000001": 9.05, "688311": 10.0,
                    "300750": 8.9, "000002": 10.0, "000004": 5.0})
    limits = {"600000": (11.0, 9.0), "600519": (100.0, 90.0), "000001": (11.0, 9.0),
              "688311": (12.0, 8.0), "300750": (10.0, 9.0)}
    cur_vol = pd.Series({"600519": 500.0, "000001": 2000.0, "300750": 800.0,
                         "000002": 100.0, "000004": 300.0})
    frozen = {"688311", "000004"}
    out, blocked = shadow._execution_gate(tb, px, limits, cur_vol, frozen)
    b = {x["code"]: x["reason"] for x in blocked}
    # 涨停不买: 未持有 + 价=涨停 → 买单剔, target 回落 0(老链路同规则)
    assert b["600000"] == "LIMIT_UP_NO_BUY"
    assert out.loc[out["code"] == "600000", "buy_volume"].iloc[0] == 0
    assert out.loc[out["code"] == "600000", "target_volume"].iloc[0] == 0
    # 已持有的加仓不拦(老链路 at_high_limit 只拦未持有)
    assert out.loc[out["code"] == "600519", "buy_volume"].iloc[0] == 200
    # 停牌冻结: 买/卖双拦, target 回落当前持仓
    assert b["688311"] == "SUSPENDED_NO_BUY"
    assert b["000004"] == "SUSPENDED_NO_SELL"
    assert out.loc[out["code"] == "000004", "target_volume"].iloc[0] == 300
    # 跌停不卖(影子执行层新增, 老链路没有): 价 8.9 ≤ 低 9.0
    assert b["300750"] == "LIMIT_DOWN_NO_SELL"
    assert out.loc[out["code"] == "300750", "target_volume"].iloc[0] == 800
    # 正常腿不动: 000001 卖 9.05 > 低 9.0; 000002 无涨跌停数据不拦
    assert out.loc[out["code"] == "000001", "sell_volume"].iloc[0] == 2000
    assert out.loc[out["code"] == "000002", "sell_volume"].iloc[0] == 100


def test_execution_gate_sell_guard_switch(shadow):
    import pandas as pd

    tb = pd.DataFrame({"code": ["300750"], "position": [0.1],
                       "target_volume": [0], "buy_volume": [0], "sell_volume": [800]})
    px = pd.Series({"300750": 8.9})
    limits = {"300750": (10.0, 9.0)}
    cur_vol = pd.Series({"300750": 800.0})
    with mock.patch.dict(os.environ, {"EILEEN_SHADOW_SELL_GUARD": "0"}, clear=False):
        out, blocked = shadow._execution_gate(tb, px, limits, cur_vol, set())
    assert blocked == [] and out["sell_volume"].iloc[0] == 800


def test_account_from_real_and_offtable_holdings(shadow):
    import pandas as pd

    ctx = mock.MagicMock()
    ctx.positions = pd.DataFrame({
        "code": ["600000", "000001", "688311"],
        "current_volume": [1000, 2000, 500],
        "available_volume": [1000, 1500, 0],      # 000001 冻 500; 688311 全冻(停牌)
        "last_price": [10.0, 5.0, 20.0],
    })
    ctx.account = pd.DataFrame([{"total_asset": 1_500_000.0, "available_cash": 300_000.0,
                                 "market_value": 1_200_000.0}])
    a = shadow._Account.from_real("eileen-shadow-000985", ctx)
    assert a.real and a.cash == 300_000.0 and a.total == 1_500_000.0
    assert int(a.vol["688311"]) == 500 and int(a.avail["688311"]) == 0
    assert int(a.avail["000001"]) == 1500
    # 调仓表不含 688311(已剔出宇宙): 表外持仓不丢, 券商可用 cap 约束仍在
    tb = pd.DataFrame({"code": ["600000", "000001"], "position": [0.5, 0.5],
                       "target_volume": [2000, 1000], "buy_volume": [1000, 0],
                       "sell_volume": [0, 1000]})
    px = pd.Series({"600000": 10.0, "000001": 5.0})
    fill = a.apply_targets(tb, px, None)
    assert int(a.vol["688311"]) == 500                    # 表外持仓保留
    assert int(a.vol["600000"]) == 2000
    assert int(a.avail["600000"]) == 1000                 # T+1: 本档买入不可用
    assert int(a.vol["000001"]) == 1000
    assert int(a.avail["000001"]) == 500                  # T+1: 期初可用1500 - 卖1000
    assert fill["n_positions"] == 3
    assert a.cash == 300_000.0 + 5000.0 - 10000.0 - 0.0005 * 15000.0
    # 余额不可用 → raise(调用方顺延重试, 绝不拿空账户当真实账本)
    ctx2 = mock.MagicMock()
    ctx2.positions = pd.DataFrame()
    ctx2.account = pd.DataFrame()
    with pytest.raises(RuntimeError, match="余额不可用"):
        shadow._Account.from_real("x", ctx2)


def test_write_dryrun_orders_and_blocked(shadow, tmp_path):
    import csv

    import pandas as pd

    tb = pd.DataFrame({"code": ["600000", "000001"], "position": [0.5, 0.5],
                       "target_volume": [2000, 1000], "buy_volume": [1000, 0],
                       "sell_volume": [0, 1000]})
    px = pd.Series({"600000": 10.0, "000001": 5.0})
    blocked = [{"code": "688311", "side": "sell", "volume": 500.0, "price": 20.0,
                "reason": "SUSPENDED_NO_SELL"}]
    gate = shadow._write_dryrun(tmp_path, "000985", tb, blocked, px)
    assert gate == {"orders": 2, "blocked": {"SUSPENDED_NO_SELL": 1}}
    rows = list(csv.DictReader((tmp_path / "dryrun_orders_000985.csv")
                               .read_text(encoding="utf-8").splitlines()))
    assert [(r["code"], r["side"]) for r in rows] == [("600000", "buy"), ("000001", "sell")]
    blk = list(csv.DictReader((tmp_path / "blocked_legs_000985.csv")
                              .read_text(encoding="utf-8").splitlines()))
    assert blk[0]["reason"] == "SUSPENDED_NO_SELL" and blk[0]["code"] == "688311"


def test_auction_revise_gates_opening_orders_after_0926(shadow, tmp_path):
    # 老链路时序: 涨停判定不早于 9:26 竞价。09:15 开盘档 T-1 价无闸(正常),
    # 9:26 后用引擎竞价取价(与老链路 auction_fetch 同源方法)对开盘单复跑
    # 涨停闸 → *_auction.csv = 实盘 9:30 会推的开盘单口径。
    import csv

    import pandas as pd

    svc = mock.MagicMock()
    svc.status = ("20261223", "ready")
    tb = pd.DataFrame({"code": ["600519", "600000"], "position": [0.3, 0.3],
                       "target_volume": [300, 1000], "buy_volume": [300, 1000],
                       "sell_volume": [0, 0]})
    tb.attrs["audit"] = {}
    svc.run_slot.return_value = {"000985": tb, "932000": tb.copy()}
    eng = _mk_engine("20261223")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {}          # 09:15 无行情 → T-1 兜底无闸
    eng._daily_limit_prices = {"600519": (100.0, 90.0), "600000": (11.0, 9.0)}
    eng._snapshot_target_prices_from_external = lambda codes: {
        "600519.XSHG": 100.0, "600000.XSHG": 10.5}    # 竞价价: 600519 一字涨停
    out = tmp_path / "eileen-shadow"
    env = _session_env(EILEEN_SHADOW_WORK_DIR=str(out))
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe", return_value=pd.DataFrame({"code": ["600519", "600000"]})), \
            mock.patch.object(shadow, "_fallback_close_prices", return_value=pd.Series({"600519": 98.0, "600000": 10.0})), \
            mock.patch.object(shadow, "_fallback_limits", return_value={}), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "_upload_shadow_oss"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 23, 9, 15, 30))), \
            mock.patch.dict(os.environ, env, clear=False):
        shadow.run_eileen_shadow_tick(eng)             # 09:15 开盘档
    assert "093000" in shadow._STATE["done_all"]
    d = out / "products" / "20261223_093000"
    orig = list(csv.DictReader((d / "dryrun_orders_000985.csv").read_text(encoding="utf-8").splitlines()))
    assert any(r["code"] == "600519" and r["side"] == "buy" for r in orig)  # 原始单含涨停买
    # 9:26:30(老链路 auction_fetch 同刻) → 错峰不触发
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 23, 9, 26, 30))), \
            mock.patch.dict(os.environ, env, clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert shadow._STATE.get("auction_day") is None
    # 9:27:30 → 竞价复核
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 23, 9, 27, 30))), \
            mock.patch.dict(os.environ, env, clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert shadow._STATE.get("auction_day") == "20261223"
    blk = list(csv.DictReader((d / "blocked_legs_000985_auction.csv").read_text(encoding="utf-8").splitlines()))
    assert {r["code"]: r["reason"] for r in blk}.get("600519") == "LIMIT_UP_NO_BUY"
    arev = list(csv.DictReader((d / "dryrun_orders_000985_auction.csv").read_text(encoding="utf-8").splitlines()))
    assert not any(r["code"] == "600519" and r["side"] == "buy" for r in arev)
    assert any(r["code"] == "600000" and r["side"] == "buy" for r in arev)  # 正常腿保留


def test_auction_revise_waits_when_prices_missing(shadow, tmp_path):
    # 竞价价未就绪 → 返回 False 每分钟顺延, 不产 _auction 文件(老链路
    # "部分缺失 9:30 不过滤直接推"的容忍语义在就绪前不判定)。
    import pandas as pd

    shadow._STATE.update({"day": "20261223", "done_all": {"093000"},
                          "open_tables": {"000985": pd.DataFrame({
                              "code": ["600519"], "position": [0.3],
                              "target_volume": [300], "buy_volume": [300], "sell_volume": [0]})},
                          "open_held": {"000985": pd.Series(dtype="float64")}})
    eng = _mk_engine("20261223")
    eng.output_path = str(tmp_path)
    eng._snapshot_target_prices_from_external = lambda codes: {}
    eng._snapshot_latest_prices = lambda: {}
    eng._daily_limit_prices = {"600519": (100.0, 90.0)}
    with mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "datetime", _FakeDT(datetime(2026, 12, 23, 9, 26, 30))), \
            mock.patch.dict(os.environ, _session_env(
                EILEEN_SHADOW_WORK_DIR=str(tmp_path / "eileen-shadow")), clear=False):
        assert shadow._auction_revise(eng, "20261223") is False
    assert not (tmp_path / "eileen-shadow" / "products" / "20261223_093000"
                / "dryrun_orders_000985_auction.csv").exists()


def test_shadow_tick_real_holdings_and_gate_integration(shadow, tmp_path):
    # 明日全链路干跑的主路径: 真实持仓初始化(两产品) + 停牌冻结估值 +
    # 执行闸门 + 干跑订单/被拦腿落盘。全部外部通道 mock。
    import json

    import pandas as pd

    real_ctx = mock.MagicMock()
    real_ctx.meta = {"positions_usable": True}
    real_ctx.positions = pd.DataFrame({
        "code": ["600000", "688311"], "current_volume": [1000, 500],
        "available_volume": [1000, 500], "last_price": [10.0, 20.0]})
    real_ctx.account = pd.DataFrame([{"total_asset": 400_000.0, "available_cash": 150_000.0,
                                      "market_value": 250_000.0}])
    yinhe_ctx = mock.MagicMock()
    yinhe_ctx.positions = pd.DataFrame({
        "code": ["000001"], "qty": [2000], "available_qty": [2000], "last_price": [5.0]})
    yinhe_ctx.account = pd.DataFrame([{"total_asset": 200_000.0, "available_cash": 190_000.0,
                                       "market_value": 10_000.0}])
    svc = mock.MagicMock()
    svc.status = ("20261222", "ready")
    # 000985: 卖 688311(停牌冻结, 应拦) + 买 600519(涨停未持有, 应拦)
    # 932000: 正常买 000002
    tb985 = pd.DataFrame({"code": ["688311", "600519"], "position": [0.0, 0.1],
                          "target_volume": [0, 300], "buy_volume": [0, 300],
                          "sell_volume": [500, 0]})
    tb985.attrs["audit"] = {}
    tb2k = pd.DataFrame({"code": ["000002"], "position": [0.2],
                         "target_volume": [1000], "buy_volume": [1000], "sell_volume": [0]})
    tb2k.attrs["audit"] = {}
    svc.run_slot.return_value = {"000985": tb985, "932000": tb2k}
    eng = _mk_engine("20261222")
    eng.output_path = str(tmp_path)
    eng._snapshot_latest_prices = lambda: {"600000.XSHG": 10.5, "600519.XSHG": 100.0,
                                           "000001.XSHE": 5.2, "000002.XSHE": 4.0}
    eng._daily_limit_prices = {"600519": (100.0, 90.0), "688311": (22.0, 18.0),
                               "600000": (11.5, 9.5), "000002": (4.4, 3.6)}
    fake_adapter = mock.MagicMock()
    fake_adapter.get_positions.return_value = yinhe_ctx
    fake_registry = mock.MagicMock()
    fake_spec = mock.MagicMock()
    fake_spec.benchmark_code = "932000"
    fake_registry.values.return_value = [fake_spec]
    out = tmp_path / "eileen-shadow"
    with mock.patch.object(shadow, "_ensure_service", return_value=(svc, mock.MagicMock())), \
            mock.patch.object(shadow, "_universe",
                              return_value=pd.DataFrame({"code": ["600000", "600519", "000002"]})), \
            mock.patch.object(shadow, "_fallback_close_prices",
                              return_value=pd.Series({"688311": 20.0})), \
            mock.patch("quant_platform.broker.order_context.get_portfolio_context",
                       return_value=real_ctx), \
            mock.patch("quant_platform.inference.product_registry.load_products_from_env",
                       return_value=fake_registry), \
            mock.patch("quant_platform.inference.index_product.YinHeBrokerAdapter",
                       return_value=fake_adapter), \
            mock.patch.object(shadow, "_alert"), \
            mock.patch.object(shadow, "_upload_shadow_oss"), \
            mock.patch.object(shadow, "datetime",
                              _FakeDT(datetime(2026, 12, 22, 9, 33, 30))), \
            mock.patch.dict(os.environ, _session_env(
                EILEEN_SHADOW_WORK_DIR=str(out), EILEEN_SHADOW_REAL_HOLDINGS="1"), clear=False):
        shadow.run_eileen_shadow_tick(eng)
    assert "093000" in shadow._STATE["done_all"]
    accts = shadow._STATE["accts"]
    assert accts["000985"].real and accts["932000"].real
    assert accts["000985"].cash == 150_000.0
    # 688311 停牌卖单被拦 → 持仓不丢; 600519 涨停买单被拦
    assert int(accts["000985"].vol["688311"]) == 500
    assert "600519" not in accts["000985"].vol.index
    assert int(accts["932000"].vol["000002"]) == 1000
    d = out / "products" / "20261222_093000"
    import csv as _csv

    blk = list(_csv.DictReader((d / "blocked_legs_000985.csv")
                               .read_text(encoding="utf-8").splitlines()))
    reasons = {r["code"]: r["reason"] for r in blk}
    assert reasons.get("688311") == "SUSPENDED_NO_SELL"
    assert reasons.get("600519") == "LIMIT_UP_NO_BUY"
    orders = list(_csv.DictReader((d / "dryrun_orders_932000.csv")
                                  .read_text(encoding="utf-8").splitlines()))
    assert orders and orders[0]["code"] == "000002" and orders[0]["side"] == "buy"
    summary = json.loads((d / "shadow_summary.json").read_text(encoding="utf-8"))
    assert summary["real_holdings"] is True and summary["dry_run"] is True
    assert summary["frozen"] == ["688311"]
    assert (out / "products" / "20261222_real_init" / "real_holdings_000985.csv").is_file()


# ── 驱动防僵尸(2026-12-23: kill -9 主进程后 worker 存活反打老链路) ──────


def test_spawn_pdeathsig_noop_in_main_process():
    """主进程内 _arm_spawn_pdeathsig 为 no-op 且不抛错(spawn worker 内才武装)。"""
    from quant_platform.live_engine import minagg_stream as ms

    assert ms._arm_spawn_pdeathsig() is False


def test_instance_lock_single_hold(tmp_path):
    """单实例 flock: 第二次获取被拒; 持有者释放后可再次获取。"""
    from quant_platform.live_engine import minagg_stream as ms

    fd1 = ms._acquire_instance_lock(tmp_path)
    assert fd1 is not None
    assert (tmp_path / ".driver.lock").is_file()
    try:
        assert ms._acquire_instance_lock(tmp_path) is None  # 双实例就地拒绝
    finally:
        os.close(fd1)  # 内核释放 flock
    fd2 = ms._acquire_instance_lock(tmp_path)
    assert fd2 is not None
    os.close(fd2)


def test_kill_group_peers_safe_without_proc():
    """无 /proc 平台(darwin/测试环境) no-op 不抛错, 返回 int。"""
    from quant_platform.live_engine import minagg_stream as ms

    assert isinstance(ms._kill_group_peers(), int)


@pytest.mark.skipif(sys.platform != "linux", reason="/proc 进程组收割仅 Linux 生效")
def test_kill_group_peers_kills_sibling():
    """同进程组的兄弟进程被收割, 组外进程不受影响(Linux 容器语义)。"""
    import subprocess
    import time as _time

    from quant_platform.live_engine import minagg_stream as ms

    sibling = subprocess.Popen(["sleep", "60"])
    outside = subprocess.Popen(
        ["setsid", "sleep", "60"])  # 独立会话 → 不同进程组
    _time.sleep(0.3)
    try:
        reaped = ms._kill_group_peers()
        assert reaped >= 1
        assert sibling.poll() is not None       # 同组: 已被 SIGKILL
        assert outside.poll() is None           # 组外: 不受影响
    finally:
        sibling.kill()
        outside.kill()
        sibling.wait()
        outside.wait()

def _ppid(pid):
    try:
        with open("/proc/%d/stat" % pid) as f:
            return int(f.read().rsplit(") ", 1)[1].split()[1])
    except (OSError, IndexError, ValueError):
        return -1


@pytest.mark.skipif(sys.platform != "linux", reason="PDEATHSIG/proc 仅 Linux")
def test_fork_workers_die_with_parent_kill9():
    """kill -9 会话 leader 后全部 fork worker 被内核回收(12-23 僵尸群回归测试)。

    os.register_at_fork(after_in_child=_set_pdeathsig) 在任何 fork 子进程内
    武装 PR_SET_PDEATHSIG —— 父进程无论怎么死(含 kill -9), worker 即刻回收。
    判据用 stat 状态位: Z(僵尸)=已死待收割, 不能用 /proc 存在性(僵尸也有条目)。
    """
    import multiprocessing as mp
    import os
    import time

    from quant_platform.live_engine import minagg_stream as ms

    def _hold():
        time.sleep(120)

    def _state(pid):
        try:
            with open("/proc/%d/stat" % pid) as f:
                return f.read().rsplit(") ", 1)[1].split()[0]
        except OSError:
            return "GONE"

    assert ms._install_worker_pdeathsig._installed is True

    r, w = os.pipe()
    leader = os.fork()
    if leader == 0:  # 会话 leader: 起 3 个 fork worker
        try:
            os.setsid()
            procs = [mp.Process(target=_hold) for _ in range(3)]
            for p in procs:
                p.start()
            os.write(w, b"ready")
        finally:
            os.close(w)
            os.close(r)
        time.sleep(120)
        os._exit(0)
    os.close(w)
    assert os.read(r, 16) == b"ready"
    os.close(r)
    kids = []
    for _ in range(20):
        kids = [int(n) for n in os.listdir("/proc") if n.isdigit()
                and _ppid(int(n)) == leader]
        if len(kids) >= 3:
            break
        time.sleep(0.5)
    assert len(kids) == 3
    assert all(_state(k) in ("S", "R") for k in kids)  # 杀前必须活着

    os.kill(leader, 9)  # 模拟今天的外部 kill -9
    time.sleep(2)
    assert all(_state(k) in ("Z", "GONE") for k in kids), \
        [(_state(k)) for k in kids]


def test_minagg_rollover_and_delayed_ledger(tmp_path):
    """A future empty suffix must not close a part which can still grow."""
    import struct
    from quant_platform.data import native_shm_reader as sh
    from quant_platform.live_engine import minagg_stream as ms
    key = ("600006.SH", sh.KIND_DEAL)
    files = [tmp_path / ("quant_deal_600006_XSHG" + s + ".mmap")
             for s in ("", "_part001", "_part002")]
    cuts = tmp_path / ".minagg-cuts"
    cuts.mkdir()
    ledgers = []
    for f, n, first, second in zip(files, (2,2,1), (1,0,0), (2,1,0)):
        cols = sh.COLS_BY_KIND[key[1]]
        f.write_bytes(struct.pack("<8Q", sh.SHM_MAGIC, sh.SHM_VERSION,
                                  key[1], 2, cols, n, 20240102, 6)
                      + struct.pack("<d", 34259.8) * (n*cols))
        st = f.stat()
        data = struct.pack("<8Q",0x4d41474743555431,20240102,st.st_dev,st.st_ino,
                           n,first+1,second+1,n+1).ljust(4096, b"\0")
        ledgers.append(data)
        if f != files[-1]:
            (cuts/f.name).write_bytes(data)
    sleeps = []
    def finish_init(wait):
        sleeps.append(wait)
        (cuts/files[-1].name).write_bytes(ledgers[-1])
    with mock.patch.object(ms.time, "sleep", side_effect=finish_init):
        for label, expected in (("093100",[1]),("093200",[2,1]),("093300",[2,2,1])):
            curr = {key: files[:]}
            counts, ids = ms._boundary_counts(curr,{key},"20240102",label)
            assert counts[key] == expected
            assert curr[key] == files[:len(expected)]
            assert len(ids[key]) == len(expected)
    assert len(sleeps) == 1

    for missing_files in ([files[1]], [files[0], files[2]]):
        with pytest.raises(RuntimeError, match="MISSING_SHM_PART"):
            ms._boundary_counts({key: missing_files}, {key}, "20240102", "093300")
        missing = {}
        ms._boundary_counts({key: missing_files}, {key}, "20240102", "093300", missing)
        assert missing[key[0]].startswith("MISSING_SHM_PART")


@pytest.mark.parametrize("failure", [None, "read", "stock", "cut"])
def test_minagg_local_resume_with_frozen_work(tmp_path, failure):
    from types import SimpleNamespace
    from contextlib import ExitStack
    from quant_platform.live_engine import minagg_stream as ms
    day = "20240102"
    folder = tmp_path/day
    for name in ("minutes","snapshots","capturing"):
        (folder/name).mkdir(parents=True)
    (folder/"universe.json").touch()
    (folder/"snapshots"/"100600.json").touch()
    (folder/"capturing"/"100700.json").touch()
    # 10:08 has no capture authorization. Do not invent a snapshot.
    (folder/"minutes"/"094500.arrow").touch()
    store = SimpleNamespace(codes=("600006.SH",),file=lambda label:folder/"minutes"/(label+".arrow"))
    labels = ("094500","100600","100700","100800","100900")
    calls, starts, frozen, windows, attempts = [], [], [], [], []
    class Blocked(RuntimeError):
        failed = {"600006.SH": "sequence reversal"}
    def freeze(store, label, *args, **kwargs):
        attempts.append(label)
        if label == "100700" and (failure == "cut" or (failure == "read" and attempts.count(label) == 1)):
            raise FileNotFoundError("missing SHM part")
        frozen.append(label)
    class Probe:
        workers = ()
        def __init__(self,*args,**kwargs):
            starts.append(1)
        def close(self):
            pass
        def produce(self,label):
            calls.append(label)
            if failure == "stock" and label == "100600":
                raise Blocked()
            return dict(workers=1,seconds=0.,compute=0.)
    def window(kind, label):
        windows.append((kind,label))
        p = tmp_path/day/kind/(label+".parquet")
        p.parent.mkdir(exist_ok=True)
        p.touch()
    clock = iter([ms.pd.Timestamp("2024-01-02 10:08:30")])
    with ExitStack() as stack:
        stack.enter_context(mock.patch.dict(os.environ, TRADING_DAY=day,
            MINAGG_STREAM_ROOT=str(tmp_path), EILEEN_LIVE_WINDOWS=str(tmp_path),
            FACTOR_OUTPUT_PATH=str(tmp_path), MINAGG_STREAM_NICE="0"))
        for obj, attr, val in [
            (os,"setsid",lambda:None), (os,"getsid",lambda pid:os.getpid()),
            (os,"getpgrp",os.getpid), (ms,"_install_exit_reaper",lambda:None),
            (ms,"_acquire_instance_lock",lambda root:1), (ms,"_setup_bundle",lambda:None),
            (ms,"_pool_codes",mock.Mock(side_effect=AssertionError("OSS called"))),
            (ms,"_paused",lambda:False), (ms,"_alert",lambda *a:None),
            (ms,"_now",lambda:next(clock,ms.pd.Timestamp("2024-01-02 10:10:00"))),
            (ms,"SNAP_STOPS",("094500",)), (ms,"_boundary_snapshot",lambda *a:({},{},{})),
            (ms,"_publish_v1_snapshot",lambda d,s,r,**kw:window("v1",s)),
            (ms,"_publish_v2_window",lambda *a:window("v2",a[-2]+"_"+a[-1]))]:
            stack.enter_context(mock.patch.object(obj,attr,val))
        stack.enter_context(mock.patch.dict(sys.modules, {
            "stream_producer":SimpleNamespace(Producer=Probe, FrozenMinuteBlocked=Blocked),
            "minute_store":SimpleNamespace(LABELS=labels,MinuteStore=lambda *a:store,put_json=lambda *a:None),
            "freeze":SimpleNamespace(record_frozen=freeze)}))
        assert ms._main_session() == int(failure in ("stock", "cut"))
    assert attempts.count("100700") == {"read": 2, "cut": 4}.get(failure, 1)
    assert frozen == (["100900"] if failure == "cut" else ["100700","100900"])
    assert calls == ["100600", *frozen]
    assert len(starts)==2 and sorted(windows)==[("v1","094500"),("v2","000000_094500")]


def test_eileen_shadow_t1_available():
    """T+1 回归(2026-12-24 实锤 7 笔违规卖出 14.2 万):
    买入永不增加可用; 当日新买票(不在期初 cap 表)全天可用为 0;
    期初真实持仓受券商可用约束, 卖出递减可用, 买回不恢复。"""
    pd = pytest.importorskip("pandas")
    from quant_platform.inference.eileen_shadow import _Account

    def targets(rows):
        return pd.DataFrame(rows, columns=["code", "target_volume", "buy_volume", "sell_volume"])

    px = pd.Series({"600001": 10.0, "300002": 5.0})
    a = _Account("test", 1_000_000.0)
    a.vol = pd.Series({"600001": 1000.0})
    a.cap = pd.Series({"600001": 800.0})   # 券商可用 800(冻结 200)
    a.avail = a.cap.copy()
    a.last = pd.Series({"600001": 10.0})

    # 档1: 期初票再买 200, 新票 300002 买 500
    a.apply_targets(targets([["600001", 1200, 200, 0], ["300002", 500, 500, 0]]), px)
    assert a.vol["600001"] == 1200 and a.avail["600001"] == 800   # 买入不加可用, 仍受 cap
    assert a.vol["300002"] == 500 and a.avail["300002"] == 0      # 当日新买 → 可用 0

    # 档2: 期初票卖 300 → 可用 500; 全清后买回 → 可用仍 0(当日买回不可卖)
    a.apply_targets(targets([["600001", 900, 0, 300]]), px)
    assert a.avail["600001"] == 500
    a.apply_targets(targets([["600001", 1100, 200, 0]]), px)
    assert a.vol["600001"] == 1100 and a.avail["600001"] == 500   # 买回不恢复可用

    # 档3: 传入推理的快照里, 新票可用必须为 0 (旧 bug: 11400 泄漏)
    ctx = a.context("20261224", "145000", px, {})
    snap = ctx.positions.set_index("code")["available_volume"]
    assert snap["300002"] == 0 and snap["600001"] == 500
