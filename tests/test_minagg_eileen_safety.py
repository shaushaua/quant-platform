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
def shadow():
    from importlib import reload

    from quant_platform.inference import eileen_shadow as es

    reload(es)          # 清模块级 _STATE / _last_busy_alert
    return es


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
    # 第二档: 模型要求卖掉 000001 一半 —— 按返回股数演进, T+1 可用=原持仓
    t2 = pd.DataFrame({"code": ["000001"], "position": [0.15],
                       "target_volume": [150000], "buy_volume": [0], "sell_volume": [150000]})
    fill2 = a.apply_targets(t2, px, None)            # audit 无 fees → 费率兜底
    assert fill2["sell_amount"] == 1500000.0
    assert fill2["fees"] == 0.0005 * 1500000.0
    assert int(a.vol["000001"]) == 150000
    assert int(a.avail["000001"]) == 150000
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
            mock.patch.object(ms, "_boundary_counts", return_value={"cnt": 1}) as bc, \
            mock.patch.object(ms.time, "sleep") as sl:
        files, counts = ms._boundary_snapshot("/any", {"600000.SH"})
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


def test_initial_last_stop_anchors_to_first_produced_label():
    # 盘中重启恢复: last_stop 若仍从 000000 起步, 每个档位 [000000,档位) 发布
    # 恒缺早间分钟而报错, 当天窗口发布全灭(2026-12-20 彩排实锤: 09:40 重启
    # → 09:45 报 "v2 窗口缺分钟 093100")。窗口起点必须锚定本会话首产标签;
    # 正常早启动(first=首标签)行为零变化。
    from quant_platform.live_engine import minagg_stream as ms

    labels = ("093100", "093200", "093300", "093400", "094100", "094200")
    assert ms._initial_last_stop("093100", labels) == "000000"
    assert ms._initial_last_stop("094100", labels) == "094100"
    assert ms._initial_last_stop("093400", labels) == "093400"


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
