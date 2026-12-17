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


def test_shadow_open_clock_fires_at_0900(shadow):
    # 开盘档专用 -1800s 延迟: 09:00 触发, ~09:06 算完 —— 完全避开老链路
    # 09:10 预计算 / 09:26 竞价 / 09:30 推单(输入全是 T-1/T-2 全天因子)
    ran, init, run = _tick(shadow, _at(8, 59, 45), EILEEN_SHADOW_PREWARM_STOP="08:50")
    assert ran == []
    run.assert_not_called()
    ran, init, run = _tick(shadow, _at(9, 0, 5))
    assert ran == ["093000"]
    init.assert_called_once()
    run.assert_called_once()


def test_shadow_tail_clock_fires_at_1442(shadow):
    # 尾盘档专用 -480s: 14:42 触发, ~14:48 算完, 避开老 14:50 调仓
    ran, _, run = _tick(shadow, _at(14, 41, 50), EILEEN_SHADOW_CLOCKS="145000")
    assert ran == []
    ran, _, run = _tick(shadow, _at(14, 42, 10), EILEEN_SHADOW_CLOCKS="145000")
    assert ran == ["145000"]


def test_shadow_intraday_clock_uses_global_120s(shadow):
    # 盘中档走全局 120s: 10:30 档触发时刻 10:32:00, 10:31:59 不触发
    ran, _, run = _tick(shadow, _at(10, 31, 59), EILEEN_SHADOW_CLOCKS="103000")
    assert ran == []
    run.assert_not_called()
    ran, _, run = _tick(shadow, _at(10, 32, 5), EILEEN_SHADOW_CLOCKS="103000")
    assert ran == ["103000"]


def test_shadow_per_clock_delay_env_override(shadow):
    # EILEEN_SHADOW_DELAY_093000=0 → 09:30 整触发(覆盖专用默认 -240)
    ran, _, run = _tick(shadow, _at(9, 29, 59), EILEEN_SHADOW_DELAY_093000="0")
    assert ran == []
    ran, _, run = _tick(shadow, _at(9, 30, 5), EILEEN_SHADOW_DELAY_093000="0")
    assert ran == ["093000"]
    run.assert_called_once()


def test_shadow_done_clocks_skip_to_next(shadow):
    shadow._STATE.update(day="20261217", done_all={"093000"})
    ran, _, run = _tick(shadow, _at(9, 48))
    assert ran == ["094500"]
    run.assert_called_once()


def test_shadow_day_rollover_clears_stale_done_all(shadow):
    # 昨日的 done_all 不能压制今天的档(进程跨日存活场景)
    shadow._STATE.update(day="20261216",
                         done_all={"093000", "094500", "103000", "113000", "133000", "145000"})
    ran, init, _ = _tick(shadow, _at(9, 33))
    assert ran == ["093000"]
    init.assert_called_once()


def test_shadow_prewarms_before_first_clock(shadow):
    called = []

    def fake_init(engine, td):
        called.append(td)
        return {"done": set(), "day": td}

    with mock.patch.dict(os.environ, {**PAUSE_ENV, "EILEEN_SHADOW_ENABLED": "1"}, clear=False), \
            mock.patch.object(shadow, "datetime", _FakeDT(_at(8, 55))), \
            mock.patch.object(shadow, "_init_state", side_effect=fake_init), \
            mock.patch.object(shadow, "_alert"):
        shadow.run_eileen_shadow_tick(_mk_engine())
        shadow.run_eileen_shadow_tick(_mk_engine())
    # 08:55 未到任何档: 第一 tick 预热, 第二 tick 已就绪(且在 5 分钟重试间隔内)不再初始化
    assert called == ["20261217"]
    assert shadow._STATE["state"]["day"] == "20261217"


def test_shadow_prewarm_stops_at_0905(shadow):
    # 09:05 截止后不再起预热(老链路 09:10 open_precompute 之前必须让路)
    called = []

    def fake_init(engine, td):
        called.append(td)
        return {"done": set(), "day": td}

    with mock.patch.dict(os.environ, {**PAUSE_ENV, "EILEEN_SHADOW_ENABLED": "1",
                                      "EILEEN_SHADOW_CLOCKS": "130000"}, clear=False), \
            mock.patch.object(shadow, "datetime", _FakeDT(_at(9, 6))), \
            mock.patch.object(shadow, "_init_state", side_effect=fake_init), \
            mock.patch.object(shadow, "_alert"):
        shadow.run_eileen_shadow_tick(_mk_engine())
    assert called == []
    assert "state" not in shadow._STATE


def test_shadow_prewarm_cutoff_env_overridable(shadow):
    called = []

    def fake_init(engine, td):
        called.append(td)
        return {"done": set(), "day": td}

    with mock.patch.dict(os.environ, {**PAUSE_ENV, "EILEEN_SHADOW_ENABLED": "1",
                                      "EILEEN_SHADOW_PREWARM_STOP": "09:10"}, clear=False), \
            mock.patch.object(shadow, "datetime", _FakeDT(_at(9, 6))), \
            mock.patch.object(shadow, "_init_state", side_effect=fake_init), \
            mock.patch.object(shadow, "_alert"):
        shadow.run_eileen_shadow_tick(_mk_engine())
    assert called == ["20261217"]


def test_shadow_init_failure_alerts_once_and_retries(shadow):
    calls = {"n": 0}

    def boom(engine, td):
        calls["n"] += 1
        raise RuntimeError("无 minagg 全天因子")

    alerts = []
    with mock.patch.dict(os.environ, {**PAUSE_ENV, "EILEEN_SHADOW_ENABLED": "1"}, clear=False), \
            mock.patch.object(shadow, "datetime", _FakeDT(_at(9, 33))), \
            mock.patch.object(shadow, "_init_state", side_effect=boom), \
            mock.patch.object(shadow, "_alert", side_effect=lambda t, x: alerts.append(t)):
        shadow.run_eileen_shadow_tick(_mk_engine())
        shadow._STATE["done_all"].clear()          # 模拟下一档再来
        shadow.run_eileen_shadow_tick(_mk_engine())
    assert calls["n"] == 2                          # 每档都重试(重试命中缓存, 便宜)
    assert alerts.count("[eileen-shadow] 初始化失败(今日只告警一次, 之后每档/每5分钟重试)") == 1


def test_shadow_busy_alert_rate_limited(shadow):
    shadow._STATE.update(day="20261217")
    # 先占住运行锁, 制造"上一档未完成"
    assert shadow._RUNNING.acquire(blocking=False)
    alerts = []
    try:
        with mock.patch.dict(os.environ, {**PAUSE_ENV, "EILEEN_SHADOW_ENABLED": "1"}, clear=False), \
                mock.patch.object(shadow, "datetime", _FakeDT(_at(9, 33))), \
                mock.patch.object(shadow, "_alert", side_effect=lambda t, x: alerts.append(t)):
            for _ in range(5):
                shadow.run_eileen_shadow_tick(_mk_engine())
    finally:
        shadow._RUNNING.release()
    assert len(alerts) == 1                         # 10 分钟内只告警一条


def test_shadow_paused_by_file(shadow):
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as d:
        pf = Path(d) / "PAUSE_NEW_FACTOR"
        pf.write_text("早盘异常, 中午关掉\n", encoding="utf-8")
        ran, init, run = _tick(shadow, _at(9, 33), NEW_FACTOR_PAUSE_FILE=str(pf))
        assert ran == []
        init.assert_not_called()
        run.assert_not_called()
        # 恢复: 删除文件后下一档继续(停掉的档不回补)
        pf.unlink()
        ran2, _, run2 = _tick(shadow, _at(9, 48))
        assert ran2 == ["094500"]
        run2.assert_called_once()


# ── _calendar: 盘中 T-0 不在 OSS daily_basic ─────────────────────────


def _cal_keys(days):
    return [f"{y}/{d[:6]}/{d}/{d}_daily_basic_data.parquet"
            for y in ("2025", "2026") for d in days if d.startswith(y)]


def test_calendar_appends_today_when_missing(shadow, tmp_path):
    keys = _cal_keys(["20261214", "20261215", "20261216"])
    fake = mock.MagicMock()
    with mock.patch.object(shadow, "oss2_iter",
                           side_effect=lambda dat, prefix: iter(k for k in keys if k.startswith(prefix))) as it:
        days = shadow._calendar(fake, tmp_path, "20261217")
        assert it.call_count > 0
        n = it.call_count
        days2 = shadow._calendar(fake, tmp_path, "20261217")
        assert it.call_count == n                  # 缓存已含 T, 不再列远端
    assert days == days2
    assert days[-3:] == ["20261215", "20261216", "20261217"]   # T-2 / T-1 / T


def test_calendar_cache_without_today_gets_refreshed(shadow, tmp_path):
    # 旧的永久缓存(不含 T)必须被识别为过期并重列回写
    import pandas as pd

    pd.DataFrame({"day": ["20261215", "20261216"]}).to_parquet(
        tmp_path / "calendar.parquet", index=False)
    keys = _cal_keys(["20261215", "20261216"])
    fake = mock.MagicMock()
    with mock.patch.object(shadow, "oss2_iter",
                           side_effect=lambda dat, prefix: iter(k for k in keys if k.startswith(prefix))) as it:
        days = shadow._calendar(fake, tmp_path, "20261217")
        assert it.call_count > 0
    assert "20261217" in days
    # 重列后缓存被回写, 再读直接命中(不再触碰远端)
    with mock.patch.object(shadow, "oss2_iter",
                           side_effect=lambda dat, prefix: (_ for _ in ()).throw(AssertionError("不应再列远端"))):
        days2 = shadow._calendar(fake, tmp_path, "20261217")
    assert days2 == days


# ── minagg tick: 黑名单 / 481ms 等待 / 开关 / 去重 ───────────────────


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


def test_universe_is_allshare_constituents(shadow):
    import pandas as pd

    comp = pd.DataFrame({"TS": ["20261215"] * 3 + ["20261216"] * 2,
                         "INDEX_CODE": ["000985"] * 4 + ["932000"],
                         "ID_QI": ["000001", "600000", "300750", "688001", "000002"]})
    uni = shadow._universe_df(comp)
    # 最新组合日(20261216)的 000985 成分({688001}), 全截面 —— 不裁剪
    assert uni["code"].tolist() == ["688001"]




def test_universe_falls_back_to_latest_day_with_constituents(shadow):
    import pandas as pd

    comp = pd.DataFrame({"TS": ["20261214", "20261215"],
                         "INDEX_CODE": ["000985", "932000"],
                         "ID_QI": ["000001", "000002"]})
    uni = shadow._universe_df(comp)
    # 最新可得组合日没有 000985 → 回退到上一个有成分的日子
    assert uni["code"].tolist() == ["000001"]


def test_px_series_strips_exchange_suffix(shadow):
    # 2026-12-17 实盘首跑: 引擎 _snapshot_latest_prices 的键是 _states 原生码
    # (带 .XSHG/.XSHE 后缀), 直接 zfill 不剥后缀 → latest_prices 与包内
    # 6 位码价格表撞键, 报 "eileen conflicting price keys"
    import pandas as pd

    px = shadow._px_series({"600000.XSHG": 12.5, "000001.XSHE": 9.9,
                            "300750": 0.0, "688001.SH": 201.0})
    assert sorted(px.index.tolist()) == ["000001", "600000", "688001"]
    assert px["600000"] == 12.5 and px["000001"] == 9.9
    assert shadow._px_series({}) is not None and shadow._px_series(None).empty
    # 兜底路径(T-1 收盘)不受影响: 6 位码原样保留
    assert shadow._px_series({"000002": 1.5}).index.tolist() == ["000002"]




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


class _V2Files:
    """在 output_path/minagg-feature 下铺分钟档文件。TS 按 pod 实测的真实形态
    写入: tz-aware Asia/Shanghai(策略输出即如此, 与 eileen 契约"上海时区时间戳"
    一致; to_datetime(utc=True) 对 tz-aware 输入是正确的恒等归一)。"""

    def __init__(self, tmp_path, td="20261217"):
        import pandas as pd

        self.pd = pd
        self.dir = tmp_path / "minagg-feature"
        self.dir.mkdir(parents=True)
        self.td = td

    def write(self, label, rows):
        f = self.dir / f"{self.td}_{label}.parquet"
        self.pd.DataFrame(rows).to_parquet(f, index=False)
        return f


def test_v2_intraday_concat_all_minutes_strictly_before_clock(shadow, tmp_path):
    import pandas as pd

    eng = _mk_engine()
    eng.output_path = str(tmp_path)
    vf = _V2Files(tmp_path)
    base = {"ID_QI": "000001", "f_x": 1.0, "TS": None}
    # 093100 / 093200 / 094400 三档; 094400 与 093100 同股同刻写两遍 → 去重
    vf.write("093100", [{"ID_QI": "000001", "f_x": 1.0,
                          "TS": pd.Timestamp("2026-12-17 09:31:00", tz="Asia/Shanghai")}])
    vf.write("093200", [{"ID_QI": "000001", "f_x": 2.0,
                          "TS": pd.Timestamp("2026-12-17 09:32:00", tz="Asia/Shanghai")}])
    vf.write("094400", [{"ID_QI": "000001", "f_x": 3.0,
                          "TS": pd.Timestamp("2026-12-17 09:44:00", tz="Asia/Shanghai")}]
             * 2)                                   # 重复行 → drop_duplicates
    vf.write("150000", [{"ID_QI": "000001", "f_x": 9.0,
                          "TS": pd.Timestamp("2026-12-17 15:00:00", tz="Asia/Shanghai")}])   # >= clock 不应入选
    got, err = shadow._v2_intraday_frame(eng, "20261217", "094500", ["TS", "ID_QI", "f_x"], 15)
    assert err is None and got is not None
    df, latest, n_files = got
    assert latest == "094400" and n_files == 3      # 150000 不算候选
    ts = shadow.pd if hasattr(shadow, "pd") else pd
    assert len(df) == 3                              # 0931/0932/0944 各一行
    assert df["TS"].max() < ts.Timestamp("2026-12-17 09:45:00", tz=shadow.TZ)
    assert set(df["f_x"]) == {1.0, 2.0, 3.0}         # 重复行去掉了, 15:00 排除了


def test_v2_intraday_staleness_gate(shadow, tmp_path):
    vf = _V2Files(tmp_path)
    vf.write("103000", [{"ID_QI": "000001", "f_x": 1.0,
                         "TS": __import__("pandas").Timestamp("2026-12-17 10:30:00")}])
    eng = _mk_engine()
    eng.output_path = str(tmp_path)
    got, err = shadow._v2_intraday_frame(eng, "20261217", "145000", ["TS", "ID_QI", "f_x"], 15)
    assert got is None and "滞后" in err             # 10:30 距 14:50 = 260min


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


def test_composition_weights_normalized_to_one(shadow, tmp_path):
    import pandas as pd

    parts = {
        "2026/202612/20261216/20261216_composition.parquet":
            pd.DataFrame({"TS": ["20261216"] * 3,
                          "INDEX_CODE": ["000300.XSHG"] * 3,
                          "ID_QI": ["000001", "600000", "601398"],
                          "weight": [30.0, 30.0, 40.0]}),      # 百分数形态 → 归一到 1
        "2026/202612/20261215/20261215_composition.parquet":
            pd.DataFrame({"TS": ["20261215"] * 2,
                          "INDEX_CODE": ["000985.XSHG"] * 2,
                          "ID_QI": ["000001", "600000"],
                          "weight": [0.5, 0.5]}),
    }

    def fake_iter(bucket, prefix):
        yield from parts

    def fake_read(bucket, key, columns=None):
        return parts[key]

    with mock.patch.object(shadow, "oss2_iter", side_effect=fake_iter), \
            mock.patch.object(shadow, "_read_pq", side_effect=fake_read):
        cp = shadow._load_composition(None, tmp_path, ["20261215", "20261216"], "20261216")
    g = cp.groupby(["TS", "INDEX_CODE"])["weight"].sum()
    assert ((g - 1.0).abs() < 1e-12).all()           # 每指数合计 1
    # T-1 保留全部指数, 历史日只留 000985
    assert set(cp[cp["TS"] == "20261216"]["INDEX_CODE"]) == {"000300"}
    assert set(cp[cp["TS"] == "20261215"]["INDEX_CODE"]) == {"000985"}


def test_norm_code6_strips_exchange_suffix(shadow):
    import pandas as pd

    s = pd.Series(["688090.XSHG", "301611.XSHE", "601126.SH", "300394.SZ", "000001", 600000])
    out = shadow._norm_code6(s).tolist()
    assert out == ["688090", "301611", "601126", "300394", "000001", "600000"]


def test_dashed_day_col_normalizes_compact_ts(shadow):
    import pandas as pd

    s = pd.Series(["20261216", "2026-12-16", "20261216 15:00:00", "2026-12-16 00:00:00"])
    out = shadow._dashed_day_col(s).tolist()
    assert out == ["2026-12-16"] * 4
