"""eileen 影子仓位(2026-12-17 会话版包): 只出仓位, 不推单。

交易员 2026-12-17 包(eileen_dev_position_0845_0900)改为常驻会话服务:
DailyEileen 自带 08:45 清理 / 09:00 盘前准备(自主从 OSS 拉 317 天 daily_basic
+ 61 天成分 + T-2/T-1 全天 V1/V2), 平台不再做输入装配。本模块只负责:
启动/守护会话、按档位调 run_slot、喂实时行情上下文(_px_series 剥交易所后缀
—— 2026-12-17 晨 conflicting price keys 的教训)、虚拟账本演进、告警与
产物 OSS 归档。

档位 = 包 INPUT_CONFIG["clocks"]: 093000/094500/103000/130000/133000/145000
(13:00 档数据截至 11:30)。触发延迟缺省: 093000→-900s=09:15(开盘基准档全 T-1
数据, 无任何盘中依赖, 提前出开盘虚拟仓位; 会话包未在 now<09:30 验证过, 盘前
失败每分钟顺延重试到 09:30 为止), 145000→+120s(避开 14:50/14:51 老调仓; v2
窗口 14:50 边界届时已完整), 其余 +120s。
v2 增量由 minagg_stream 驱动进程发布到 EILEEN_LIVE_WINDOWS, 本模块经
PublishedWindows 只读消费(文件名即完整区间确认)。
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

TZ = "Asia/Shanghai"
PRODUCTS = ("000985", "932000")
# 与包 INPUT_CONFIG["clocks"] 一致; 不在模块级导入包(.so 仅 linux x86_64,
# 测试机/CI 无法 import), 改包时钟时同步改这里或用 env 覆盖。
DEFAULT_CLOCKS = "093000,094500,103000,130000,133000,145000"
_CLOCK_DEFAULT_DELAY = {"093000": -900.0, "145000": 120.0}

# 北交所代码段(43/83/87/92): mkt_limit 自 2026-12-21 起含 XBEI 行, 引擎
# _format_code 不识别 XBEI 兜底拼成 .XSHG → 包 account_snapshot 抛
# "eileen exchange mismatch '920000.XSHG'"(2026-12-21 09:27 开盘档实锤,
# 当日 360 行 BSE 涨跌停)。北交所不在 000985/932000 宇宙内, 滤除。
_BSE_PREFIXES = ("43", "83", "87", "92")


def _filter_a_share(d: Dict) -> Dict:
    """dict 键为股票代码(带或不带交易所后缀均可), 剔除北交所段。"""
    return {c: v for c, v in d.items()
            if str(c).split(".")[0][:2] not in _BSE_PREFIXES}

_STATE: Dict = {"day": None}
_RUNNING = threading.Lock()


def _env(name, default=""):
    return os.environ.get(name, default)


def _env_float(name, default):
    try:
        return float(_env(name, default))
    except (TypeError, ValueError):
        return default


def _alert(title: str, text: str) -> None:
    try:
        from ..utils.notify import feishu_alert
        feishu_alert(title, text)
    except Exception:
        logger.debug("[eileen-shadow] feishu alert failed", exc_info=True)


def _px_series(px_map: dict) -> "pd.Series":
    """引擎实时快照价 → 6 位码 Series。

    _snapshot_latest_prices 的键是引擎 _states 原生码(带 .XSHG/.XSHE 后缀),
    必须像老链路那样 split(".")[0] 归一(参照 native_engine 同名消费处),
    否则 latest_prices 后缀码与包内 6 位码在包内价格表撞键 →
    "eileen conflicting price keys"。2026-12-17 实盘首跑踩中;
    夜间模拟无行情走 T-1 收盘兜底(干净 6 位码), 未暴露。"""
    return pd.Series({str(c).split(".")[0].zfill(6): float(v)
                      for c, v in (px_map or {}).items() if v and float(v) > 0})


class _Account:
    """影子虚拟账户: 只按包返回的 target/buy/sell_volume 演进, 禁止按权重换算。"""

    def __init__(self, account_id: str, cash: float):
        from .interface import PortfolioContext  # noqa: F401 (契约标注)

        self.id = account_id
        self.cash = float(cash)
        self.vol = pd.Series(dtype="float64")
        self.avail = pd.Series(dtype="float64")
        self.last = pd.Series(dtype="float64")
        self.total = float(cash)

    def context(self, day: str, clock: str, px: pd.Series, limits: Dict):
        from .interface import PortfolioContext

        codes = self.vol.index.tolist()
        if codes:
            price = px.reindex(codes).fillna(self.last.reindex(codes)).fillna(0.0)
            mv = float((self.vol.reindex(codes).astype(float) * price).sum())
            pos = pd.DataFrame({"code": codes,
                                "current_volume": self.vol.reindex(codes).astype("int64").to_numpy(),
                                "available_volume": self.avail.reindex(codes).fillna(0).astype("int64").to_numpy()})
        else:
            mv, pos = 0.0, pd.DataFrame({"code": pd.Series(dtype="str"), "current_volume": pd.Series(dtype="int64"),
                                         "available_volume": pd.Series(dtype="int64")})
        self.total = self.cash + mv
        account = pd.DataFrame([{"total_asset": self.total, "available_cash": self.cash, "market_value": mv}])
        meta = {"date": day, "end_time": clock, "positions_usable": True, "positions_stale": False,
                "latest_prices": {c: float(v) for c, v in px.items()}, "limit_prices": dict(limits)}
        return PortfolioContext(account_id=self.id, broker="virtual", positions=pos, account=account, meta=meta)

    def apply_targets(self, targets: pd.DataFrame, px: pd.Series,
                      audit: Optional[dict] = None) -> Dict:
        t = targets.copy()
        t["code"] = t["code"].astype(str).str.zfill(6)
        for c in ("target_volume", "buy_volume", "sell_volume"):
            if c not in t.columns:
                raise RuntimeError(f"eileen 目标表缺 {c} 列(需要 2026-12-16+ 新版包)")
        price = t["code"].map(px).fillna(0.0).to_numpy(dtype="float64")
        buy = t["buy_volume"].to_numpy(dtype="float64")
        sell = t["sell_volume"].to_numpy(dtype="float64")
        buy_amount = float((buy * price).sum())
        sell_amount = float((sell * price).sum())
        fees = float(audit["fees"]) if isinstance(audit, dict) and audit.get("fees") \
            else (buy_amount + sell_amount) * 0.0005
        old = self.vol.reindex(t["code"]).fillna(0.0)
        new_vol = (old + buy - sell).clip(lower=0.0)
        new_vol.index = t["code"]
        # A 股 T+1: 今日买入不可卖 → 可用 = min(新持仓, 原持仓)
        avail = pd.concat([new_vol, old], axis=1).min(axis=1)
        self.vol = new_vol[new_vol > 0]
        self.avail = avail[self.vol.index].fillna(0.0)
        self.last = pd.Series(price, index=t["code"].values).reindex(self.vol.index).fillna(self.last)
        self.cash += sell_amount - buy_amount - fees
        return dict(buy_amount=buy_amount, sell_amount=sell_amount, fees=fees,
                    n_positions=int(len(self.vol)), cash=self.cash)


def _upload_shadow_oss(out_clock_dir: Path, td: str, clock: str) -> None:
    """影子产物上传 OSS: eileen-shadow/{y}/{ym}/{d}/{d}_{clock}/ 双产品仓位 CSV
    + audit.json + shadow_summary.json —— pod 重建不丢, 跨日可回看对比。"""
    try:
        import oss2

        if _env("FACTOR_OSS_UPLOAD_ENABLED", "true").lower() not in {"1", "true", "yes", "y", "on"}:
            logger.info("[eileen-shadow] OSS 上传已禁用(FACTOR_OSS_UPLOAD_ENABLED), 跳过")
            return
        endpoint = os.environ.get("OSS_ENDPOINT", "")
        ak_id = os.environ.get("OSS_ACCESS_KEY_ID", "")
        ak_secret = os.environ.get("OSS_ACCESS_KEY_SECRET", "")
        bucket_name = os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result")
        if not all([endpoint, ak_id, ak_secret]):
            logger.warning("[eileen-shadow] OSS 凭据不全, 跳过上传")
            return
        auth = oss2.Auth(ak_id, ak_secret)
        bucket = oss2.Bucket(auth, endpoint.replace("https://", "").replace("http://", ""), bucket_name)
        for f in sorted(out_clock_dir.iterdir()):
            if f.is_file():
                key = f"eileen-shadow/{td[:4]}/{td[:6]}/{td}/{td}_{clock}/{f.name}"
                bucket.put_object(key, f.read_bytes())
                logger.info("[eileen-shadow] uploaded oss://%s/%s (%dB)", bucket_name, key, f.stat().st_size)
    except Exception as exc:
        logger.error("[eileen-shadow] 影子产物 OSS 上传失败: %s", exc)


# ── 交易日历 / 股票池(轻量 OSS 读, 会话服务自行装配重输入) ───────────

def _dat_bucket():
    import oss2

    auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
    ep = os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", "")
    return oss2.Bucket(auth, ep, os.environ.get("OSS_DATA_BUCKET", "quant-mdl-data"))


def _calendar_for(day: str):
    """≥318 个升序交易日(含 day): 按 OSS daily_basic 日文件逐月倒序列出。

    包要求 calendar_for 仅在确认休市时返回 None、日历服务异常时抛错 ——
    这里按文件存在性给出, 异常向上抛(会话置 failed 并告警)。

    盘前当日 daily_basic 未传(15:30 才有) → 追加当日: 引擎只在交易日运行
    (08:50 供应器), 且与最近数据日间隔 ≤15 天(覆盖最长节假日)才补。
    2026-12-18 生产实锤: 会话版重写丢失此逻辑, 09:00 prepare 秒挂
    "calendar 不足: 含当日=False", 全天档位报废。"""
    need = 318
    days: list = []
    month = pd.Timestamp(f"{day[:4]}-{day[4:6]}-01", tz=TZ)
    for _ in range(24):
        ym = month.strftime("%Y%m")
        keys = [o.key for o in oss2_iter(_dat_bucket(), f"{ym[:4]}/{ym}/")]
        for k in keys:
            name = k.rsplit("/", 1)[-1]
            if name.endswith("_daily_basic_data.parquet") and len(name) == 8 + len("_daily_basic_data.parquet"):
                days.append(name[:8])
        days = sorted(set(days))
        if len([d for d in days if d <= day]) >= need:
            break
        # 回退到上月 1 号(原 -=32天+replace 会隔月跳: 12月→10月, 靠轮数硬凑)
        month = (month - pd.Timedelta(days=1)).replace(day=1)
    days = [d for d in days if d <= day]
    if days and day not in days:
        gap = (pd.Timestamp(day) - pd.Timestamp(days[-1])).days
        if 0 < gap <= 15:
            days.append(day)
    if len(days) < need or day not in days:
        raise RuntimeError(f"calendar 不足: {len(days)} 天(需 {need}), 含当日={day in days}")
    return days[-need:]


def oss2_iter(bucket, prefix):
    import oss2

    return oss2.ObjectIterator(bucket, prefix=prefix, max_keys=1000)


def _universe(td: str) -> Optional[pd.DataFrame]:
    """股票池 = T-1(最新可得日) 000985 成分股全截面(6 位码)。缓存当日。"""
    if _STATE.get("uni_day") == td and _STATE.get("uni") is not None:
        return _STATE["uni"]
    import io

    day_ts = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:]}", tz=TZ)
    for _ in range(10):
        prev = (day_ts - pd.Timedelta(days=1)).strftime("%Y%m%d")
        key = f"{prev[:4]}/{prev[:6]}/{prev}/{prev}_composition.parquet"
        try:
            buf = _dat_bucket().get_object(key).read()
        except Exception:
            day_ts -= pd.Timedelta(days=1)
            continue
        comp = pd.read_parquet(io.BytesIO(buf))
        comp["ID_QI"] = comp["ID_QI"].astype(str).str.split(".").str[0].str.zfill(6)
        q = comp[comp["INDEX_CODE"].astype(str).str[:6] == "000985"]
        members = sorted(q["ID_QI"].unique().tolist())
        if not members:
            break
        uni = pd.DataFrame({"code": members})
        _STATE["uni"], _STATE["uni_day"] = uni, td
        return uni
    return None


def _fallback_close_prices(td: str) -> "pd.Series":
    """实时快照完全为空时的 T-1(最新可得日)收盘价兜底(干净 6 位码, 正 close)。

    8d0a5f0 轮验证即走此路径(测试节点无行情); 会话版重写时一度丢失,
    2026-12-17 夜验踩中包内 require("eileen quotes unavailable") 后补回。
    生产主路径仍是引擎实时快照, 快照非空时本函数不会被调用。缓存当日。"""
    if _STATE.get("pxfb_day") == td and _STATE.get("pxfb") is not None:
        return _STATE["pxfb"]
    import io

    day_ts = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:]}", tz=TZ)
    for _ in range(10):
        prev = (day_ts - pd.Timedelta(days=1)).strftime("%Y%m%d")
        key = f"{prev[:4]}/{prev[:6]}/{prev}/{prev}_daily_basic_data.parquet"
        try:
            buf = _dat_bucket().get_object(key).read()
        except Exception:
            day_ts -= pd.Timedelta(days=1)
            continue
        df = pd.read_parquet(io.BytesIO(buf), columns=["ID_QI", "close"])
        s = pd.Series({str(c).split(".")[0].zfill(6): float(v)
                       for c, v in zip(df["ID_QI"], df["close"])
                       if pd.notna(v) and float(v) > 0})
        if len(s):
            _STATE["pxfb"], _STATE["pxfb_day"] = s, td
            return s
        break
    return pd.Series(dtype="float64")


def _fallback_limits(td: str) -> Dict:
    """引擎涨跌停表为空(测试节点连不上 MySQL mkt_limit)时的 T-1 收盘合成兜底。

    板别: 科创(68)/创业(30) ±20%, 其余 ±10%(ST/新股不可知 —— 影子链不出单,
    只影响成交模拟体感)。引擎格式: {code: (high_limit, low_limit)}。
    2026-12-17 夜验: .so 的 account_snapshot 对 px 与 limits 做联合可用性
    检查, 任一为空都报 "eileen quotes unavailable"。"""
    out: Dict = {}
    for c, p in _fallback_close_prices(td).items():
        f = 0.20 if c[:2] in ("68", "30") else 0.10
        out[c] = (round(p * (1 + f), 2), round(p * (1 - f), 2))
    return out


def _work_dir(engine) -> Path:
    base = _env("EILEEN_SHADOW_WORK_DIR",
                str(Path(str(getattr(engine, "output_path", "/data/factors"))) / "eileen-shadow"))
    return Path(base)


class _V1Adapter:
    """V1 历史源适配: 我们发布的 live-factors/{y}/{ym}/{d}/daily-feature/daily.parquet
    (股票列 code + F_*_150000 后缀宽表, 无 datetime 列) → 包 PlatformOSS.factors
    期望的分片形态。
    包默认前缀 protected-eillen-intraday-strategy 在我们 OSS 不存在(2026-12-17
    会话首验踩中 "missing or duplicate files"); v2 前缀 eileen_min_agg_batch2
    与交易员离线批一致无需适配。daily/composition 直接透传。"""

    def __init__(self, base):
        self.base = base

    def daily(self, day, latest):
        return self.base.daily(day, latest)

    def composition(self, day):
        return self.base.composition(day)

    def factors(self, day, kind, fcols=None):
        if kind != "v1":
            yield from self.base.factors(day, kind)
            return
        if fcols is None:
            from ..inference.eileen import INPUT_CONFIG
            fcols = [c for c in INPUT_CONFIG["v1"] if c.startswith("F_")]
        # 全列读回后自选: 真实宽表股票列叫 code(002050.XSHE 形态; 2026-12-17
        # 会话二验踩中 FieldRef.Name(ID_QI) ArrowInvalid), 旧命名 ID_QI 兼容。
        # code 值带 XSHE/XSHG 后缀无需处理 —— 包 v1_snapshot 自带 normalize_code。
        df = self.base.table(
            self.base.api.OSS_RESULT_BUCKET,
            f"live-factors/{day[:4]}/{day[:6]}/{day}/daily-feature/daily.parquet",
            None)
        idc = "ID_QI" if "ID_QI" in df.columns else "code"
        if idc not in df.columns:
            raise ValueError(f"eileen v1 适配: {day} daily-feature 无 ID_QI/code 股票列")
        df = df[[idc] + [f"{c}_150000" for c in fcols]].rename(
            columns={idc: "ID_QI", **{f"{c}_150000": c for c in fcols}})
        df["datetime"] = pd.Timestamp(f"{day[:4]}-{day[4:6]}-{day[6:]} 15:00:00")
        yield df


# ── 会话服务(常驻单例) ───────────────────────────────────────────────

def _ensure_service(engine):
    """DailyEileen 单例: 后台线程按 08:45 清理 / 09:00 盘前准备自主推进,
    启动晚于触发点自动补做。返回 (service, windows)。"""
    svc = _STATE.get("service")
    if svc is not None:
        return svc, _STATE["windows"]
    work = _work_dir(engine)
    work.mkdir(parents=True, exist_ok=True)
    live_root = Path(_env("EILEEN_LIVE_WINDOWS", str(work / "live_windows")))
    live_root.mkdir(parents=True, exist_ok=True)

    # 账本重写到影子工作目录(包缺省 ~/.local/state; 双产品共用同一 SQLite)
    pkg_dir = Path(_env("EILEEN_PACKAGE_DIR",
                        str(Path(__file__).resolve().parent / "eileen")))
    shared_ledger = str(work / "ledger" / "turnover.sqlite3")
    (work / "ledger").mkdir(parents=True, exist_ok=True)
    for prod in PRODUCTS:
        f = pkg_dir / f"optimizer_{prod}.json"
        conf = json.loads(f.read_bytes())
        if conf.get("ledger_path") != shared_ledger:
            conf["ledger_path"] = shared_ledger
            tmp = f.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(conf, indent=2))
            os.replace(tmp, f)

    from ..inference.examples.eileen_session import DailyEileen, PlatformOSS, PublishedWindows

    svc = DailyEileen(output_dir=str(work / "products"), calendar_for=_calendar_for,
                      owned_window_root=live_root, source=_V1Adapter(PlatformOSS()))
    svc.start()
    _STATE["service"] = svc
    _STATE["windows"] = PublishedWindows(live_root)
    _STATE.setdefault("retry_at", 0.0)
    logger.info("[eileen-shadow] 会话服务已启动(08:45 清理 / 09:00 盘前准备自主推进)")
    return svc, _STATE["windows"]


def _clock_delay(clock: str) -> float:
    v = _env(f"EILEEN_SHADOW_DELAY_{clock}", "").strip()
    if v:
        return _env_float(f"EILEEN_SHADOW_DELAY_{clock}", 120)
    return _CLOCK_DEFAULT_DELAY.get(clock, 120.0)


def run_eileen_shadow_tick(engine) -> None:
    """每分钟被调度 tick: 启动会话 + 找"已到触发时刻且未完成"的档执行。"""
    if _env("EILEEN_SHADOW_ENABLED", "").lower() not in {"1", "true", "yes", "y", "on"}:
        return
    clocks = sorted(c.strip() for c in _env("EILEEN_SHADOW_CLOCKS", DEFAULT_CLOCKS).split(",") if c.strip())
    if not clocks:
        return
    now = datetime.now()
    td = getattr(engine, "trading_day", "") or now.strftime("%Y%m%d")

    if _STATE.get("day") != td:
        _STATE.update({"day": td, "done_all": set(), "accts": {},
                       "uni": None, "uni_day": None})
        _STATE.setdefault("service", None)  # 会话服务跨日保留(自管换日清理)

    try:
        svc, windows = _ensure_service(engine)
    except Exception as exc:
        _alert("[eileen-shadow] 会话服务启动失败",
               f"{td}: {type(exc).__name__}: {str(exc)[:200]}")
        logger.error("[eileen-shadow] 服务启动失败: %s", exc, exc_info=True)
        return

    from datetime import timedelta

    label = None
    for c in clocks:
        hh, mm = int(c[:2]), int(c[2:4])
        fire_at = now.replace(hour=hh, minute=mm, second=0, microsecond=0) + timedelta(seconds=_clock_delay(c))
        if now < fire_at:
            break
        if c in _STATE.get("done_all", set()):
            continue
        label = c
        break

    if label is None:
        _maybe_retry(svc, td)
        return
    from ..live_engine.pause_switch import new_factor_paused
    paused, _why = new_factor_paused("eileen_shadow")
    if paused:
        _STATE.setdefault("done_all", set()).add(label)
        return

    if not _RUNNING.acquire(blocking=False):
        if time.time() - _STATE.get("busy_alert_at", 0.0) > 600:
            _STATE["busy_alert_at"] = time.time()
            _alert("[eileen-shadow] 档位延迟", f"{td} {label}: 上一档仍在推理")
        return
    try:
        status_day, phase = svc.status
        if (status_day, phase) != (td, "ready"):
            # 不标记 done: preparing 中就等下一分钟 tick 重试(准备偶发超时不应
            # 永久跳档); failed 会由 _maybe_retry 每 5 分钟重试。告警 10 分钟限频。
            if time.time() - _STATE.get("not_ready_alert_at", 0.0) > 600:
                _STATE["not_ready_alert_at"] = time.time()
                _alert("[eileen-shadow] 会话未就绪",
                       f"{td} {label}: status=({status_day},{phase}) —— 档位顺延等准备完成")
            return
        uni = _universe(td)
        if uni is None or uni.empty:
            _alert("[eileen-shadow] 股票池为空", f"{td}: T-1 000985 成分读取失败")
            _STATE.setdefault("done_all", set()).add(label)
            return
        px = _px_series(engine._snapshot_latest_prices() or {})
        if len(px):
            px_src = "实时快照"
        else:
            px = _fallback_close_prices(td)
            px_src = "T-1收盘兜底" if len(px) else "空(无行情)"
        limits = getattr(engine, "_daily_limit_prices", None) or {}
        if not limits:
            limits = _fallback_limits(td)
        limits = _filter_a_share(limits)
        accts = _STATE.setdefault("accts", {})
        for p in PRODUCTS:
            accts.setdefault(p, _Account(f"eileen-shadow-{p}",
                                         _env_float(f"EILEEN_SHADOW_CASH_{p}", 2e7 if p == "000985" else 1e7)))
        contexts = {p: accts[p].context(td, label, px, limits) for p in PRODUCTS}

        t0 = time.time()
        tables = svc.run_slot(label, uni, contexts,
                              read_v1=windows.read_v1, read_v2=windows.read_v2)
        seconds = round(time.time() - t0, 1)
        _STATE.setdefault("done_all", set()).add(label)

        def _audit_line(a: dict) -> str:
            keys = ("plan_id", "total_planned", "released", "post_cash", "cash_ratio",
                    "risk_breach", "max_risk_excess", "solver_warning", "lp_failed")
            return " ".join(f"{k}={a.get(k)}" for k in keys if a.get(k) is not None)

        lines = [f"{td} {label} 用时{seconds}s 池{len(uni)} 有价{len(px)}({px_src})"]
        summary_accts = {}
        for p in PRODUCTS:
            tb = tables[p]
            audit = dict(tb.attrs.get("audit") or {})
            fill = accts[p].apply_targets(tb, px, audit)
            pos = tb["position"].astype(float)
            lines.append(
                f"{p}: {len(tb)}行 非零{int((pos > 0).sum())} 权重和{pos.sum():.4f} 最大{pos.max():.4f} "
                f"买{fill['buy_amount']:.0f} 卖{fill['sell_amount']:.0f} 费{fill['fees']:.0f} "
                f"总资产{accts[p].total:.0f} 持{fill['n_positions']}只 现金{fill['cash']:.0f} | {_audit_line(audit)}")
            summary_accts[p] = {"total": round(accts[p].total, 2), "cash": round(accts[p].cash, 2),
                                "n_positions": int(len(accts[p].vol)),
                                "buy_amount": fill["buy_amount"], "sell_amount": fill["sell_amount"],
                                "fees": fill["fees"], "audit": audit}
            if audit.get("risk_breach") or audit.get("lp_failed") or audit.get("solver_warning"):
                logger.warning("[eileen-shadow] %s %s %s audit 异常: %s", td, label, p,
                               json.dumps(audit, ensure_ascii=False, default=str)[:800])
        out_clock_dir = _work_dir(engine) / "products" / f"{td}_{label}"
        out_clock_dir.mkdir(parents=True, exist_ok=True)
        (out_clock_dir / "shadow_summary.json").write_text(
            json.dumps({"clock": label, "seconds": seconds, "universe": len(uni),
                        "prices": len(px), "price_src": px_src, "limits": len(limits),
                        "accounts": summary_accts},
                       ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        _alert("[eileen-shadow] " + td + " " + label, "\n".join(lines))
        _upload_shadow_oss(out_clock_dir, td, label)
    except Exception as exc:
        # 开盘基准档(全 T-1)提前到 09:15 触发: 会话包从未在 now<09:30 下验证过,
        # 盘前失败不永久跳档 —— 每分钟顺延重试, 09:30 起恢复原语义(失败标 done)。
        now_x = datetime.now()
        if label == "093000" and now_x < now_x.replace(hour=9, minute=30, second=0, microsecond=0):
            logger.error("[eileen-shadow] %s %s 盘前失败(顺延重试): %s", td, label, exc, exc_info=True)
            if time.time() - _STATE.get("preopen_fail_alert_at", 0.0) > 600:
                _STATE["preopen_fail_alert_at"] = time.time()
                _alert("[eileen-shadow] 开盘档盘前失败(顺延重试)",
                       f"{td} {label}: {type(exc).__name__}: {str(exc)[:200]} —— 09:30 前每分钟重试")
            return
        _STATE.setdefault("done_all", set()).add(label)
        logger.error("[eileen-shadow] %s %s 失败: %s", td, label, exc, exc_info=True)
        _alert("[eileen-shadow] 档位失败", f"{td} {label}: {type(exc).__name__}: {str(exc)[:200]}")
    finally:
        _RUNNING.release()


def _maybe_retry(svc, td: str) -> None:
    """会话 failed 时每 5 分钟重试一次 advance(retry=True)(包契约)。"""
    if svc.status != (td, "failed"):
        return
    if time.time() - _STATE.get("retry_at", 0.0) < 300:
        return
    _STATE["retry_at"] = time.time()
    try:
        svc.advance(retry=True)
        logger.info("[eileen-shadow] 会话重试 advance(retry=True) 已发起")
    except Exception:
        logger.warning("[eileen-shadow] 会话重试失败", exc_info=True)
