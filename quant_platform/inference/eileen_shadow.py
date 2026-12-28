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

执行风控(2026-12-22 补齐, 影子层之后要进实盘):
  宇宙侧: ST/退市过滤(与 native_engine._filter_st_codes 同规则, 引擎
  _st_code6_set 同源) + 宇宙∩流式池(无数据流的票不可买 —— 2026-12-22
  688311 买成无价持仓、account_snapshot require 死档的根因);
  持仓侧: 有实时行情时, 无报价的持仓用 T-1 收盘冻结估值(停牌只估值不交易);
  订单侧: 涨停不买(仅未持有, 老链路 interface.positions_to_orders 同规则)/
  跌停不卖(EILEEN_SHADOW_SELL_GUARD, 老链路没有, 缺省开)/停牌双拦;
  过闸腿落 dryrun_orders_{product}.csv, 被拦腿落 blocked_legs_{product}.csv。
  影子链结构性不出单: EILEEN_SHADOW_DRY_RUN 缺省 1, 实盘接线时必须显式
  置 0 才允许推单。
  EILEEN_SHADOW_REAL_HOLDINGS=1: 两产品账本从实盘真实持仓+可用资金初始化
  (全指 order-gateway /v1/positions+balance, 中证2000 yinhe 适配器, 全只读)。
"""
from __future__ import annotations

from copy import deepcopy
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


def _flag(name: str, default: str = "") -> bool:
    return _env(name, default).lower() in {"1", "true", "yes", "y", "on"}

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
        self.cap = pd.Series(dtype="float64")   # 券商可用约束(真实初始化, 冻结/锁定股)
        self.total = float(cash)
        self.real = False

    @classmethod
    def from_real(cls, account_id: str, ctx) -> "_Account":
        """从真实账户快照初始化(PortfolioContext 标准列, 全指/中证2000 两种
        positions 命名都兼容: current_volume|qty, available_volume|available_qty)。

        余额不可用(空/为零)直接 raise —— 调用方让档位顺延重试, 绝不拿空账户
        当真实账本。"""
        pos = ctx.positions
        if getattr(ctx, "meta", {}).get("positions_stale") is True:
            raise ValueError("eileen stale or mismatched account snapshot")
        a = cls(account_id, 0.0)
        if pos is not None and not pos.empty:
            codes = pos["code"].astype(str).str.split(".").str[0].str.zfill(6)
            vc = "current_volume" if "current_volume" in pos.columns else "qty"
            ac = "available_volume" if "available_volume" in pos.columns else "available_qty"
            vol = pd.to_numeric(pos.get(vc, 0), errors="coerce").fillna(0.0)
            av = pd.to_numeric(pos.get(ac, vol), errors="coerce")
            last = pd.to_numeric(pos.get("last_price", pd.Series(index=pos.index, dtype=float)), errors="coerce")
            a.vol = pd.Series(vol.to_numpy(), index=codes)
            a.cap = pd.Series(np.minimum(av.fillna(vol), vol).to_numpy(), index=codes)
            a.last = pd.Series(last.fillna(0.0).to_numpy(), index=codes)
            a.vol = a.vol[a.vol > 0]
            a.cap = a.cap.reindex(a.vol.index).fillna(0.0)
            a.avail = a.cap.copy()
            a.last = a.last.reindex(a.vol.index).fillna(0.0)
        try:
            cash = float(ctx.account["available_cash"].iloc[0])
            total = float(ctx.account["total_asset"].iloc[0])
        except Exception:
            cash, total = 0.0, float("nan")
        if not (cash > 0) or not (total > 0):
            raise RuntimeError(f"{account_id} 真实账户余额不可用(available_cash={cash}, total_asset={total})")
        a.cash, a.total, a.real = cash, total, True
        return a

    def context(self, day: str, clock: str, px: pd.Series, limits: Dict):
        from .interface import PortfolioContext

        codes = self.vol.index.tolist()
        if codes:
            price = px.reindex(codes)
            missing = price.isna()
            if missing.any():
                # A prior holding mark must never become a tradable quote.
                price = price.where(~missing, self.last.reindex(codes))
                logger.warning("[eileen-shadow] MARK_ONLY %s %s %s %s", day, clock, self.id,
                               price.index[missing].tolist())
            if not (np.isfinite(price) & price.gt(0)).all():
                raise ValueError("eileen unpriced holding")
            mv = float((self.vol.reindex(codes).astype(float) * price).sum())
            pos = pd.DataFrame({"code": codes,
                                "current_volume": self.vol.reindex(codes).astype("int64").to_numpy(),
                                "available_volume": self.avail.reindex(codes).fillna(0).astype("int64").to_numpy()})
            if missing.any():
                pos["last_price"] = price.to_numpy()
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
        new_leg = (old + buy - sell).clip(lower=0.0)
        new_leg.index = t["code"]
        # 账本全量保留: 不在本表里的既有持仓(真实初始化带入的宇宙外票)不丢
        vol = dict(self.vol)
        vol.update(new_leg.to_dict())
        # A 股 T+1: 可用 = min(新持仓, 本档前可用) —— 买入永不增加可用;
        # 本档前可用从初始化(真实账户=券商可用 cap)起只减不增, 当日任何档位买入
        # (含期初不持有的新票)都不会漏进可用。2026-12-24 实锤旧实现两缺陷:
        # ① basis 用"本档前持仓", 09:30 买的票 10:30 档即变可用(跨档泄漏);
        # ② 当日新买票不在 cap 表 → reindex NaN 被 min(axis=1) 跳过, 兜底失效
        # (603167 全天违规卖出 7 笔 14.2 万, 详见 scripts/rc6/feedback-20261224.md)。
        basis = self.avail.reindex(t["code"]).fillna(0.0)
        avail_leg = (basis - sell).clip(lower=0.0)   # 买入不增可用, 卖出递减
        av = dict(self.avail)
        av.update(avail_leg.to_dict())
        self.vol = pd.Series(vol, dtype="float64")
        self.vol = self.vol[self.vol > 0]
        self.avail = pd.Series(av, dtype="float64").reindex(self.vol.index).fillna(0.0)
        last_leg = pd.Series(price, index=t["code"].values)
        self.last = self.last.reindex(self.vol.index)
        self.last.update(last_leg[np.isfinite(last_leg) & (last_leg > 0)])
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


def _st_code6_set(td: str, engine=None) -> set:
    """ST/退市 6 位码集合, 判定与老链路逐字一致(SEC_SHORT_NAME 大写含
    "ST" 或含 "退" —— native_engine._filter_st_codes / trading_universe 同规则)。

    优先用引擎当日已构建的 _st_code6_set(同源零成本); 引擎没有时从 OSS
    T-1 daily_basic 现算兜底; 再不可得返回空集(不过滤)并 WARNING —— 与
    老链路 daily_basic 缺失时的行为一致(fail-open, 不杀档)。缓存当日。"""
    st = getattr(engine, "_st_code6_set", None)
    if st:
        return {str(c).split(".")[0].zfill(6) for c in st}
    if _STATE.get("st_day") == td and _STATE.get("st_set") is not None:
        return _STATE["st_set"]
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
        try:
            df = pd.read_parquet(io.BytesIO(buf), columns=["ID_QI", "SEC_SHORT_NAME"])
        except Exception:
            df = pd.read_parquet(io.BytesIO(buf))
            if "SEC_SHORT_NAME" not in df.columns:
                logger.warning("[eileen-shadow] daily_basic 无 SEC_SHORT_NAME 列, ST 过滤跳过")
                _STATE["st_set"], _STATE["st_day"] = set(), td
                return set()
        names = df["SEC_SHORT_NAME"].astype(str).str.upper()
        mask = names.str.contains("ST", na=False) | names.str.contains("退", na=False)
        st = set(df.loc[mask, "ID_QI"].astype(str).str.split(".").str[0].str.zfill(6))
        _STATE["st_set"], _STATE["st_day"] = st, td
        return st
    logger.warning("[eileen-shadow] 10 天内找不到 daily_basic, ST 过滤跳过")
    return set()


def _universe(td: str, engine=None) -> Optional[pd.DataFrame]:
    """股票池 = T-1(最新可得日) 000985 成分股全截面(6 位码), 剔 ST/退市与
    无流式数据的票。成分成员缓存当日; 过滤每次现算(流式池文件盘中才落盘)。"""
    if _STATE.get("uni_day") == td and _STATE.get("uni") is not None:
        members = _STATE["uni"]
    else:
        import io

        day_ts = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:]}", tz=TZ)
        members = []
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
            break
        if not members:
            return None
        _STATE["uni"], _STATE["uni_day"] = members, td
    out = members
    st = _st_code6_set(td, engine)
    if st:
        n0 = len(out)
        out = [c for c in out if c not in st]
        logger.info("[eileen-shadow] ST/退市过滤: %d -> %d (剔 %d)", n0, len(out), n0 - len(out))
    # 宇宙∩流式池: 无三通道数据的票(停牌/未覆盖)不可买 —— 买进即次日无价
    # 持仓, account_snapshot require("eileen unpriced holding") 死档
    # (2026-12-22 688311 实锤)。池文件缺失(驱动未起/独立测试环境)跳过,
    # 由 px T-1 冻结估值兜底防御。
    pool_json = Path(_env("MINAGG_STREAM_ROOT", "/data/quant/minagg-stream")) / td / "universe.json"
    if pool_json.is_file():
        try:
            sp = {str(c).split(".")[0].zfill(6)
                  for c in json.loads(pool_json.read_text())["codes"]}
            n0 = len(out)
            out = [c for c in out if c in sp]
            logger.info("[eileen-shadow] 宇宙∩流式池: %d -> %d (剔 %d 无数据流)",
                        n0, len(out), n0 - len(out))
        except Exception as exc:
            logger.warning("[eileen-shadow] 流式池 %s 读取失败(%s), 跳过池过滤", pool_json, exc)
    elif _STATE.get("pool_miss_day") != td:
        _STATE["pool_miss_day"] = td
        logger.info("[eileen-shadow] 流式池 %s 不存在, 跳过池过滤", pool_json)
    return pd.DataFrame({"code": out})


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


def _execution_gate(tb: pd.DataFrame, px: pd.Series, limits: Dict,
                    cur_vol: pd.Series, frozen: set) -> tuple:
    """影子执行层闸门(老链路语义 + 实盘三态), 只拦腿不做权重重分配。

    涨停不买: 未持有 + 实时价 ≥ 涨停价 → 买单剔除 —— 与老链路
    interface.positions_to_orders / _drop_limit_up_buy_orders 同规则
    (已持有的加仓/卖出不拦)。
    跌停不卖: 实时价 ≤ 跌停价 → 卖单剔除(老链路没有这条, 影子进实盘要有;
    EILEEN_SHADOW_SELL_GUARD=0 关闭)。
    停牌冻结: 无实时报价(frozen, T-1 收盘估值) → 买卖双拦。
    返回 (过闸表, 拦截明细 list[dict]); 被拦腿归零, target 回落当前持仓。"""
    t = tb.copy()
    t["code"] = t["code"].astype(str).str.zfill(6)
    code = t["code"]
    price = code.map(px).to_numpy(dtype="float64")
    buy = t["buy_volume"].to_numpy(dtype="float64")
    sell = t["sell_volume"].to_numpy(dtype="float64")
    held = code.isin(set(cur_vol.index)).to_numpy()
    hi = code.map(lambda c: (limits.get(c) or (0.0, 0.0))[0]).to_numpy(dtype="float64")
    lo = code.map(lambda c: (limits.get(c) or (0.0, 0.0))[1]).to_numpy(dtype="float64")
    fz = code.isin(frozen).to_numpy()
    reason = np.full(len(t), "", dtype=object)
    m = (buy > 0) & (~held) & (hi > 0) & (price >= hi - 1e-6)
    reason[m] = "LIMIT_UP_NO_BUY"
    m = (sell > 0) & fz & (reason == "")
    reason[m] = "SUSPENDED_NO_SELL"
    if _flag("EILEEN_SHADOW_SELL_GUARD", "1"):
        m = (sell > 0) & (lo > 0) & (price <= lo + 1e-6) & (reason == "")
        reason[m] = "LIMIT_DOWN_NO_SELL"
    m = (buy > 0) & fz & (reason == "")
    reason[m] = "SUSPENDED_NO_BUY"
    blocked = []
    for i in np.nonzero(reason != "")[0]:
        side = "buy" if buy[i] > 0 else "sell"
        blocked.append({"code": str(code.iloc[i]), "side": side,
                        "volume": float(buy[i] if side == "buy" else sell[i]),
                        "price": float(price[i]), "reason": str(reason[i])})
    t.loc[t.index[np.isin(reason, ("LIMIT_UP_NO_BUY", "SUSPENDED_NO_BUY"))], "buy_volume"] = 0.0
    t.loc[t.index[np.isin(reason, ("LIMIT_DOWN_NO_SELL", "SUSPENDED_NO_SELL"))], "sell_volume"] = 0.0
    mblk = np.nonzero(reason != "")[0]
    if len(mblk):
        t.iloc[mblk, t.columns.get_loc("target_volume")] = (
            code.iloc[mblk].map(cur_vol).fillna(0.0).to_numpy())
    return t, blocked


def _write_dryrun(out_dir: Path, p: str, tb: pd.DataFrame, blocked: list,
                  px: pd.Series, suffix: str = "") -> Dict:
    """干跑订单落盘: 过闸腿 = 假如实盘就会下的单; 被拦腿单独成表带原因。

    影子链结构性不出单(本模块无任何 push 路径); EILEEN_SHADOW_DRY_RUN
    缺省 1 是给实盘接线预留的硬闸 —— 接线代码必须显式确认它为 0 才允许推单。"""
    t = tb.copy()
    t["code"] = t["code"].astype(str).str.zfill(6)
    t["price"] = t["code"].map(px)
    rows = []
    for _, r in t.iterrows():
        if r["buy_volume"] and r["buy_volume"] > 0:
            rows.append({"code": r["code"], "side": "buy", "volume": float(r["buy_volume"]),
                         "price": float(r["price"]), "amount": float(r["buy_volume"] * r["price"])})
        if r["sell_volume"] and r["sell_volume"] > 0:
            rows.append({"code": r["code"], "side": "sell", "volume": float(r["sell_volume"]),
                         "price": float(r["price"]), "amount": float(r["sell_volume"] * r["price"])})
    (out_dir / f"dryrun_orders_{p}{suffix}.csv").write_text(
        pd.DataFrame(rows, columns=["code", "side", "volume", "price", "amount"]).to_csv(index=False),
        encoding="utf-8")
    (out_dir / f"blocked_legs_{p}{suffix}.csv").write_text(
        pd.DataFrame(blocked, columns=["code", "side", "volume", "price", "reason"]).to_csv(index=False),
        encoding="utf-8")
    from collections import Counter
    return dict(orders=len(rows), blocked=dict(Counter(b["reason"] for b in blocked)))


def _auction_revise(engine, td: str) -> bool:
    """9:27 对开盘档订单补涨停复核(对齐老链路 auction_fetch 时序, 错峰 1 分钟)。

    老链路: 9:25 竞价撮合 → 9:26 auction_fetch 用竞价价标记"未持有一字
    涨停"并剔除(全指还做权重重分配), 9:30 推单前幂等兜底 —— 涨停判定从
    不发生在竞价前。影子层 09:15 开盘档全 T-1 价无闸(设计如此), 但其
    dryrun_orders 不是实盘口径; 本函数在竞价价可得后(9:27 起, 与老链路
    9:26 错开避免同刻取价)用引擎同一取价方法
    (_snapshot_target_prices_from_external, 与老链路同源)对 093000 档订单
    复跑 _execution_gate, 产出 *_auction.csv = 实盘 9:30 会推的开盘单口径。
    拿不到价的票不拦(老链路同款: 调仓优先, 只告警缺失)。账本不动(虚拟
    仓位模拟照旧, 09:47 档自然再平衡; 老链路 targets 层的重分配不复刻,
    订单级闸与 _drop_limit_up_buy_orders 同口径)。

    返回 True = 已复核(或无开盘档产物), False = 竞价价未就绪待下分钟重试。"""
    tables = _STATE.get("open_tables")
    held = _STATE.get("open_held")
    if not tables or not held:
        return True
    codes = set()
    for p in PRODUCTS:
        if p in tables:
            codes |= {str(c).split(".")[0].zfill(6) for c in tables[p]["code"].astype(str)}
    getpx = getattr(engine, "_snapshot_target_prices_from_external", None)
    px_map = getpx(codes) if callable(getpx) else None
    if not px_map:
        px_map = engine._snapshot_latest_prices() or {}
    if not px_map:
        logger.info("[eileen-shadow] 竞价复核: 竞价价未就绪(%d 只), 下一分钟重试", len(codes))
        return False
    px = _px_series(px_map)
    limits = getattr(engine, "_daily_limit_prices", None) or {}
    if not limits:
        limits = _fallback_limits(td)
    limits = _filter_a_share(limits)
    out_dir = _work_dir(engine) / "products" / f"{td}_093000"
    out_dir.mkdir(parents=True, exist_ok=True)
    lines = [f"{td} 竞价复核(老链路 9:26 同款): 竞价价 {len(px)}/{len(codes)} 只"]
    for p in PRODUCTS:
        if p not in tables:
            continue
        tb2, blocked = _execution_gate(tables[p], px, limits, held.get(p, pd.Series(dtype="float64")), set())
        gate = _write_dryrun(out_dir, p, tb2, blocked, px, suffix="_auction")
        lines.append(f"{p}: 订单{gate['orders']}笔 拦{sum(gate['blocked'].values())}腿{gate['blocked']}")
    logger.info("[eileen-shadow] %s", "; ".join(lines))
    _alert("[eileen-shadow] " + td + " 开盘单竞价复核", "\n".join(lines))
    return True


def _init_real_accounts(engine, td: str, label: str, accts: Dict) -> None:
    """两个产品账本从实盘真实持仓初始化(EILEEN_SHADOW_REAL_HOLDINGS=1)。

    全指(000985): order-gateway /v1/positions + /v1/balance(与老链路同一条
    只读通道); 中证2000(932000): 产品注册表 932000 基准规格的 yinhe 适配器
    (ACCOUNT_MISMATCH 等接线错误硬中止, 不回退虚拟)。持仓/可用/资金落盘留痕。
    失败 raise: 093000 盘前每分钟顺延重试, 09:30 后标 done 告警。"""
    fetched = {}
    try:
        from ..broker.order_context import get_portfolio_context

        ctx = get_portfolio_context(td, label)
        if not ctx.meta.get("positions_usable"):
            raise RuntimeError("gateway 持仓不可用(positions_usable=False)")
        fetched["000985"] = ctx
    except Exception as exc:
        raise RuntimeError(f"全指真实持仓获取失败: {type(exc).__name__}: {exc}") from exc
    try:
        from .index_product import YinHeBrokerAdapter
        from .product_registry import load_products_from_env

        spec = next((s for s in load_products_from_env().values()
                     if s.benchmark_code == "932000"), None)
        if spec is None:
            raise RuntimeError("产品注册表无 932000 基准产品(csi2000)")
        fetched["932000"] = YinHeBrokerAdapter(spec).get_positions(td)
    except Exception as exc:
        raise RuntimeError(f"中证2000真实持仓获取失败: {type(exc).__name__}: {exc}") from exc
    out_dir = _work_dir(engine) / "products" / f"{td}_real_init"
    out_dir.mkdir(parents=True, exist_ok=True)
    for p, ctx in fetched.items():
        acct = _Account.from_real(f"eileen-shadow-{p}", ctx)
        accts[p] = acct
        (out_dir / f"real_holdings_{p}.csv").write_text(ctx.positions.to_csv(index=False), encoding="utf-8")
        (out_dir / f"real_account_{p}.json").write_text(
            json.dumps({"cash": acct.cash, "total": acct.total,
                        "n_positions": int(len(acct.vol))},
                       ensure_ascii=False, indent=1), encoding="utf-8")
        logger.info("[eileen-shadow] %s 真实持仓初始化: %d 只, 可用资金 %.0f, 总资产 %.0f",
                    p, len(acct.vol), acct.cash, acct.total)
    _STATE["real_init_day"] = td
    _alert("[eileen-shadow] 真实持仓初始化",
           "\n".join(f"{p}: 持{len(accts[p].vol)}只 现金{accts[p].cash:.0f} 总{accts[p].total:.0f}"
                     for p in fetched))


def _work_dir(engine) -> Path:
    base = _env("EILEEN_SHADOW_WORK_DIR",
                str(Path(str(getattr(engine, "output_path", "/data/factors"))) / "eileen-shadow"))
    return Path(base)


class _V1Adapter:
    """V1/V2 历史源适配。
    v1: 我们发布的 live-factors/{y}/{ym}/{d}/daily-feature/daily.parquet
    (股票列 code + F_*_150000 后缀宽表, 无 datetime 列) → 包 PlatformOSS.factors
    期望的分片形态。
    包默认前缀 protected-eillen-intraday-strategy 在我们 OSS 不存在(2026-12-17
    会话首验踩中 "missing or duplicate files")。daily/composition 直接透传。

    v2 三级源, 实盘优先、历史兜底(2026-12-27 周一开盘档预热失败根治):
      ① 本地实盘窗口   {live_windows}/{day}/v2/*.parquet —— minagg_stream 当天
         自产(数据盘存活时最快, 且零外部依赖)
      ② OSS 实盘前缀   eileen_min_agg_live/{y}/{ym}/{d}/{day}_*.parquet —— 引擎
         minagg_live_upload 调度自传(08:52 传 T-1 / 15:25 传当天), pod 缩容后
         仍可读(跨节点/跨日持久层)
      ③ OSS 历史批     eileen_min_agg_batch2/ —— 交易员离线批(18:4x 落地)
      每级校验"非空且含 15:00 收盘行"(包契约, eileen_session.prior_frames 硬检),
      不满足自动降级; 三级全空抛错(含各级探测结果, 不再只报批前缀)。"""

    LIVE_V2_PREFIX = "eileen_min_agg_live"

    def __init__(self, base, windows_root=None):
        self.base = base
        self.win = Path(windows_root) if windows_root else None

    def daily(self, day, latest):
        return self.base.daily(day, latest)

    def composition(self, day):
        return self.base.composition(day)

    # ── v2 校验/装载 ────────────────────────────────────────────────
    @staticmethod
    def _v2_ok(v2, day) -> bool:
        """包契约: 非空、有 ID_QI/TS、含 15:00 收盘行(时区无关比较)。"""
        if v2 is None or v2.empty or "TS" not in v2.columns or "ID_QI" not in v2.columns:
            return False
        ts = pd.to_datetime(v2["TS"])
        if ts.dt.tz is not None:
            ts = ts.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
        close = pd.to_datetime(f"{day} 15:00:00")
        return bool(ts.eq(close).any())

    def _local_v2(self, day):
        d = self.win / str(day) / "v2"
        files = sorted(d.glob("*.parquet")) if d.is_dir() else []
        if not files:
            return None
        v2 = pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)
        return v2.drop_duplicates(subset=["ID_QI", "TS"], keep="last")

    def _oss_live_v2(self, day):
        api = self.base.api
        bucket = api.OSS_RESULT_BUCKET
        prefix = f"{self.LIVE_V2_PREFIX}/{day[:4]}/{day[:6]}/{day}/"
        keys = sorted(k for k in api.iter_oss_keys(bucket, prefix, use_cache=False)
                      if k.startswith(prefix + day + "_") and k.endswith(".parquet"))
        if not keys:
            return None
        v2 = pd.concat((self.base.table(bucket, k, None) for k in keys),
                       ignore_index=True)
        return v2.drop_duplicates(subset=["ID_QI", "TS"], keep="last")

    def _resolve_v2(self, day):
        """返回 (来源标签, V2 帧); 实盘两级都不可用则交给历史批(③)。"""
        tried = []
        if self.win is not None:
            tried.append(f"local_windows={self.win}/{day}/v2")
            try:
                v2 = self._local_v2(day)
                if self._v2_ok(v2, day):
                    logger.info("[eileen-shadow] %s v2 ← 本地实盘窗口(%d 行)", day, len(v2))
                    return "local_windows", v2
                tried.append("local=空或缺15:00行")
            except Exception as exc:
                tried.append(f"local=读取失败({type(exc).__name__})")
        tried.append(f"live_oss={self.LIVE_V2_PREFIX}")
        try:
            v2 = self._oss_live_v2(day)
            if self._v2_ok(v2, day):
                logger.info("[eileen-shadow] %s v2 ← OSS 实盘前缀(%d 行)", day, len(v2))
                return "live_oss", v2
            tried.append("live_oss=空或缺15:00行")
        except Exception as exc:
            tried.append(f"live_oss=读取失败({type(exc).__name__})")
        logger.warning("[eileen-shadow] %s v2 实盘两级不可用(%s), 回落历史批", day, "; ".join(tried))
        return "history", None

    def factors(self, day, kind, fcols=None):
        if kind == "v2":
            where, v2 = self._resolve_v2(day)
            if where != "history":
                yield v2
                return
            yield from self.base.factors(day, kind)
            return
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
                      owned_window_root=live_root,
                      source=_V1Adapter(PlatformOSS(), windows_root=live_root))
    svc.start()
    _STATE["service"] = svc
    _STATE["windows"] = PublishedWindows(live_root)
    _STATE.setdefault("retry_at", 0.0)
    logger.info("[eileen-shadow] 会话服务已启动(08:45 清理 / 09:00 盘前准备自主推进)")
    return svc, _STATE["windows"]


def upload_live_windows_oss(engine, bucket=None) -> int:
    """实盘 V2 窗口 → OSS eileen_min_agg_live/ 持久化(pod 缩容前的跨日存活层)。

    minagg_stream 只发本地窗口(数据盘); pod 每天缩容、节点可能轮换, 窗口
    不落 OSS 次日就没了 —— 这是 2026-12-25 批缺失导致周一开盘档预热失败的
    根因(交易员离线批 18:4x 也未落地, 两级同时断供)。本函数把 live_windows
    下全部 {day}/v2/*.parquet 幂等上传(已存在跳过), 由 minagg_live_upload_am
    (08:52, 传 T-1, 供 09:15 预热)与 _pm(15:25, 传当天)两个调度调用。
    返回本次实际上传的文件数; bucket 参数仅供测试注入。"""
    live_root = Path(_env("EILEEN_LIVE_WINDOWS",
                          str(_work_dir(engine) / "live_windows")))
    if bucket is None:
        import oss2

        endpoint = os.environ.get("OSS_ENDPOINT", "")
        ak_id = os.environ.get("OSS_ACCESS_KEY_ID", "")
        ak_secret = os.environ.get("OSS_ACCESS_KEY_SECRET", "")
        bucket_name = os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result")
        if not all([endpoint, ak_id, ak_secret]):
            logger.warning("[minagg-live-upload] OSS 凭据不全, 跳过")
            return 0
        bucket = oss2.Bucket(oss2.Auth(ak_id, ak_secret),
                             endpoint.replace("https://", "").replace("http://", ""),
                             bucket_name)
    uploaded = 0
    if not Path(live_root).is_dir():
        logger.warning("[minagg-live-upload] 窗口目录不存在: %s", live_root)
        return 0
    for day_dir in sorted(Path(live_root).glob("*")):
        if not (day_dir.name.isdigit() and len(day_dir.name) == 8):
            continue
        for f in sorted(day_dir.glob("v2/*.parquet")):
            day = day_dir.name
            # 文件名带日期前缀 —— 与 _oss_live_v2 的读取契约
            # (k.startswith(prefix+day+"_")) 严格对齐, 两端命名必须统一。
            key = f"eileen_min_agg_live/{day[:4]}/{day[:6]}/{day}/{day}_{f.name}"
            try:
                if bucket.object_exists(key):
                    continue
                bucket.put_object(key, f.read_bytes())
                uploaded += 1
                logger.info("[minagg-live-upload] %s (%.1fKB)", key, f.stat().st_size / 1024)
            except Exception as exc:
                logger.error("[minagg-live-upload] %s 上传失败: %s", key, exc)
    logger.info("[minagg-live-upload] 完成: %d 个窗口文件", uploaded)
    return uploaded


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
                       "uni": None, "uni_day": None, "pending": {}, "reports": {},
                       "open_tables": None, "open_held": None, "retry_at": 0.0,
                       "no_trade": {}})
        _STATE.setdefault("service", None)  # 会话服务跨日保留(自管换日清理)

    try:
        svc, windows = _ensure_service(engine)
    except Exception as exc:
        _alert("[eileen-shadow] 会话服务启动失败",
               f"{td}: {type(exc).__name__}: {str(exc)[:200]}")
        logger.error("[eileen-shadow] 服务启动失败: %s", exc, exc_info=True)
        return

    # 9:27 对开盘档订单补竞价复核(老链路 auction_fetch 同款时序, 涨停判定
    # 不早于竞价; 27 分与老链路 9:26 错开, 不同刻打同一竞价取价源)。
    # 竞价价未就绪每分钟顺延; EILEEN_SHADOW_AUCTION_REVISE=0 关。
    if (_flag("EILEEN_SHADOW_AUCTION_REVISE", "1")
            and "093000" in _STATE.get("done_all", set())
            and _STATE.get("auction_day") != td):
        now_r = datetime.now()
        if now_r >= now_r.replace(hour=9, minute=27, second=0, microsecond=0):
            if _auction_revise(engine, td):
                _STATE["auction_day"] = td

    if not _RUNNING.acquire(blocking=False):
        if time.time() - _STATE.get("busy_alert_at", 0.0) > 600:
            _STATE["busy_alert_at"] = time.time()
            _alert("[eileen-shadow] 档位延迟", f"{td}: 上一档仍在推理")
        return
    try:
        # Local summaries may be retried independently of subsequent decisions.
        for label in tuple(_STATE.get("reports", {})):
            _publish_shadow_report(td, label)
        _run_due_slot(engine, td, now, clocks, svc, windows)
        if _live_push_enabled():
            _live_push_tick(engine, td)
    finally:
        _RUNNING.release()


def _run_due_slot(engine, td, now, clocks, svc, windows):
    from datetime import timedelta
    from ..live_engine.pause_switch import new_factor_paused

    done = _STATE.setdefault("done_all", set())
    pending = _STATE.setdefault("pending", {})
    reports = _STATE.setdefault("reports", {})
    due = []
    for c in clocks:
        hh, mm = int(c[:2]), int(c[2:4])
        fire_at = now.replace(hour=hh, minute=mm, second=0, microsecond=0) + timedelta(seconds=_clock_delay(c))
        if now >= fire_at and c not in done and c not in reports:
            due.append(c)
    if not due:
        _maybe_retry(svc, td)
        return
    for label in due:
        state = pending.get(label, {})
        # A returned plan may still need its two account updates. Never replace it.
        if "tables" in state:
            break
        opening_expired = (label == "093000" and label in pending and
                           now >= now.replace(hour=9, minute=30, second=0, microsecond=0))
        closed = now >= now.replace(hour=15, minute=0, second=0, microsecond=0)
        if label != due[-1] or opening_expired or (closed and label in pending):
            pending.pop(label, None)
            done.add(label)
            _alert("[eileen-shadow] 档位过期，未交易", f"{td} {label}")
            continue
        break
    else:
        _maybe_retry(svc, td)
        return
    if "tables" not in state:
        if new_factor_paused("eileen_shadow")[0]:
            done.add(label)
            pending.pop(label, None)
            return
        pending[label] = state
        status_day, phase = svc.status
        if (status_day, phase) != (td, "ready"):
            _maybe_retry(svc, td)
            if time.time() - _STATE.get("not_ready_alert_at", 0.0) > 600:
                _STATE["not_ready_alert_at"] = time.time()
                _alert("[eileen-shadow] 会话未就绪",
                       f"{td} {label}: status=({status_day},{phase}) —— 档位顺延等准备完成")
            return
    try:
        if "inputs" not in state:
            accts = _STATE.setdefault("accts", {})
            if _flag("EILEEN_SHADOW_REAL_HOLDINGS") and _STATE.get("real_init_day") != td:
                _init_real_accounts(engine, td, label, accts)   # 失败 raise → 顺延/告警
            for p in PRODUCTS:
                accts.setdefault(p, _Account(f"eileen-shadow-{p}",
                                             _env_float(f"EILEEN_SHADOW_CASH_{p}", 2e7 if p == "000985" else 1e7)))
            # 行情: 实时快照优先; 有实时行情时, 无报价的持仓/宇宙票用 T-1 收盘补价
            # 并标记 frozen(停牌冻结: 只估值不交易 —— 13:02 档 688311 无价持仓死档
            # 的根治)。快照整体为空(盘前/夜间)走 T-1 全量兜底 = 开盘基准档设计语义,
            # 不做涨跌停/停牌判定(昨收=昨停板不代表今开盘)。
            if "snap_px" not in state:
                snap_px = _px_series(engine._snapshot_latest_prices() or {})
                if label != "093000" and snap_px.empty:
                    raise ValueError("eileen quotes unavailable")
                limits = getattr(engine, "_daily_limit_prices", None) or _fallback_limits(td)
                state.update(snap_px=snap_px, limits=deepcopy(_filter_a_share(limits)))
            snap_px, limits = state["snap_px"], state["limits"]
            uni = _universe(td, engine)
            if uni is None or uni.empty:
                _alert("[eileen-shadow] 股票池为空，顺延重试", f"{td} {label}: T-1 000985")
                return
            frozen: set = set()
            if len(snap_px):
                px, px_src = snap_px, "实时快照"
                need = set(uni["code"].astype(str))
                for p in PRODUCTS:
                    need |= {str(c) for c in accts[p].vol.index}
                fb = _fallback_close_prices(td)
                miss = sorted(c for c in need if c not in px.index and fb.get(c, 0) > 0)
                if miss:
                    px = pd.concat([px, fb.reindex(miss)])
                    frozen = set(miss)
                    logger.info("[eileen-shadow] 停牌冻结估值: %d 只用 T-1 收盘(%s…)",
                                len(miss), ",".join(miss[:5]))
            else:
                px = _fallback_close_prices(td)
                px_src = "T-1收盘兜底" if len(px) else "空(无行情)"
            for acct in accts.values():
                frozen.update(c for c in acct.vol.index if c not in px)
            contexts = {p: accts[p].context(td, label, px, limits) for p in PRODUCTS}

            state["inputs"] = uni, contexts, px, px_src, limits, frozen, snap_px
        uni, contexts, px, px_src, limits, frozen, snap_px = state["inputs"]
        if "tables" not in state:
            # A delayed window must not refresh the account, price or universe.
            t0 = time.time()
            state["tables"] = svc.run_slot(label, uni, contexts,
                                           read_v1=windows.read_v1, read_v2=windows.read_v2)
            state["seconds"] = round(time.time() - t0, 1)
        tables = state["tables"]
        original = _STATE["accts"]
        staged, fills = {}, {}
        for p in PRODUCTS:
            tb = tables[p]
            audit = dict(tb.attrs.get("audit") or {})
            blocked = []
            if len(snap_px):
                tb, blocked = _execution_gate(tb, px, limits, original[p].vol, frozen)
            account = staged[p] = deepcopy(original[p])
            fills[p] = tb, blocked, account.apply_targets(tb, px, audit), audit
        # Install both virtual accounts together. From here on only retry I/O.
        balances = {p: (a.total, a.cash, a.real) for p, a in staged.items()}
        reports[label] = (engine, state["seconds"], uni, px, px_src, limits, frozen, balances, fills)
        _STATE["accts"] = staged
        if label == "093000":
            _STATE["open_tables"] = tables
            _STATE["open_held"] = {p: original[p].vol.copy() for p in PRODUCTS}
        pending.pop(label)
    except Exception as exc:
        if "tables" in state:
            logger.exception("[eileen-shadow] plan pending %s %s", td, label)
            _alert("[eileen-shadow] 已有计划，待恢复双账户", f"{td} {label}: {exc}")
            return
        if isinstance(exc, ValueError) and str(exc) in ("eileen quotes unavailable", "eileen unpriced holding"):
            _STATE.setdefault("no_trade", {})[label] = str(exc)
            logger.warning("[eileen-shadow] NO_TRADE %s %s %s", td, label, exc)
            _alert("[eileen-shadow] 本档不交易", f"{td} {label}: {exc}")
        elif (isinstance(exc, (FileNotFoundError, TimeoutError)) or
              str(exc).startswith("eileen example: V2 not ready through ") or
              (label == "093000" and now < now.replace(hour=9, minute=30, second=0, microsecond=0))):
            logger.warning("[eileen-shadow] %s %s 顺延重试: %s", td, label, exc)
            _alert("[eileen-shadow] 档位顺延重试", f"{td} {label}: {type(exc).__name__}: {str(exc)[:200]}")
            return
        else:
            logger.exception("[eileen-shadow] %s %s 失败", td, label)
            _alert("[eileen-shadow] 档位失败", f"{td} {label}: {type(exc).__name__}: {str(exc)[:200]}")
        pending.pop(label, None)
        done.add(label)
        return
    _publish_shadow_report(td, label)
    if _live_push_enabled():
        _live_enqueue(td, label, tables, datetime.now())


def _publish_shadow_report(td, label):
    try:
        _write_shadow_report(td, label, *_STATE["reports"][label])
    except Exception as exc:
        logger.exception("[eileen-shadow] report pending %s %s", td, label)
        _alert("[eileen-shadow] 持仓已更新，仅重试写报告", f"{td} {label}: {exc}")
        return
    _STATE["reports"].pop(label)
    _STATE["done_all"].add(label)


def _write_shadow_report(td, label, engine, seconds, uni, px, px_src, limits, frozen, balances, fills):
    def _audit_line(a: dict) -> str:
        keys = ("plan_id", "total_planned", "released", "post_cash", "cash_ratio",
                "risk_breach", "max_risk_excess", "solver_warning", "lp_failed",
                "exit_requested", "exit_planned", "exit_pending")  # v27 清仓统计(计划口径)
        return " ".join(f"{k}={a.get(k)}" for k in keys if a.get(k) is not None)

    lines = [f"{td} {label} 用时{seconds}s 池{len(uni)} 有价{len(px)}({px_src})"
             + (" 冻结%d只" % len(frozen) if frozen else "")
             + ("" if _flag("EILEEN_SHADOW_DRY_RUN", "1") else " ⚠DRY_RUN=0")]
    summary_accts = {}
    out_clock_dir = _work_dir(engine) / "products" / f"{td}_{label}"
    out_clock_dir.mkdir(parents=True, exist_ok=True)
    for p in PRODUCTS:
        tb, blocked, fill, audit = fills[p]
        total, cash, real = balances[p]
        gate = _write_dryrun(out_clock_dir, p, tb, blocked, px)
        pos = tb["position"].astype(float)
        lines.append(
            f"{p}: {len(tb)}行 非零{int((pos > 0).sum())} 权重和{pos.sum():.4f} 最大{pos.max():.4f} "
            f"买{fill['buy_amount']:.0f} 卖{fill['sell_amount']:.0f} 费{fill['fees']:.0f} "
            f"总资产{total:.0f} 持{fill['n_positions']}只 现金{fill['cash']:.0f}"
            + (f" 拦{sum(gate['blocked'].values())}腿{gate['blocked']}" if gate["blocked"] else "")
            + f" | {_audit_line(audit)}")
        summary_accts[p] = {"total": round(total, 2), "cash": round(cash, 2),
                            "n_positions": int(fill["n_positions"]),
                            "buy_amount": fill["buy_amount"], "sell_amount": fill["sell_amount"],
                            "fees": fill["fees"], "audit": audit,
                            "real": real, "gate": gate}
        if audit.get("risk_breach") or audit.get("lp_failed") or audit.get("solver_warning"):
            logger.warning("[eileen-shadow] %s %s %s audit 异常: %s", td, label, p,
                           json.dumps(audit, ensure_ascii=False, default=str)[:800])
    summary = out_clock_dir / "shadow_summary.json"
    staged = summary.with_suffix(".json.part")
    staged.write_text(
        json.dumps({"clock": label, "seconds": seconds, "universe": len(uni),
                    "prices": len(px), "price_src": px_src, "limits": len(limits),
                    "frozen": sorted(frozen), "real_holdings": _STATE.get("real_init_day") == td,
                    "dry_run": _flag("EILEEN_SHADOW_DRY_RUN", "1"),
                    "accounts": summary_accts},
                   ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(staged, summary)
    _alert("[eileen-shadow] " + td + " " + label, "\n".join(lines))
    _upload_shadow_oss(out_clock_dir, td, label)


# ════════════════ 六档实盘下单(2026-12-25 接线) ════════════════
#
# 双闸缺一不可(缺省全关, 影子行为不变):
#   EILEEN_SHADOW_DRY_RUN=0  —— 12-22 预留的"结构性不出单"硬闸, 实盘必须显式置 0
#   EILEEN_LIVE_PUSH=1       —— 实盘接线开关
# 推送语义(对齐老链路 positions_to_orders, 并补上它缺的资金护栏):
#   腿 = 档位目标量 − 实盘持仓(每档现取 broker 快照, 绝不用影子账本)
#   → 手数取整(主板 100 整; 科创板买 ≥200 整股/卖可零股)
#   → T+1 卖帽: 卖 ≤ 券商可用量(被剪腿记对账日志, 不再静默)
#   → 执行闸: 涨停不买/跌停不卖/停牌双拦(复用 _execution_gate)
#   → 资金护栏: Σ买 ≤ (可用资金 + Σ卖×价) × EILEEN_LIVE_PUSH_FUND_RATIO(缺省0.95),
#     超了按金额等比缩买单(手数向下取整), 被砍腿记日志 —— 老链路 2026-12-25 实锤
#     51.5万 缺口的根因(T+1 静默剪卖腿 + 买单无资金上限)在这里从结构上封死。
# 时序: 093000 档 09:15 算好(全 T-1), 09:30 pinned 推送(推前取实时价重新过闸 =
#   老链路 9:26 竞价复核语义); 其余档算完即推。145000 档配
#   EILEEN_SHADOW_DELAY_145000=15 → 14:50:15 推(老链路下线后无撞档)。
# 幂等: 000985 单号 = 内容哈希(含档位 label, 同档重试同号, 网关去重);
#   932000 单号 = {prefix}_{td}_{code}_{label[:4]}(batch 后缀, 跨档唯一)。
# 失败: 档位入队每分钟重试直至 093000 档 09:35 / 其余档 15:00, 过期飞书告警放弃
#   (下一档会按实盘持仓重新再平衡, 不会错过调仓)。


def _live_push_enabled() -> bool:
    """实盘推送总闸: EILEEN_LIVE_PUSH=1 且 DRY_RUN 显式置 0 才允许。"""
    if not _flag("EILEEN_LIVE_PUSH"):
        return False
    if _flag("EILEEN_SHADOW_DRY_RUN", "1"):
        if time.time() - _STATE.get("live_cfg_alert_at", 0.0) > 3600:
            _STATE["live_cfg_alert_at"] = time.time()
            _alert("[eileen-live] 配置矛盾, 拒绝推单",
                   "EILEEN_LIVE_PUSH=1 但 EILEEN_SHADOW_DRY_RUN 未显式置 0 —— "
                   "按影子运行(不出单)。实盘接线需两个开关同时设置。")
        return False
    return True


def _live_real_ctx(p: str, td: str, label: str):
    """实盘账户快照(每档现取, 与影子虚拟账本无关)。

    000985: order-gateway /v1/positions+/v1/balance(老链路同一条只读通道);
    932000: 产品注册表 yinhe 适配器(ACCOUNT_MISMATCH 等接线错误硬中止)。"""
    if p == "000985":
        from ..broker.order_context import get_portfolio_context

        ctx = get_portfolio_context(td, label)
        if not ctx.meta.get("positions_usable"):
            raise RuntimeError("gateway 持仓不可用(positions_usable=False)")
        return ctx
    from .index_product import YinHeBrokerAdapter
    from .product_registry import load_products_from_env

    spec = next((s for s in load_products_from_env().values()
                 if s.benchmark_code == "932000"), None)
    if spec is None:
        raise RuntimeError("产品注册表无 932000 基准产品(csi2000)")
    return YinHeBrokerAdapter(spec).get_positions(td)


def _live_legs(tb: pd.DataFrame, ctx, px: pd.Series, limits: Dict,
               frozen: set) -> tuple:
    """档位目标量 + 实盘快照 → 真实订单腿(手数 → T+1 卖帽 → 执行闸 → 资金护栏)。

    返回 (orders_df[code,side,volume,price], recon)。recon 把三件此前不可见的事
    全部落账: t1_clip(被 T+1 剪掉的卖腿)/gate_blocked(执行闸拦截)/
    guard_trimmed(护栏砍掉的买腿)。"""
    from .interface import PortfolioContext  # noqa: F401 (类型契约标注)

    t = tb.copy()
    t["code"] = t["code"].astype(str).str.split(".").str[0].str.zfill(6)
    pos = ctx.positions
    if pos is not None and not pos.empty:
        codes = pos["code"].astype(str).str.split(".").str[0].str.zfill(6)
        vc = "current_volume" if "current_volume" in pos.columns else "qty"
        ac = "available_volume" if "available_volume" in pos.columns else "available_qty"
        cur_vol = pd.Series(
            pd.to_numeric(pos[vc], errors="coerce").fillna(0.0).to_numpy(),
            index=codes).groupby(level=0).sum()
        avail = pd.Series(
            pd.to_numeric(pos[ac], errors="coerce").fillna(0.0).to_numpy(),
            index=codes).groupby(level=0).sum()
    else:
        cur_vol = pd.Series(dtype="float64")
        avail = pd.Series(dtype="float64")
    try:
        cash = float(ctx.account["available_cash"].iloc[0] or 0.0)
    except Exception:
        cash = 0.0

    code = t["code"]
    tgt = pd.to_numeric(t["target_volume"], errors="coerce").fillna(0.0).to_numpy(dtype="float64")
    cur = code.map(cur_vol).fillna(0.0).to_numpy(dtype="float64")
    avl = code.map(avail).fillna(0.0).to_numpy(dtype="float64")
    price = code.map(px).fillna(0.0).to_numpy(dtype="float64")
    kcb = code.str.startswith(("688", "689")).to_numpy()

    # 无价腿: 不能估值就不能下单(停牌冻结腿有 T-1 价不受影响), 记日志
    tradable = (price > 0) | (tgt == cur)
    no_price = [str(c) for c, tr in zip(code, tradable) if not tr]
    delta = np.where(tradable, tgt - cur, 0.0)
    buy_v = np.where(delta > 0, delta, 0.0)
    sell_v = np.where(delta < 0, -delta, 0.0)
    # 手数: 主板/创业板 100 整; 科创板买 ≥200 整股, 卖可零股全卖
    buy_v = np.where(kcb, np.where(buy_v >= 200, np.floor(buy_v), 0.0),
                     np.floor(buy_v / 100.0) * 100.0)
    theo_sell = np.where(kcb, np.floor(sell_v), np.floor(sell_v / 100.0) * 100.0)
    # T+1 卖帽: 卖 ≤ 券商可用(2026-12-25 老链路"静默剪卖腿"的对账化)
    sell_v = np.where(kcb, np.minimum(theo_sell, np.floor(avl)),
                      np.minimum(theo_sell, np.floor(avl / 100.0) * 100.0))
    t1_clip = [(str(c), round(float(ts - sv), 2))
               for c, ts, sv in zip(code, theo_sell, sell_v) if ts > sv + 0.5]

    tr = pd.DataFrame({"code": code, "target_volume": tgt,
                       "buy_volume": buy_v, "sell_volume": sell_v})
    tr, blocked = _execution_gate(tr, px, limits, cur_vol, frozen)
    buy_v = tr["buy_volume"].to_numpy(dtype="float64")
    sell_v = tr["sell_volume"].to_numpy(dtype="float64")

    # 资金护栏: 买入总额 ≤ (可用资金 + 卖出回款) × ratio, 超了等比缩(手数向下)
    # EILEEN_LIVE_PUSH_FUND_GUARD=0 可关(缺省开, 与老链路 OPEN_POSITION_FUND_GUARD
    # 同语义)。科创板缩量后必须重查 ≥200 股门槛 —— 否则会发出 140 股这类废单。
    sell_val = float((sell_v * price).sum())
    buy_val = float((buy_v * price).sum())
    ratio = _env_float("EILEEN_LIVE_PUSH_FUND_RATIO", 0.95)
    guard_on = _env("EILEEN_LIVE_PUSH_FUND_GUARD", "1").strip().lower() \
        not in {"0", "false", "no", "off"}
    budget = max(0.0, (cash + sell_val) * ratio)
    trimmed = []
    if guard_on and buy_val > budget + 0.5:
        scale = budget / buy_val
        new_buy = np.where(
            kcb,
            np.where(np.floor(buy_v * scale) >= 200, np.floor(buy_v * scale), 0.0),
            np.floor(buy_v * scale / 100.0) * 100.0)
        trimmed = [(str(c), float(b), float(nb))
                   for c, b, nb in zip(code, buy_v, new_buy) if nb < b - 0.5]
        buy_v = new_buy
        buy_val = float((buy_v * price).sum())

    rows = []
    for i in range(len(tr)):
        if buy_v[i] > 0:
            rows.append({"code": str(code.iloc[i]), "side": "buy",
                         "volume": int(buy_v[i]), "price": float(price[i])})
        if sell_v[i] > 0:
            rows.append({"code": str(code.iloc[i]), "side": "sell",
                         "volume": int(sell_v[i]), "price": float(price[i])})
    orders = pd.DataFrame(rows, columns=["code", "side", "volume", "price"])
    recon = {
        "cash": round(cash, 2), "fund_ratio": ratio, "budget": round(budget, 2),
        "buy_legs": int((buy_v > 0).sum()), "buy_value": round(buy_val, 2),
        "sell_legs": int((sell_v > 0).sum()), "sell_value": round(sell_val, 2),
        "t1_clip": t1_clip,
        "t1_clip_value": round(float(sum(q * float(px.get(c, 0.0)) for c, q in t1_clip)), 2),
        "gate_blocked": blocked,
        "guard_trimmed": [(c, b, n) for c, b, n in trimmed],
        "guard_trim_value": round(float(sum((b - n) * float(px.get(c, 0.0))
                                            for c, b, n in trimmed)), 2),
        "no_price": no_price,
        "real_positions": int(len(cur_vol)),
    }
    return orders, recon


def _live_push_slot(engine, td: str, label: str, tables: Dict, out_dir: Path) -> None:
    """单档实盘推送: 两产品逐个 现取快照 → 出腿 → 推网关 → 落盘对账 → 飞书。

    任一产品快照获取失败整体 raise(调用方入队重试); 推送本身失败
    (网关拒/HTTP错)由 _push_to_order_gateway / push_orders 内部落日志,
    重推幂等安全(单号同档不变)。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    lines = []
    for p in PRODUCTS:
        tb = tables.get(p)
        if tb is None:
            continue
        ctx = _live_real_ctx(p, td, label)
        # 推送时点行情(093000 档 09:15 的 T-1 价不能用来过 9:30 的闸)
        px = _px_series(engine._snapshot_latest_prices() or {})
        frozen: set = set()
        if len(px):
            fb = _fallback_close_prices(td)
            need = {str(c).split(".")[0].zfill(6) for c in tb["code"].astype(str)}
            miss = sorted(c for c in need if c not in px.index and fb.get(c, 0) > 0)
            if miss:
                px = pd.concat([px, fb.reindex(miss)])
                frozen = set(miss)
        else:
            px = _fallback_close_prices(td)
        limits = getattr(engine, "_daily_limit_prices", None) or _fallback_limits(td)
        orders, recon = _live_legs(tb, ctx, px, _filter_a_share(limits), frozen)
        if orders.empty:
            lines.append(f"{p}: 本档无腿(目标≈实盘, 现金{recon['cash']:.0f})")
            continue
        if p == "000985":
            from ..live_engine.native_engine import _push_to_order_gateway

            _push_to_order_gateway(orders, td, label)
        else:
            from .index_product import YinHeBrokerAdapter
            from .product_registry import load_products_from_env

            spec = next((s for s in load_products_from_env().values()
                         if s.benchmark_code == "932000"), None)
            if spec is None:
                raise RuntimeError("产品注册表无 932000 基准产品(csi2000)")
            o = orders.copy()
            o["batch_tag"] = label[:4]
            if not YinHeBrokerAdapter(spec).push_orders(o, td):
                raise RuntimeError(f"{p} yinhe push_orders ok=False")
        orders.to_csv(out_dir / f"live_orders_{p}.csv", index=False)
        (out_dir / f"live_recon_{p}.json").write_text(
            json.dumps({"clock": label, "product": p, **recon},
                       ensure_ascii=False, default=str), encoding="utf-8")
        gb = len(recon["gate_blocked"])
        lines.append(
            f"{p}: 推买{recon['buy_legs']}笔{recon['buy_value']/1e4:.1f}万/"
            f"卖{recon['sell_legs']}笔{recon['sell_value']/1e4:.1f}万 "
            f"现金{recon['cash']/1e4:.1f}万×{recon['fund_ratio']}"
            f" | T+1剪{len(recon['t1_clip'])}腿{recon['t1_clip_value']/1e4:.1f}万"
            f" 闸拦{gb}腿 护栏砍{len(recon['guard_trimmed'])}腿"
            f"{recon['guard_trim_value']/1e4:.1f}万"
            + (f" 无价丢{len(recon['no_price'])}腿{recon['no_price'][:5]}" if recon["no_price"] else ""))
    _upload_shadow_oss(out_dir, td, label)
    _alert("[eileen-live] " + td + " " + label + " 已推单", "\n".join(lines))
    logger.info("[eileen-live] %s %s pushed: %s", td, label, " || ".join(lines))


def _live_enqueue(td: str, label: str, tables: Dict, now: datetime) -> None:
    """档位算完入实盘推送队列; 093000 档 pinned 到 09:30(竞价复核后)。"""
    st = _STATE.setdefault("live", {"queue": {}, "pushed": set()})
    if label in st["queue"] or label in st["pushed"]:
        return
    earliest = now.replace(hour=9, minute=30, second=0, microsecond=0) \
        if label == "093000" else now
    st["queue"][label] = {"tables": tables, "earliest": earliest}


def _live_push_tick(engine, td: str) -> None:
    """每分钟 tick: 推送已到时档位; 失败重试, 过期告警放弃(下一档再平衡)。"""
    st = _STATE.setdefault("live", {"queue": {}, "pushed": set()})
    now = datetime.now()
    for label in sorted(list(st["queue"])):
        if label in st["pushed"]:
            st["queue"].pop(label, None)
            continue
        ent = st["queue"][label]
        if now < ent["earliest"]:
            continue
        hh, mm = (9, 35) if label == "093000" else (15, 0)
        if now >= now.replace(hour=hh, minute=mm, second=0, microsecond=0):
            st["queue"].pop(label, None)
            _alert("[eileen-live] 档位过期未推单",
                   f"{td} {label}: 推送未在期限内成功, 放弃本档(下一档按实盘持仓再平衡)")
            continue
        try:
            _live_push_slot(engine, td, label, ent["tables"],
                            _work_dir(engine) / "products" / f"{td}_{label}")
            st["pushed"].add(label)
            st["queue"].pop(label, None)
        except Exception as exc:
            if time.time() - _STATE.get(f"lp_alert_{label}", 0.0) > 600:
                _STATE[f"lp_alert_{label}"] = time.time()
                _alert("[eileen-live] 推送失败, 重试中",
                       f"{td} {label}: {type(exc).__name__}: {str(exc)[:200]}")
            logger.warning("[eileen-live] %s %s push retry: %s", td, label, exc)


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
