# -*- coding: utf-8 -*-
"""eileen 双产品影子运行(只出仓位, 不推单)。

用途: 新推理模型(eileen(4) 六档双产品)与老逻辑并行 —— 老逻辑照常推单,
本模块按六档产出双产品目标仓位 CSV + audit + 飞书摘要, 绝不触碰订单队列
和任何网关。稳定后由 EILEEN_ORDER_ENABLED 走平台 positions_to_orders
切换(另行实现), 切换前本模块行为不变。

每档输入(对齐 2026-12-16 新版包 eileen_dev_linux_cp311 契约, input_config.json 为准):
    调用方式:      单次调用 inference_products, 股票池=中证全指(000985)成分股
                   (最新可得组合日, 一般 T-1)完整截面, 不按产品裁剪; 一次产出
                   双产品(000985/932000)仓位
    六档 = 093000,094500,103000,113000,133000,145000(包内 clocks 白名单校验;
           注意 11:30 档是 113000, 不是 13:00 —— 接入说明表里的 13:00 与包
           配置不一致, 以包为准, 130000 会被直接拒绝)
    开盘档 093000: prev=T-2 15:00 v1 + T-2 全天v2(含15:00), cur=T-1 15:00 v1
                   + T-1 全天v2; daily_basic 317 交易日, 组合 61 天, 日历含
                   今天 318; 池=昨日全天口径(不裁当日分钟可得性)
    其余五档:      prev=T-1 15:00 v1 + T-1 全天v2, cur=当档 v1 快照 + 当日
                   截至档位(严格早于)的全部 v2 分钟档; daily_basic 316, 组合
                   60 天, 日历含今天 317
    v1 全天 = 引擎 daily-feature/daily.parquet(OSS live-factors, 15:10 已有)
    v1 盘中 = 引擎分钟文件 {td}_{HHMMSS}.csv(214 F_, Time=945/1030 整数)
    v2 全天 = eileen_min_agg_batch2/{y}/{ym}/{d}/ 目录拼全部 parquet(交易员
              离线批 32 分片 + 实盘分钟文件 + minagg_daily 收盘全天档, 按
              ID_QI+TS 去重); 契约要求含 15:00 行 —— 分钟文件因盘尾 blackout
              只到 ~14:46, 缺的 09:30/尾盘行由 15:25 全天档补齐
    v2 盘中 = 本地 minagg-feature/{td}_{HHMMSS}.parquet 全部早于档位的分钟档
              拼接(严格 < 档位, 去重), OSS 不参与盘中读取
    daily_basic/composition = 平台 OSS 日频文件(模块自加载并缓存一天);
              组合权重按 (TS,INDEX_CODE) 归一化到合计 1, T-1 须含
              000300/000905/000852/932000 完整成分(缺了告警)
    当档价格 = 引擎实时快照 _snapshot_latest_prices(); 涨跌停 = 引擎
    _daily_limit_prices(MySQL mkt_limit, 缺失时按 T-1 收盘推算兜底)
    账户 = 虚拟账本(隔离账户标识 + 隔离 SQLite 账本), 新版包返回
           target_volume/buy_volume/sell_volume(整手/费用模型内部已完成),
           账本直接按返回股数演进 —— 禁止再按 position 权重换算股数。
           注意: 新版"生成目标即记账"(日内额度/重复调用管理, 重启沿用
           同一账本), 影子运行的账本在 EILEEN_SHADOW_WORK_DIR 下与真实
           交易完全隔离; 相同快照同档重试返回原目标, 变更快照重放会被拒。

环境变量(全部有默认; EILEEN_SHADOW_ENABLED 缺省 false, 不开零影响):
    EILEEN_SHADOW_ENABLED     "1" 开启
    EILEEN_SHADOW_CLOCKS      缺省 "093000,094500,103000,113000,133000,145000"
    EILEEN_SHADOW_DELAY_SEC   档位后延迟触发(秒, 可为负=提前), 缺省 180
                              (等分钟因子落盘+避开 09:30/14:50 老逻辑推单窗口)。
                              开盘档 093000 例外: 专用缺省 -240 —— 即 09:26
                              提前触发。理由: 输入全是 T-1/T-2 全天因子, 唯一
                              要的当日数据是计价用的最新价, 09:25 集合竞价
                              已撮合、09:26 SHM 已有今日竞价价(与老链路
                              auction_fetch 同一节奏); 赶在 09:30 推单之前算完,
                              完全不碰订单窗口。逐档可用
                              EILEEN_SHADOW_DELAY_{HHMMSS} 覆盖(如
                              EILEEN_SHADOW_DELAY_093000=0 → 09:30 整,
                              =60 → 09:31)。
    EILEEN_SHADOW_CASH_000985 / _932000   虚拟初始资金, 缺省 2e7 / 1e7
    EILEEN_SHADOW_MAX_STALE_MIN  盘中 v2 允许的最大滞后分钟数, 缺省 15(超限跳档并告警)
    EILEEN_PACKAGE_DIR        eileen 包路径, 缺省 /app/quant_platform/inference/eileen
                              (需可写: 账本路径要重写到包内 optimizer_*.json)
    EILEEN_SHADOW_WORK_DIR    缓存/账本/产物根, 缺省 {FACTOR_OUTPUT_PATH}/eileen-shadow
    NEW_FACTOR_PAUSE_FILE     运行时总开关(文件存在=暂停, 与 minagg 共用), 缺省
                              /data/quant/minagg/PAUSE_NEW_FACTOR, 见 pause_switch.py

日程: 调度会话 08:55 起(pod ~08:50 由节点拉起, 留 5 分钟给引擎自举)。
08:55-09:05 窗口内预热初始化 —— 317 天 daily_basic + 61 天组合 + 两天
v1/v2 全部在老链路 09:10 open_precompute 之前加载完; 09:05 之后不再起新
的预热(EILEEN_SHADOW_PREWARM_STOP 可调), 错过窗口/预热失败顺延到首档
09:26 就地初始化。首档(开盘档 093000)在 09:26 提前触发 —— 早于 09:30
老推单, 不碰订单窗口。初始化失败立刻飞书(只告警一次), 每 5 分钟重试。
"""

from __future__ import annotations

import glob
import json
import logging
import os
import re
import shutil
import threading
import time
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Dict, Optional

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

TZ = "Asia/Shanghai"
CLOCK_HM = {"093000": (9, 30), "094500": (9, 45), "103000": (10, 30), "113000": (11, 30),
            "133000": (13, 30), "145000": (14, 50)}
DEFAULT_CLOCKS = "093000,094500,103000,113000,133000,145000"
PRODUCTS = ("000985", "932000")

_STATE: Dict = {}
_RUNNING = threading.Lock()


def _env(name, default):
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


def _ymd(day: str) -> str:
    return f"{day[:4]}-{day[4:6]}-{day[6:]}"


def _norm_code6(series) -> "pd.Series":
    """证券代码归一到 6 位: 剥交易所后缀(688090.XSHG / 601126.SH / 000001)再补零。

    实测来源差异: live-factors daily 用 XXX.XSHG/XSHE; eileen_min_agg_batch2
    2026-12-16 起的批用 XXX.SH/.SZ(早前批次是 6 位裸码); daily_basic/composition
    是 6 位裸码。交集类逻辑必须先归一, 否则股票池恒空。"""
    return series.astype(str).str.split(".", expand=False).str[0].str.zfill(6)


def _dashed_day_col(series) -> "pd.Series":
    """TS 日列归一到 YYYY-MM-DD: 紧凑 20261216 / 带杠 2026-12-16 通吃。

    OSS daily_basic 的 TS 自 2026-12 起是紧凑字符串(minagg 策略回调同坑,
    见 minagg_clock._dashed_day_ts); 只按前 10 位切片不改正紧凑形态。"""
    def fix(v):
        s = str(v)[:10]
        if s.count("-") >= 2:
            return s
        d = "".join(ch for ch in s if ch.isdigit())[:8]
        return f"{d[:4]}-{d[4:6]}-{d[6:]}" if len(d) == 8 else s
    return series.astype(str).map(fix)


def _at(day: str, h: int, m: int) -> pd.Timestamp:
    return pd.Timestamp(f"{_ymd(day)} {h:02d}:{m:02d}:00", tz=TZ)


def _px_series(px_map: dict) -> "pd.Series":
    """引擎实时快照价 → 6 位码 Series。

    _snapshot_latest_prices 的键是引擎 _states 原生码(带 .XSHG/.XSHE 后缀),
    必须像老链路那样 split(".")[0] 归一(参照 native_engine 同名消费处),
    否则 latest_prices 后缀码与 daily_basic/limits 的 6 位码在包内价格表
    撞键 → "eileen conflicting price keys"。2026-12-17 实盘首跑踩中;
    夜间模拟无行情走 T-1 收盘兜底(干净 6 位码), 未暴露。"""
    return pd.Series({str(c).split(".")[0].zfill(6): float(v)
                      for c, v in (px_map or {}).items() if v and float(v) > 0})


# ── OSS 小工具(只读 quant-mdl-data / stock-mdl-data-result) ─────────

def _buckets():
    import oss2

    auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
    ep = os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", "")
    dat = oss2.Bucket(auth, ep, os.environ.get("OSS_DATA_BUCKET", "quant-mdl-data"))
    res = oss2.Bucket(auth, ep, os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result"))
    return dat, res


def _read_pq(bucket, key, columns=None) -> pd.DataFrame:
    import io

    import oss2  # noqa: F401
    import pyarrow.parquet as pq

    try:
        buf = bucket.get_object(key).read()
        import pyarrow as pa

        return pq.read_table(pa.BufferReader(buf), columns=columns).to_pandas()
    except Exception:
        return pd.DataFrame()


# ── 虚拟账户(联调版 Account 原样移植) ────────────────────────────────

class _Account:
    def __init__(self, aid: str, cash: float):
        self.id = aid
        self.cash = float(cash)
        self.vol = pd.Series(dtype="int64")
        self.avail = pd.Series(dtype="int64")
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
        """新版包返回 target_volume/buy_volume/sell_volume —— 整手取整与费用
        模型内部已完成, 虚拟账本直接按返回股数演进(禁止再按 position 权重
        换算股数)。费用优先用 audit['fees'](模型按当档价算的), 缺失时按
        0.0005 费率自行估算。A 股 T+1: 今日买入不可卖, 可用=min(目标,原持仓)。"""
        t = targets.copy()
        t["code"] = t["code"].astype(str).str.zfill(6)
        for c in ("target_volume", "buy_volume", "sell_volume"):
            if c not in t.columns:
                raise RuntimeError(f"eileen 目标表缺 {c} 列(需要 2026-12-16 新版包)")
        price = t["code"].map(px).fillna(0.0).to_numpy(dtype="float64")
        ok = price > 0
        buy = t["buy_volume"].to_numpy(dtype="float64")
        sell = t["sell_volume"].to_numpy(dtype="float64")
        buy_amt = float((buy[ok] * price[ok]).sum())
        sell_amt = float((sell[ok] * price[ok]).sum())
        fees = audit.get("fees") if audit else None
        if isinstance(fees, (int, float)) and np.isfinite(fees):
            fee = float(fees)
        else:
            fee = 0.0005 * (buy_amt + sell_amt)
        self.cash += sell_amt - buy_amt - fee
        keep = t[(t["target_volume"].to_numpy(dtype="float64") > 0) & ok]
        new = pd.Series(keep["target_volume"].astype("int64").to_numpy(),
                        index=keep["code"].to_numpy())
        old = self.vol
        for c in new.index:
            p = float(px.get(c, 0.0))
            if p > 0:
                self.last[c] = p
        self.vol = new.astype("int64")
        self.avail = pd.Series([min(int(new.get(c, 0)), int(old.get(c, 0))) for c in new.index],
                               index=new.index, dtype="int64")
        return {"traded_amount": round(buy_amt + sell_amt, 2),
                "buy_amount": round(buy_amt, 2), "sell_amount": round(sell_amt, 2),
                "fees": round(fee, 2), "n_positions": len(new),
                "cash": round(self.cash, 2)}


# ── 数据加载(一天缓存) ────────────────────────────────────────────────

def _calendar(dat, cache: Path, td: str) -> list:
    """交易日列表(从 OSS daily_basic 文件名)。盘中 T-0 的 daily_basic 要
    ~15:07 才写 MySQL、15:30 才传 OSS —— td 通常不在列表里, 必须补上
    (引擎当天在跑即视为交易日), 否则 days.index(td) 直接 ValueError、
    六档全挂。td 不在缓存也不在远端时重列一次并回写缓存, 缓存内容随新
    交易日自动失效(不再是永久旧列表)。
    """
    p = cache / "calendar.parquet"
    days = None
    if p.is_file():
        try:
            days = pd.read_parquet(p)["day"].tolist()
        except Exception:
            days = None
    if days and td in days:
        return days
    fresh = set()
    for y in range(2025, int(td[:4]) + 1):
        for o in oss2_iter(dat, f"{y}/"):
            mm = re.search(r"/(\d{8})_daily_basic_data\.parquet$", o)
            if mm:
                fresh.add(mm.group(1))
    if td not in fresh and (not fresh or td > max(fresh)):
        fresh.add(td)          # 盘中 T-0 未上传 OSS —— 引擎在跑 = 交易日
    out = sorted(fresh)
    pd.DataFrame({"day": out}).to_parquet(p, index=False)
    return out


def oss2_iter(bucket, prefix):
    import oss2

    for o in oss2.ObjectIterator(bucket, prefix=prefix):
        yield o.key


def _load_daily_basic(dat, cache: Path, need_db, sessions) -> pd.DataFrame:
    key = cache / f"daily_basic_{sessions[0]}_{sessions[-1]}.parquet"
    if key.is_file():
        db = pd.read_parquet(key)
        db["TS"] = _dashed_day_col(db["TS"])
        db["ID_QI"] = _norm_code6(db["ID_QI"])
        return db[use]
    use = list(dict.fromkeys(need_db + ["SECURITY_ID", "SEC_SHORT_NAME", "volume"]))
    parts = []
    for s in sessions:
        df = _read_pq(dat, f"{s[:4]}/{s[:6]}/{s}/{s}_daily_basic_data.parquet", columns=use)
        if len(df):
            parts.append(df)
    db = pd.concat(parts, ignore_index=True)
    db["TS"] = _dashed_day_col(db["TS"])
    db["UPDATE_TIME"] = db["UPDATE_TIME"].astype(str).str.slice(0, 19)
    db.loc[db["UPDATE_TIME"].isin(["nan", "NaT", "None"]), "UPDATE_TIME"] = None
    db["ID_QI"] = _norm_code6(db["ID_QI"])
    # 契约: 按日和 ID_QI 唯一(同日重跑/补传文件去重, 保留最后一份)
    db = db.drop_duplicates(subset=["TS", "ID_QI"], keep="last")
    db.to_parquet(key, index=False)
    return db[use]            # 缓存存原始形态, 读取路径统一归一


def _load_composition(dat, cache: Path, sessions, t1) -> pd.DataFrame:
    key = cache / f"composition_{sessions[0]}_{sessions[-1]}.parquet"
    if key.is_file():
        return pd.read_parquet(key)
    parts = []
    for s in sessions:
        df = _read_pq(dat, f"{s[:4]}/{s[:6]}/{s}/{s}_composition.parquet",
                      columns=["TS", "INDEX_CODE", "ID_QI", "weight"])
        if not len(df):
            continue
        if s != t1:
            df = df[df["INDEX_CODE"].astype(str).str[:6] == "000985"]
        parts.append(df)
    cp = pd.concat(parts, ignore_index=True)
    cp["INDEX_CODE"] = cp["INDEX_CODE"].astype(str).str[:6]
    cp["TS"] = pd.to_datetime(cp["TS"].astype(str).str[:8], format="%Y%m%d").dt.strftime("%Y%m%d")
    cp["weight"] = cp["weight"].astype(float)
    cp["ID_QI"] = _norm_code6(cp["ID_QI"])
    # 契约: 每个指数权重为小数、合计 1 —— 按 (TS, INDEX_CODE) 归一化兜底
    sums = cp.groupby(["TS", "INDEX_CODE"])["weight"].transform("sum")
    good = sums > 0
    cp.loc[good, "weight"] = cp.loc[good, "weight"] / sums[good]
    cp = cp.drop_duplicates(subset=["TS", "INDEX_CODE", "ID_QI"], keep="last")
    cp.to_parquet(key, index=False)
    return cp


def _strip_v1_columns(df: pd.DataFrame, f1: list) -> Optional[pd.DataFrame]:
    """引擎 F_ 列名规范化: 剥 _HHMMSS 后缀(F_xxx_150000 → F_xxx), code→ID_QI。

    实测: daily-feature 列为 F_xxx_150000 + code/date; minutes-feature 为
    F_xxx + ID_QI(已兼容)。统一规范化后按 eileen v1 清单选取。
    """
    if "ID_QI" not in df.columns and "code" in df.columns:
        df = df.rename(columns={"code": "ID_QI"})
    if "ID_QI" not in df.columns:
        return None
    ren = {}
    for c in df.columns:
        m = re.match(r"^(F_[0-9a-f]+)_(\d{6})$", c)
        if m and m.group(1) not in df.columns:
            ren[c] = m.group(1)
    if ren:
        df = df.rename(columns=ren)
    missing = [c for c in f1 if c not in df.columns]
    if missing:
        return None
    return df


def _load_v1_daily(res, cache: Path, day: str, f1: list) -> pd.DataFrame:
    """v1 全天: 引擎 daily-feature/daily.parquet → TradingDay/Time/ID_QI + F1。"""
    key = cache / f"v1_daily_{day}.parquet"
    if key.is_file():
        df = pd.read_parquet(key)
        df["ID_QI"] = _norm_code6(df["ID_QI"])
        return df
    df = _read_pq(res, f"live-factors/{day[:4]}/{day[:6]}/{day}/daily-feature/daily.parquet")
    if df.empty:
        raise RuntimeError(f"{day} 无引擎 daily-feature(15:10 产物)")
    df = _strip_v1_columns(df, f1)
    if df is None:
        raise RuntimeError(f"{day} daily-feature F_ 列与 eileen v1 清单不匹配")
    df["TradingDay"] = day
    df["Time"] = 1500
    df["ID_QI"] = _norm_code6(df["ID_QI"])
    df = df[["TradingDay", "Time", "ID_QI"] + f1]
    df.to_parquet(key, index=False)
    return df


def _load_v2_daily(res, cache: Path, day: str, v2cols: list) -> pd.DataFrame:
    """v2 全天: 列 eileen_min_agg_batch2/{y}/{ym}/{d}/ 目录拼全部 parquet。

    目录内容两种形态、同一读法: 交易员离线批 = {d}_s{i}_p{j}.parquet 股票
    不相交分片(8片×4部分/天, 实测互无重叠、各~200只×241行); 实盘日 =
    {d}_{HHMMSS}.parquet 每分钟一个(minagg 盘中上传)。同一日若两种并存
    (如交易员回补了实盘已产出的日子)按 (ID_QI, TS) 去重, 保证幂等。"""
    key = cache / f"v2_daily_{day}.parquet"
    if key.is_file():
        df = pd.read_parquet(key)
        df["ID_QI"] = _norm_code6(df["ID_QI"])
        return df
    prefix = f"eileen_min_agg_batch2/{day[:4]}/{day[:6]}/{day}/"
    parts = []
    for k in oss2_iter(res, prefix):
        # 只取 v2 清单列(55/329) —— 全市场全天 241 行拼表时内存差 ~6 倍
        df = _read_pq(res, k, columns=v2cols)
        if not df.empty:
            parts.append(df)
    if not parts:
        raise RuntimeError(f"{day} 无 min-agg 全天因子({prefix})")
    df = pd.concat(parts, ignore_index=True)
    df["TS"] = pd.to_datetime(df["TS"], utc=True).dt.tz_convert(TZ)
    df["ID_QI"] = _norm_code6(df["ID_QI"])
    df = df.drop_duplicates(subset=["ID_QI", "TS"], keep="last")
    cols = [c for c in v2cols if c in df.columns]
    df = df[cols]
    df.to_parquet(key, index=False)
    return df


def _latest_v1_intraday(engine, td: str, clock: str, f1: list,
                        delay_ok=True) -> Optional[pd.DataFrame]:
    """当天最新分钟 F_ 文件(标签 < clock) → Time/ID_QI + F1。"""
    out_path = getattr(engine, "output_path", None)
    cands = []
    if out_path:
        for f in glob.glob(str(Path(str(out_path)) / f"{td}_*.csv")):
            m = re.search(r"_(\d{6})\.csv$", f)
            if m and m.group(1) < clock:
                cands.append((m.group(1), f))
    if not cands:
        return None
    label, f = max(cands)
    try:
        df = pd.read_csv(f)
    except Exception:
        return None
    df = _strip_v1_columns(df, f1)
    if df is None or df.empty:
        return None
    df["TradingDay"] = td
    df["Time"] = int(label[:2] + label[2:4])
    df["ID_QI"] = _norm_code6(df["ID_QI"])
    return df[["TradingDay", "Time", "ID_QI"] + f1], label


def _v2_intraday_frame(engine, td: str, clock: str, v2cols: list,
                       max_stale_min: int):
    """当日全部 v2 分钟档(严格早于档位): 本地 {output_path}/minagg-feature/
    {td}_{HHMMSS}.parquet 逐个拼表, 按 (ID_QI,TS) 去重, TS 过滤到 < 档位时刻。

    契约(2026-12-16 新版包): "now 的 V2 = T 当日截至当前可见分钟"、"盘中取
    严格早于档位的记录" —— 传当日全部可见分钟而非只有最新一档。最新档滞后
    超过 max_stale_min 视为数据不健康, 跳档告警。盘中读本地(落盘即读, 无
    OSS 延迟), 分钟文件上传 OSS 只作跨日持久。{td}_daily.parquet 是 15:25
    收盘全天档, 盘中不存在, 出现也不算分钟档。"""
    out_path = getattr(engine, "output_path", None)
    cands = []
    if out_path:
        for f in glob.glob(str(Path(str(out_path)) / "minagg-feature" / f"{td}_*.parquet")):
            m = re.search(r"_(\d{6})\.parquet$", f)
            if m and m.group(1) < clock:
                cands.append((m.group(1), f))
    if not cands:
        return None, "无分钟档(本地 minagg-feature)"
    cands.sort()
    latest = cands[-1][0]
    hh, mm = int(latest[:2]), int(latest[2:4])
    ch, cm = int(clock[:2]), int(clock[2:4])
    stale = (ch * 60 + cm) - (hh * 60 + mm)
    if stale > max_stale_min:
        return None, f"分钟档滞后 {stale}min>{max_stale_min}"
    parts = []
    for _lab, f in cands:
        try:
            # 只读 v2 清单列(55/329): 全市场到午盘 ~120 档拼表也不爆内存
            df = pd.read_parquet(f, columns=v2cols)
        except Exception:
            continue
        if len(df):
            parts.append(df)
    if not parts:
        return None, "分钟档全部读取失败"
    df = pd.concat(parts, ignore_index=True)
    df["TS"] = pd.to_datetime(df["TS"], utc=True).dt.tz_convert(TZ)
    df["ID_QI"] = _norm_code6(df["ID_QI"])
    df = df.drop_duplicates(subset=["ID_QI", "TS"], keep="last")
    df = df[df["TS"] < _at(td, ch, cm)]
    return (df[list(v2cols)], latest, len(cands)), None


def _universe_df(comp: pd.DataFrame) -> pd.DataFrame:
    """股票池 = 中证全指(000985)成分股全截面(最新可得组合日, 一般 T-1)。

    按接入说明: "code 列为完整、唯一的当档截面，不按产品成分裁剪"，
    "不可买卖的证券由平台控制资格，不给可执行报价" —— 停牌/涨跌停/因子
    缺失由模型与报价侧处理, 池本身不做任何裁剪。(曾用 v1∩v2∩tradable
    交集裁剪, 因各源代码格式差异把池裁成空, 已删。)"""
    q = comp[comp["INDEX_CODE"].astype(str).str[:6] == "000985"]
    latest = q["TS"].max() if len(q) else None
    members = set(q.loc[q["TS"] == latest, "ID_QI"].astype(str)) if latest else set()
    return pd.DataFrame({"code": sorted(members)})


def _upload_shadow_oss(out_clock_dir: Path, td: str, clock: str) -> None:
    """影子产物上传 OSS: eileen-shadow/{y}/{ym}/{d}/{d}_{clock}/ 双产品仓位 CSV
    + audit.json + shadow_summary.json —— pod 重建不丢, 跨日可回看对比。
    FACTOR_OSS_UPLOAD_ENABLED=false 时跳过(测试 pod 安全)。"""
    try:
        import oss2

        if os.environ.get("FACTOR_OSS_UPLOAD_ENABLED", "true").lower() not in {
                "1", "true", "yes", "y", "on"}:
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
        bucket = oss2.Bucket(auth, endpoint.replace("https://", "").replace("http://", ""),
                             bucket_name)
        for f in sorted(out_clock_dir.iterdir()):
            if f.is_file():
                key = f"eileen-shadow/{td[:4]}/{td[:6]}/{td}/{td}_{clock}/{f.name}"
                bucket.put_object(key, f.read_bytes())
                logger.info("[eileen-shadow] uploaded oss://%s/%s (%dB)",
                            bucket_name, key, f.stat().st_size)
    except Exception as exc:
        logger.error("[eileen-shadow] 影子产物 OSS 上传失败: %s", exc)


# ── 主流程 ────────────────────────────────────────────────────────────

def _init_state(engine, td: str) -> Dict:
    """当天首次调用: 加载日频输入 + 建虚拟账户 + 重写账本路径。"""
    dat, res = _buckets()
    pkg_dir = Path(_env("EILEEN_PACKAGE_DIR", "/app/quant_platform/inference/eileen"))
    work = Path(_env("EILEEN_SHADOW_WORK_DIR",
                     str(Path(str(getattr(engine, "output_path", "/data/factors"))) / "eileen-shadow")))
    cache = work / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    (work / "ledger").mkdir(parents=True, exist_ok=True)

    import sys
    sys.path.insert(0, "/app")
    # 包建议的线程上限(.so 内 BLAS/Polars), setdefault 不覆盖引擎已设值;
    # 必须在 import eileen(.so 载入)之前生效
    for _k, _v in (("OMP_NUM_THREADS", "2"), ("MKL_NUM_THREADS", "2"),
                   ("OPENBLAS_NUM_THREADS", "1"), ("POLARS_MAX_THREADS", "4")):
        os.environ.setdefault(_k, _v)
    from quant_platform.inference import eileen

    cfg = eileen.INPUT_CONFIG
    f1 = [c for c in cfg["v1"] if c.startswith("F_")]
    v2cols = list(cfg["v2"])
    need_db = list(dict.fromkeys(list(cfg["daily_basic"]) + list(cfg["position"]["daily_basic_extra"])))

    # 账本路径重写到可写目录。包 README: "ledger_path 指向同一个本地持久可写
    # SQLite 文件" —— 双产品必须共用同一账本(分开会报 eileen pair needs shared
    # state database), 账本内按账户+产品分账。"生成目标即记账", 影子账本在
    # work 目录下与真实交易隔离。日内不要切换账本 —— 只在初始化时重写一次,
    # 且仅当路径不同(同路径幂等, 不动 mtime)。
    shared_ledger = str(work / "ledger" / "turnover.sqlite3")
    for prod in PRODUCTS:
        f = pkg_dir / f"optimizer_{prod}.json"
        conf = json.loads(f.read_bytes())
        if conf.get("ledger_path") != shared_ledger:
            conf["ledger_path"] = shared_ledger
            tmp = f.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(conf, indent=2))
            os.replace(tmp, f)

    days = _calendar(dat, cache, td)
    i = days.index(td)
    t1, t2 = days[i - 1], days[i - 2]
    dbx = _load_daily_basic(dat, cache, need_db, days[:i][-317:])
    daily_open = dbx[need_db]
    later = set(pd.to_datetime(days[:i][-316:], format="%Y%m%d").strftime("%Y-%m-%d"))
    daily_later = dbx[dbx["TS"].isin(later)][need_db]
    db_t1 = dbx[dbx["TS"] == _ymd(t1)]
    comp = _load_composition(dat, cache, days[:i][-61:], t1)

    # 契约: 双产品在 T-1 需要对应产品成分指数完整权重(000985→沪深300/中证
    # 500/中证1000, 932000→中证2000), 取并集; 缺了模型侧无法约束跟踪误差
    _req = {"000300", "000905", "000852", "932000"}
    _have = set(comp.loc[comp["TS"] == t1, "INDEX_CODE"])
    _missing = sorted(_req - _have)
    if _missing:
        _alert("[eileen-shadow] T-1 组合缺指数",
               f"{td}: T-1({t1}) composition 缺 {_missing}, 现有 {sorted(_have)} —— "
               f"模型约束可能退化, 请检查 OSS composition 文件")
        logger.warning("[eileen-shadow] %s T-1 composition missing %s (have %s)",
                       td, _missing, sorted(_have))

    v1_t2 = _load_v1_daily(res, cache, t2, f1)
    v1_t1 = _load_v1_daily(res, cache, t1, f1)
    v2_t2 = _load_v2_daily(res, cache, t2, v2cols)
    v2_t1 = _load_v2_daily(res, cache, t1, v2cols)
    v2_t2 = v2_t2[v2_t2["TS"] <= _at(t2, 15, 0)]
    v2_t1 = v2_t1[v2_t1["TS"] <= _at(t1, 15, 0)]
    # 契约: 历史全日必须含 15:00 行 —— 缺了说明该日只有部分分钟文件(如
    # 实盘日收盘全天档没跑/没上传), 提前告警而不是让模型在档位上静默出错
    for _tag, _df, _day in (("T-2", v2_t2, t2), ("T-1", v2_t1, t1)):
        _codes_with_close = _df[_df["TS"] == _at(_day, 15, 0)]["ID_QI"].nunique()
        _codes_all = _df["ID_QI"].nunique()
        if _codes_all and _codes_with_close < _codes_all * 0.99:
            _alert("[eileen-shadow] 前日 v2 缺 15:00 行",
                   f"{td}: {_tag}({_day}) 含15:00行 {_codes_with_close}/{_codes_all} 只 —— "
                   f"eileen_min_agg_batch2/{_day[:4]}/{_day[:6]}/{_day}/{_day}_daily.parquet 缺失或未上传")

    tradable = set(db_t1[(db_t1["volume"] > 0)
                         & ~db_t1["SEC_SHORT_NAME"].astype(str).str.contains("ST|退", regex=True)]["ID_QI"])
    # 涨跌停: 引擎 MySQL 权威表优先, 缺失按 T-1 收盘推算兜底
    limits = {}
    eng_limits = getattr(engine, "_daily_limit_prices", None) or {}
    for code, (hi, lo) in eng_limits.items():
        limits[str(code).zfill(6)] = (float(hi), float(lo))
    for code, close in zip(db_t1["ID_QI"], db_t1["close"]):
        c6 = str(code).zfill(6)
        if c6 in limits or not np.isfinite(close) or close <= 0:
            continue
        pct = "0.20" if c6[:2] in ("30", "68") else "0.30" if c6[0] in ("8", "4", "9") else "0.10"
        c = Decimal(str(close))
        limits[c6] = (float((c * (1 + Decimal(pct))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
                      float((c * (1 - Decimal(pct))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)))

    def universe():
        # 单次调用契约: 股票池=中证全指成分股全截面 —— eileen 一次调用出双产品
        # (000985/932000)仓位, 全指/2K 各自的池由模型结合 index_composition_df
        # 内部处理; 平台只在报价/涨跌停上控制资格, 池不裁剪
        return _universe_df(comp)

    state = dict(
        day=td, t1=t1, t2=t2, eileen=eileen, f1=f1, v2cols=v2cols,
        v1_t2=v1_t2, v1_t1=v1_t1, v2_t2=v2_t2, v2_t1=v2_t1,
        daily_open=daily_open, daily_later=daily_later, comp=comp,
        # 契约: trading_days 为升序去重的 YYYYMMDD 整数列表(含当天)
        cal_open=[int(d) for d in days[:i + 1][-318:]],
        cal_later=[int(d) for d in days[:i + 1][-317:]],
        tradable=tradable, limits=limits, universe=universe,
        accts={p: _Account(f"eileen-shadow-{p}", _env_float(f"EILEEN_SHADOW_CASH_{p}", 2e7 if p == "000985" else 1e7))
               for p in PRODUCTS},
        out_dir=work / f"products_{td}",
        done=set(),
    )
    state["out_dir"].mkdir(parents=True, exist_ok=True)
    logger.info("[eileen-shadow] %s 初始化完成 T-1=%s T-2=%s daily=%d/%d行 comp=%d 涨跌停=%d 虚拟资金=%s",
                td, t1, t2, len(daily_open), len(daily_later), len(comp), len(limits),
                {p: a.cash for p, a in state["accts"].items()})
    return state


_last_busy_alert = 0.0        # "上一档未完成"告警限频(10 分钟一条)


def _busy_alert_rate_ok() -> bool:
    global _last_busy_alert
    now = time.time()
    if now - _last_busy_alert < 600:
        return False
    _last_busy_alert = now
    return True


def _init_state_guarded(engine, td: str):
    """带"只告警一次"语义的初始化: 失败后每一档仍会重试(重试命中缓存, 很
    便宜), 但飞书只在第一次失败时发 —— 盘前预热失败 08:5x 就能收到告警,
    不会一档一条刷屏。返回 state 或 None。"""
    try:
        st = _init_state(engine, td)
        if _STATE.get("init_alerted"):
            _STATE["init_alerted"] = False
            _alert("[eileen-shadow] 初始化恢复", f"{td}: 输入已就绪")
        return st
    except Exception as exc:
        logger.error("[eileen-shadow] %s 初始化失败: %s", td, exc, exc_info=True)
        if not _STATE.get("init_alerted"):
            _STATE["init_alerted"] = True
            _alert("[eileen-shadow] 初始化失败(今日只告警一次, 之后每档/每5分钟重试)",
                   f"{td}: {type(exc).__name__}: {str(exc)[:200]}")
        return None


def _prewarm_stop_min() -> int:
    """预热截止时刻(分钟数, 缺省 09:05)。之后不再起新的预热 —— 必须在老链路
    09:10 open_precompute 之前把重初始化做完, 宁可顺延到首档 09:26(开盘档
    09:26 提前触发; 就地初始化纯 OSS 加载、不持锁不占池)就地做,
    也不让 OSS 加载和 09:10 预计算/09:26 竞价取价/09:30 推单抢资源。"""
    raw = _env("EILEEN_SHADOW_PREWARM_STOP", "09:05").strip()
    mm = re.match(r"^(\d{1,2}):(\d{2})$", raw)
    if mm:
        h, m = int(mm.group(1)), int(mm.group(2))
        if 0 <= h < 24 and 0 <= m < 60:
            return h * 60 + m
    logger.warning("[eileen-shadow] EILEEN_SHADOW_PREWARM_STOP 非法(%r), 用默认 09:05", raw)
    return 9 * 60 + 5


def _prewarm_init(engine, td: str) -> None:
    """档位到来之前的预热: 08:55-09:05 窗口内把 317 天 daily_basic + 61 天
    组合 + 两天 v1/v2 加载完(pod ~08:50 起, 引擎自举后、老链路 09:10
    open_precompute 前)。每 5 分钟重试一次; 与档位执行共用 _RUNNING 互斥。"""
    if _STATE.get("state") is not None:
        return
    now_dt = datetime.now()
    if now_dt.hour * 60 + now_dt.minute >= _prewarm_stop_min():
        return                      # 过截止: 不再起预热, 顺延到首档就地初始化
    if time.time() - _STATE.get("init_last_try", 0.0) < 300:
        return
    _STATE["init_last_try"] = time.time()
    if not _RUNNING.acquire(blocking=False):
        return
    try:
        if _STATE.get("state") is None:
            st = _init_state_guarded(engine, td)
            if st is not None:
                _STATE["state"] = st
                logger.info("[eileen-shadow] %s 预热完成, 等待档位", td)
    finally:
        _RUNNING.release()


def _clock_delay(clock: str) -> float:
    """逐档触发延迟(秒, 负数=提前)。原则: 影子推理绝不与老调仓抢资源。

    实测全市场池(≈5000 只)单次 inference_products 用时 ~342s, 加初始化余量
    每档预留 ~7 分钟。老链路订单敏感窗 = 09:10 预计算 / 09:26 竞价取价 /
    09:30 开盘推单 / 14:50-14:51 尾盘调仓 / 15:10 日频:
      093000 专用默认 -1800 → 09:00 触发, ~09:06 算完(输入全是 T-1/T-2 全天
        因子, 与盘中无关; 计价用 T-1 收盘兜底 —— 竞价价只影响影子账本计价,
        不影响仓位; 预热 08:55-09:05 内完成则触发即算);
      145000 专用默认 -480 → 14:42 触发, ~14:48 算完, 避开 14:50 老调仓
        (v2 分钟档取 14:41 标签, 滞后 ~10min < 15min 上限);
      其余档默认 +120 → 档后 2 分钟触发(094500=09:47, 103000=10:32,
        113000=11:32, 133000=13:32), 都落在老链路空闲窗口。
    逐档可用 EILEEN_SHADOW_DELAY_{HHMMSS} 覆盖(如 =0 → 档位整点)。
    """
    v = _env(f"EILEEN_SHADOW_DELAY_{clock}", "").strip()
    if v:
        return _env_float(f"EILEEN_SHADOW_DELAY_{clock}", 120)
    if clock == "093000":
        return -1800.0
    if clock == "145000":
        return -480.0
    return _env_float("EILEEN_SHADOW_DELAY_SEC", 120)


def run_eileen_shadow_tick(engine) -> None:
    """每分钟被调度 tick; 找"已到触发时刻(档位+延迟)且未完成"的档执行。

    延迟可大于 60 秒或为负(默认 180s; 开盘档 093000 专用 -240 即 09:26
    提前触发, 见 _clock_delay), 因此必须按绝对触发时刻匹配, 不能用
    "当前分钟数 < delay"判断(那会在 delay>60s 时永远不触发)。
    到档之前先做预热初始化(见 _prewarm_init)。
    """
    if _env("EILEEN_SHADOW_ENABLED", "").lower() not in {"1", "true", "yes", "y", "on"}:
        return
    clocks = sorted(c.strip() for c in _env("EILEEN_SHADOW_CLOCKS", DEFAULT_CLOCKS).split(",") if c.strip())
    if not clocks:
        return
    now = datetime.now()
    td = getattr(engine, "trading_day", "") or now.strftime("%Y%m%d")

    # 跨日重置必须在选档之前 —— done_all 若是昨天的集合会误压掉今天所有档
    if _STATE.get("day") != td:
        _STATE.clear()
        _STATE["day"] = td

    # 找第一个"已到期且未完成"的档
    from datetime import timedelta

    label = None
    for c in clocks:
        hh, mm = int(c[:2]), int(c[2:4])
        fire_at = now.replace(hour=hh, minute=mm, second=0, microsecond=0) + timedelta(seconds=_clock_delay(c))
        if now < fire_at:
            break                      # clocks 有序, 后面都没到期
        if c in _STATE.get("done_all", set()):
            continue
        label = c
        break

    from ..live_engine.pause_switch import new_factor_paused
    paused, _why = new_factor_paused("eileen_shadow")
    if label is None:
        if not paused:
            _prewarm_init(engine, td)  # 未到档: 盘前预热(已就绪则零开销)
        return
    if paused:
        # 停掉的档不回补: 到档未跑的直接标记完成, 恢复后从下一档继续
        _STATE.setdefault("done_all", set()).add(label)
        return

    if not _RUNNING.acquire(blocking=False):
        if _busy_alert_rate_ok():
            why = "初始化进行中, 档位顺延重试" if _STATE.get("state") is None else "上一档仍在推理"
            _alert("[eileen-shadow] 档位延迟", f"{td} {label}: {why}(10分钟内不重复告警)")
        return
    try:
        st = _STATE.get("state")
        if st is None:
            st = _init_state_guarded(engine, td)
            if st is None:
                _STATE.setdefault("done_all", set()).add(label)   # 本档放弃, 下一档再试
                return
            _STATE["state"] = st
        if label in st["done"]:
            _STATE.setdefault("done_all", set()).add(label)
            return
        st["done"].add(label)
        _STATE.setdefault("done_all", set()).add(label)
        run_eileen_shadow_clock(engine, st, label)
    except Exception as exc:
        logger.error("[eileen-shadow] %s %s 失败: %s", td, label, exc, exc_info=True)
        _alert("[eileen-shadow] 档位失败", f"{td} {label}: {type(exc).__name__}: {str(exc)[:200]}")
    finally:
        _RUNNING.release()


def run_eileen_shadow_clock(engine, st: Dict, clock: str) -> None:
    from quant_platform.inference import eileen  # noqa: F811

    td, t1 = st["day"], st["t1"]
    eileen_pkg = st["eileen"]
    max_stale = int(_env_float("EILEEN_SHADOW_MAX_STALE_MIN", 15))

    if clock == "093000":
        prev = {"v1": st["v1_t2"], "v2": st["v2_t2"], "trading_days": st["cal_open"]}
        cur = {"v1": st["v1_t1"], "v2": st["v2_t1"]}
        dbu = st["daily_open"]
        uni = st["universe"]()
        src = {"v1_now": "T-1全天", "v2_now": "T-1全天"}
    else:
        got = _latest_v1_intraday(engine, td, clock, st["f1"])
        if got is None:
            raise RuntimeError(f"{clock} 无可用分钟 F_ 因子(minutes-feature)")
        cur_v1, v1_label = got
        got2 = _v2_intraday_frame(engine, td, clock, st["v2cols"], max_stale)
        if got2[0] is None:
            raise RuntimeError(f"{clock} 盘中 f_ 不可用: {got2[1]}")
        cur_v2, v2_label, v2_files = got2[0]
        prev = {"v1": st["v1_t1"], "v2": st["v2_t1"], "trading_days": st["cal_later"]}
        cur = {"v1": cur_v1, "v2": cur_v2}
        dbu = st["daily_later"]
        uni = st["universe"]()
        src = {"v1_now": f"{td}_{v1_label}", "v2_now": f"{td}_≤{v2_label}×{v2_files}档"}

    px_map = engine._snapshot_latest_prices() or {}
    px = _px_series(px_map)
    px_src = "实时快照"
    if px.empty and clock == "093000":
        # 09:26 提前触发时竞价快照可能尚未落 SHM —— 用 T-1 收盘兜底计价
        # (只影响影子账户计价/换手, 不影响选股因子), 告警里注明来源
        db_t1 = st["daily_open"][st["daily_open"]["TS"] == _ymd(t1)]
        px = pd.Series({str(c).zfill(6): float(v) for c, v in zip(db_t1["ID_QI"], db_t1["close"])
                        if v is not None and v > 0})
        px_src = "T-1收盘兜底(竞价快照为空)"
    ctx = {p: a.context(td, clock, px, st["limits"]) for p, a in st["accts"].items()}

    t0 = time.time()
    tables = eileen_pkg.inference_products(
        date_str=td, end_time=clock,
        prev_day_factors_df=prev, intraday_factors_df=cur,
        daily_basic_df=dbu, trading_universe_df=uni, index_composition_df=st["comp"],
        portfolio_context=ctx, output_dir=str(st["out_dir"]))
    seconds = round(time.time() - t0, 1)

    # audit 监控(包 README 要求盯的键): 风险违约/求解器告警/LP 失败直接进飞书
    def _audit_line(a: dict) -> str:
        keys = ("plan_id", "total_planned", "released", "post_cash", "cash_ratio",
                "risk_breach", "max_risk_excess", "solver_warning", "lp_failed")
        return " ".join(f"{k}={a.get(k)}" for k in keys if a.get(k) is not None)

    lines = [f"{td} {clock} 用时{seconds}s 池{len(uni)} 有价{len(px)}({px_src}) 来源{src}"]
    summary_accts = {}
    for p, a in st["accts"].items():
        tb = tables[p]
        audit = dict(tb.attrs.get("audit") or {})
        fill = a.apply_targets(tb, px, audit)
        pos = tb["position"].astype(float)
        lines.append(
            f"{p}: {len(tb)}行 非零{int((pos > 0).sum())} 权重和{pos.sum():.4f} 最大{pos.max():.4f} "
            f"买{fill['buy_amount']:.0f} 卖{fill['sell_amount']:.0f} 费{fill['fees']:.0f} "
            f"总资产{a.total:.0f} 持{fill['n_positions']}只 现金{fill['cash']:.0f} | {_audit_line(audit)}")
        summary_accts[p] = {"total": round(a.total, 2), "cash": round(a.cash, 2),
                            "n_positions": int(len(a.vol)),
                            "buy_amount": fill["buy_amount"], "sell_amount": fill["sell_amount"],
                            "fees": fill["fees"], "audit": audit}
        if audit.get("risk_breach") or audit.get("lp_failed") or audit.get("solver_warning"):
            logger.warning("[eileen-shadow] %s %s %s audit 异常: %s", td, clock, p,
                           json.dumps(audit, ensure_ascii=False, default=str)[:800])
        else:
            logger.info("[eileen-shadow] %s %s %s: %s | audit=%s", td, clock, p,
                        lines[-1], json.dumps(audit, ensure_ascii=False, default=str)[:800])
    _alert("[eileen-shadow] " + td + " " + clock, "\n".join(lines))
    out_clock_dir = Path(str(st["out_dir"])) / f"{td}_{clock}"
    (out_clock_dir / "shadow_summary.json").write_text(
        json.dumps({"clock": clock, "seconds": seconds, "sources": src,
                    "universe": len(uni), "prices": len(px), "price_src": px_src,
                    "accounts": summary_accts},
                   ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    _upload_shadow_oss(out_clock_dir, td, clock)
