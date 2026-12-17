# -*- coding: utf-8 -*-
"""min-agg 盘中时钟因子调度（交易员 v5.12.2-live-rc1 策略的实盘编排层）。

策略契约（已实测验证 2026-12-16）:
    factor_calculation(data_map, codes, date, ['HHMM00'])
    - 只用"当日 00:00 ~ 分钟末+481ms"已收行情, 内部算 241 行只返回目标分钟 1 行
    - 深圳内置 tick 前缀截断(LIVE_TICK_PREFIX_TRIMMED), 上海直通
    - daily_basic 只需当日身份行(ID_QI/TS/SECURITY_ID); state 不消费(传 None)
    - 数据未就绪/网格外 → 该票返回 None(不能当零值, 不能复用上一分钟)
    - 分钟网格 093100-113000 / 130100-150100

编排方式（与老分钟策略同款, 轮次串行 + 池内并行）:
    schedule "minagg"(每分钟 tick) → 命中分钟网格且过 +481ms
    → run_minagg_clock_tick(engine):
        1. 分钟档去重(当日每档只跑一次; 输出已存在也跳过, 防同股同分钟重复写入)
        2. shm 目录扫一次取当日有 tick 的代码, 按池过滤
        3. 整轮一把 engine._compute_lock(= minute/minute_daily 轮次互斥的同一把锁,
           "老因子整轮算完 → 接着算 min-agg 整轮"), 锁内把代码分片丢进引擎
           原有进程池并行计算(_minagg_pool_task)—— 与老策略 _compute_code_batch_shm
           同一套池/同一份 fork 继承的 _market_df/同一个策略缓存机制。
        4. 全部分片完成 → 放锁, 合并落盘 + 上传 OSS + 概要日志
        5. 失败/不完整 → 日志 + 飞书告警; None 不补值、当档不重试
           (迟到重试=用更晚收到的行情算同一分钟, 违反冻结时点契约)
        6. 上一档没算完时下一档 tick 直接跳过(告警), 不排队积压
        MINAGG_POOL_WORKERS=0 可强制退回进程内串行分批(联调/池不可用兜底)。

⚠ 容量现实（必须知道）: rc1 策略每次调用内部仍算全天 241 行（交易员
    设计如此, 不消费增量 state）, 实测单调用 ~0.5s/股(09:31) → ~3.4s/股
    (14:50)。全市场一档 ≈ 5000×单股耗时/池worker数 —— 40 worker 时约
    1-7 分钟, 能否跟上每分钟取决于生产机实际单股耗时; 跟不上时档位被
    运行锁跳过(告警), 不阻塞 F_ 主链路。落盘/上传按每档一份(241 份/天),
    与 minutes-feature 同构。首个交易日看引擎日志 wall/stock 实测定池。

环境变量（都有默认值，不配不影响现有任何调度）:
    MINAGG_STRATEGY_PATH   策略入口（k8s 挂载），默认 /app/strategy/eileen_min_agg_batch2.py
    MINAGG_CLOCKS          档位列表；缺省=全网格每分钟(093100-113000+130100-150100);
                            可收窄如 "094500,103000,113000,133000,145000"(eileen 五档)
    MINAGG_POOL_WORKERS    池分片数；缺省=引擎 pool worker 数(池模式); 0=强制串行
    MINAGG_BATCH_STOCKS    串行兜底模式的每批股数，默认 48
    MINAGG_POOL_CODES      池限制：逗号代码串或 @文件（缺省=当日全部有行情的票）
    MINAGG_MAX_CODES       池上限（联调截断用），0=不限
    MINAGG_WORK_DIR        策略 scratch(FEATURE_*)根目录，默认 /data/quant/minagg
    MINAGG_MEMORY_LIMIT_GIB 策略内存预算(FEATURE_MEMORY_LIMIT_GIB)，默认 10
    MINAGG_BATCH_TIMEOUT_SECONDS 单批 FEATURE_TIMEOUT_SECONDS，默认 900
    MINAGG_SOURCE          shm(生产,缺省) | oss(归档回放, 运维核对用)
    MINAGG_BLACKOUT        分钟档黑名单 "HHMM-HHMM,..." ([起,止)按标签), 缺省
                            "0928-0935,1447-1521" —— minagg 整轮持有 _compute_lock,
                            老逻辑锁敏感窗(09:30 两产品开盘推单、14:50
                            daily_position、14:51 csi2000、15:10 daily)。窗口内
                            的分钟档跳过; 窗口前的档还有"准入"保护(见
                            MINAGG_ADMISSION_FLOOR_SEC): 预计跑不完整轮就到窗口
                            开始的档也不启动 —— 防止 14:4x 起跑的整轮持锁跨进
                            14:50。设为空串=不屏蔽(全量上线后老链路确认无影响
                            时再用)。
    MINAGG_ADMISSION_FLOOR_SEC  准入预算下限(秒), 缺省 60 —— 单轮预计耗时 =
                            max(上一轮实测 × 1.5, 本下限), now+预计耗时会撞到
                            黑名单窗口开始的档不启动。金丝雀(单轮秒级)实际
                            生效≈下限; 全市场(单轮分钟级)自动放大, 无需手调。
    NEW_FACTOR_PAUSE_FILE  运行时总开关(文件存在=暂停全部新因子计算, 不需重启):
                            缺省 /data/quant/minagg/PAUSE_NEW_FACTOR, 见 pause_switch.py
"""

from __future__ import annotations

import os
import re
import threading
import time
from contextlib import nullcontext
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd

logger = __import__("logging").getLogger(__name__)

def _full_grid_clocks() -> List[str]:
    """分钟网格(与老分钟策略同节奏): 093100-113000 + 130100-150100, 241 档/天。"""
    out = []
    for h, m0, m1 in ((9, 31, 11 * 60 + 30), (13, 1, 15 * 60 + 1)):
        for t in range(h * 60 + m0, m1 + 1):
            out.append(f"{t // 60:02d}{t % 60:02d}00")
    return out


DEFAULT_CLOCKS = ""          # 空 = 全网格每分钟(默认, 与老分钟策略一致)
# ⚠ 收窄示例: 不能直接设成 eileen 五档 —— eileen 盘中档吃的是"标签 < 档位"的
# 最新 minagg 文件(允许滞后 ≤15min): 09:45 档取不到 <094500 的标签会报"无分钟档";
# 10:30 档只剩 45 分钟前的 09:45 档, 超 stale 跳档。要收窄必须按 eileen 档位
# 提前给标签, 且最后一档必须能通过黑名单准入(now+单轮预算 ≤ 窗口开始 14:47):
# 金丝雀(单轮秒级)可用 144400; 全市场(单轮 1-7 分钟, 预算自动放大到 ~10 分钟)
# 要用 143500(滞后恰 15min 卡线, 建议 EILEEN_SHADOW_MAX_STALE_MIN 提到 20)。
# 缺省全网格无此问题(准入自动砍掉跑不完的档, eileen 14:50 档用 ~14:3x-14:45
# 的最新档, 滞后 <15min)。
EILEEN_CLOCKS = "094400,102900,112900,132900,143500"   # eileen 五档提前版(收窄示例)

_RUNNING = threading.Lock()      # 同一时刻最多一个时钟点在算(防上一档没跑完又开下一档)
_STRATEGY_CACHE: Dict[str, Tuple] = {}   # path -> (strategy, factor_info)
_REPLAY: Dict = {}               # oss 回放模式的当日过滤缓存
_last_skip_alert = 0.0           # "上一档未完成"告警限频(全市场轮次期间防刷屏)


def _skip_alert_rate_ok() -> bool:
    global _last_skip_alert
    now = time.time()
    if now - _last_skip_alert < 600:
        return False
    _last_skip_alert = now
    return True


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "").strip() or default)
    except ValueError:
        logger.warning("[minagg] %s 非法(%r), 用默认 %d", name, os.environ.get(name), default)
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "").strip() or default)
    except ValueError:
        logger.warning("[minagg] %s 非法(%r), 用默认 %s", name, os.environ.get(name), default)
        return default


def parse_clocks(raw: Optional[str] = None) -> List[str]:
    raw = raw if raw is not None else os.environ.get("MINAGG_CLOCKS", DEFAULT_CLOCKS)
    if not raw.strip():
        return _full_grid_clocks()      # 缺省 = 全网格每分钟(与老分钟策略同节奏)
    out = []
    for item in (raw or "").split(","):
        item = item.strip()
        if not item:
            continue
        if len(item) == 4 and item.isdigit():
            item += "00"
        if len(item) == 6 and item.isdigit() and item.endswith("00"):
            out.append(item)
        else:
            logger.warning("[minagg] MINAGG_CLOCKS 忽略非法项 %r", item)
    return out


def _pool_codes(all_codes: List[str]) -> List[str]:
    """MINAGG_POOL_CODES(逗号/@文件) + MINAGG_MAX_CODES 过滤。"""
    raw = os.environ.get("MINAGG_POOL_CODES", "").strip()
    if raw:
        if raw.startswith("@"):
            allow = {c.strip() for c in Path(raw[1:]).read_text().split(",") if c.strip()}
        else:
            allow = {c.strip() for c in raw.split(",") if c.strip()}
        all_codes = [c for c in all_codes if c in allow]
    cap = _env_int("MINAGG_MAX_CODES", 0)
    if cap > 0:
        all_codes = all_codes[:cap]
    return all_codes


def _blackout_windows() -> List[Tuple[int, int]]:
    """MINAGG_BLACKOUT → [(起始分钟, 结束分钟)]（[起,止) 左闭右开, 按标签）。

    minagg 一档整轮持有 engine._compute_lock（老 14:50 daily_position /
    15:10 daily 拿的同一把锁）—— 默认屏蔽 09:28-09:35（两产品 09:30 开盘
    推单）与 14:47-15:21（14:50 全指调仓、14:51 csi2000、15:10 daily）。
    窗口内的分钟档跳过不算; 窗口前的档还有准入保护（run_minagg_clock_tick
    里用 _round_budget_secs）: 预计整轮跑不完整就撞进窗口的档也不启动 ——
    只拦"开始"拦不住在跑的轮次, 所以必须不让它开始。黑名单只作用于盘中
    分钟档, 不影响 minagg_daily(默认 15:25, 已在老 15:10 daily 之后)。
    """
    raw = os.environ.get("MINAGG_BLACKOUT", "0928-0935,1447-1521")
    out: List[Tuple[int, int]] = []
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        m = re.match(r"^(\d{4})-(\d{4})$", part)
        if not m:
            logger.warning("[minagg] MINAGG_BLACKOUT 忽略非法项 %r (应如 1447-1521)", part)
            continue
        a, b = m.group(1), m.group(2)
        va, vb = int(a[:2]) * 60 + int(a[2:]), int(b[:2]) * 60 + int(b[2:])
        if va < vb:
            out.append((va, vb))
    return out


def _round_budget_secs(engine) -> float:
    """单轮预计耗时(秒) = max(上一轮实测 × 1.5, MINAGG_ADMISSION_FLOOR_SEC)。

    准入预算: 黑名单窗口开始前, now + 预算仍撞进窗口的档不启动, 保证任何
    已启动的整轮都在窗口开始前跑完放锁。首轮无实测时用下限(默认 60s, 对
    金丝雀足够保守); 全市场单轮分钟级时预算自动放大, 无需手调。
    isinstance 守卫是刻意的 —— engine 上的属性可能还没写过(或测试里是 mock)。
    """
    floor = max(1.0, _env_float("MINAGG_ADMISSION_FLOOR_SEC", 60.0))
    last = getattr(engine, "_minagg_last_round_secs", None)
    if isinstance(last, (int, float)) and last > 0:
        return max(floor, float(last) * 1.5)
    return floor


def strategy_path_env() -> str:
    return os.environ.get("MINAGG_STRATEGY_PATH",
                          "/app/strategy/eileen_min_agg_batch2.py")


def _feature_env_defaults() -> Dict[str, str]:
    """策略所需 FEATURE_* 缺省值（parent 与 pool worker 共用一份配置）。"""
    work = Path(os.environ.get("MINAGG_WORK_DIR", "/data/quant/minagg"))
    mem_gib = _env_int("MINAGG_MEMORY_LIMIT_GIB", 10)
    return {
        "FEATURE_CACHE_DIR": str(work / "cache"),
        "FEATURE_WORK_DIR": str(work / "runs"),
        "FEATURE_NODE_MEMORY_BYTES": str((mem_gib - 1) * 1024 ** 3),
        "FEATURE_MEMORY_LIMIT_GIB": str(mem_gib),
        "FEATURE_TIMEOUT_SECONDS": str(_env_int("MINAGG_BATCH_TIMEOUT_SECONDS", 900)),
        # v5.13.3: 盘中调用整体限期缺省仅 60s —— 池任务一批 48 只按 ~1.4s/股
        # 必超(LIVE_CALLBACK_DEADLINE 丢尾部股票), 提到与批内核同量级
        "FEATURE_LIVE_TIMEOUT_SECONDS": "600",
        # v5.13.3 自身默认 1380(内存租约等待); 早前的 120 在 40 个池 worker
        # 并发租约时会误超时(pod 实测 NODE_MEMORY_ADMISSION_TIMEOUT)
        "FEATURE_ADMISSION_TIMEOUT_SECONDS": "1380",
        # ⚠ 不要设 FEATURE_COMPUTE_THREADS=1 / FEATURE_BLAS_THREADS=1 ——
        # v5.13.3 批内核单线程配置会死锁(2026-12-16 pod 实测: 计算引擎发完
        # 部分 ready-N.json 后 futex 睡死, writer 永等)。留空走策略按 CPU/池
        # 宽自己的默认分配; README 的"建议设 1"在修复前不适用。
    }


def _load_strategy():
    """进程内加载策略并缓存（首个时钟点展开一次包, 之后零开销; 也让共享
    FEATURE_CACHE_DIR 提前展开, pool worker 零重复展开）。"""
    path = strategy_path_env()
    if path not in _STRATEGY_CACHE:
        if not Path(path).is_file():
            raise FileNotFoundError(path)
        Path(os.environ.get("MINAGG_WORK_DIR", "/data/quant/minagg")) \
            .mkdir(parents=True, exist_ok=True)
        for key, val in _feature_env_defaults().items():
            os.environ.setdefault(key, val)
        from quant_platform.strategies.protected_loader import load_strategy_file
        t0 = time.time()
        strategy = load_strategy_file(path, "strategy_minagg_live")
        info = dict(getattr(strategy, "FACTOR_INFO", None)
                    or getattr(strategy, "factor_info", None) or {})
        _STRATEGY_CACHE[path] = (strategy, info)
        logger.info("[minagg] 策略加载 %.1fs: %s", time.time() - t0, path)
    return _STRATEGY_CACHE[path]


_WORKER_STRATEGY: Dict[str, tuple] = {}


def _worker_strategy(path: str):
    """pool worker 内按路径加载策略(进程内缓存), 返回 (factor_calculation, info)。

    不能用 NE._get_worker_strategy —— 它走 import_strategy_module(模块名协议),
    传 .py 路径时 find_spec 把扩展名当子模块解析, 冷缓存进程必
    ModuleNotFoundError(2026-12-17 pod 独立复现实锤)。与父进程 _load_strategy
    同用 load_strategy_file 路径式加载; 返回可调用本体而非模块(调用处直接
    factor_fn(...) —— 2026-12-17 测试节点冒烟踩中 'module' object is not
    callable, mock 单测的盲区)。"""
    if path not in _WORKER_STRATEGY:
        from ..strategies.protected_loader import load_strategy_file
        strategy = load_strategy_file(path, "strategy_minagg_live")
        info = dict(getattr(strategy, "FACTOR_INFO", None)
                    or getattr(strategy, "factor_info", None) or {})
        _WORKER_STRATEGY[path] = (strategy.factor_calculation, info)
    return _WORKER_STRATEGY[path]


def _alert(title: str, text: str) -> None:
    try:
        from ..utils.notify import feishu_alert
        feishu_alert(title, text)
    except Exception:
        logger.debug("[minagg] feishu alert failed", exc_info=True)


# ─────────────────────────────────────────────────────────────────
# 数据构建（引擎进程内）
# ─────────────────────────────────────────────────────────────────

def _dashed_day_ts(series: pd.Series) -> pd.Series:
    """身份行 TS 统一为 YYYY-MM-DD... 带杠形态。

    策略契约(v5.12.2rc1 起, v5.13.3 同): 身份行 TS 前 10 位必须等于目标日
    或可按 %Y-%m-%d 解析 —— 紧凑 YYYYMMDD 形态(2026-12-16 起OSS daily_basic
    即此形态)会被 CALLBACK_DAILY_IDENTITY_DATE_MISMATCH 整批拒绝。带杠形态
    恒过检查, 引擎侧来源(MySQL/OSS)形态不一时统一在此归一。"""
    def fix(v: str) -> str:
        v = str(v)
        if len(v) >= 10 and v[:10].count("-") >= 2:      # 已是 YYYY-MM-DD...
            return v
        d = "".join(ch for ch in v if ch.isdigit())[:8]
        if len(d) == 8:
            return f"{d[:4]}-{d[4:6]}-{d[6:]}" + (v[8:] if len(v) > 8 else "")
        return v
    return series.astype(str).map(fix)


def _market_ident_for_day(market: Optional[pd.DataFrame], date: str) -> pd.DataFrame:
    """当日身份帧(ID_QI/TS/SECURITY_ID): min-agg 契约只要求这三列。

    盘中 T-0 daily_basic 尚未产出(MySQL ~15:07 写、OSS 15:30 传, 引擎
    _market_df 当天最多到 T-1) → 取每股最新交易日(一般 T-1)的身份行、
    TS 日期改为当日。身份三列跨日稳定, 等价可用; 唯一缺口是当日新上市
    票无 T-1 行 → LIVE_NOT_READY 跳过(告警可见)。TS 一律归一为带杠形态。
    """
    if market is None or market.empty:
        return pd.DataFrame()
    ts = market["TS"].astype(str)
    # 前 10 个字符里的 8 位连续数字 = 交易日(兼容 "20261216"/"2026-12-16 ..."/
    # "20261216 15:00:00" 三种来源形态)
    day8 = ts.str.slice(0, 10).str.replace("-", "").str.extract(r"(\d{8})", expand=False).fillna("")
    cur = market[day8 == date]
    if len(cur):
        out = cur.copy()
    else:
        tmp = market.assign(_d8=day8)
        latest = tmp["_d8"].max()
        out = tmp[tmp["_d8"] == latest].copy()
        # T-0 行不存在 → 日期改为当日(身份三列跨日稳定); 时间部分保留与否
        # 无所谓, 契约只看前 10 位
        out["TS"] = f"{date[:4]}-{date[4:6]}-{date[6:]}"
    out["TS"] = _dashed_day_ts(out["TS"])
    out = out[["ID_QI", "TS", "SECURITY_ID"]].reset_index(drop=True)
    out["_ID_QI_PAD"] = out["ID_QI"].astype(str).str.zfill(6)
    return out


def _build_stock(code: str, date: str, label: str, market: pd.DataFrame,
                 factor_info: Dict, files: Optional[Dict], source: str):
    """单票 StockData。生产=shm mmap 当日累计帧；oss=归档回放(运维核对)。

    shm 帧在构建时从 mmap 现读（非快照）：迟到的行会被策略内部的
    "< 分钟末+481ms" 可见性过滤丢掉, 冻结时点由策略保证。
    """
    from quant_platform.factor.stock_data_builder import build_stock_data

    tick_df = deal_df = order_df = pd.DataFrame()
    if source == "oss":
        fc = _REPLAY.get("fc_by_code", {}).get(code)
        if fc is None:
            return None
        tick_df, deal_df, order_df = fc.l1_tick, fc.l2_deal, fc.l2_order
    else:
        from .native_engine import (
            KIND_DEAL, KIND_ORDER, KIND_TICK, _build_df_from_native,
            _cached_reader, _deal_buf_cols, _deal_columns, _deal_time_idx,
            _deal_updtime_idx, _deal_volume_idx, _order_buf_cols,
            _order_columns, _order_time_idx, _order_updtime_idx,
            _order_volume_idx, _tick_buf_cols, _tick_columns, _tick_time_idx,
            _tick_updtime_idx, _tick_volume_idx,
        )
        tp = (files or {}).get((code, KIND_TICK), "")
        dp = (files or {}).get((code, KIND_DEAL), "")
        op = (files or {}).get((code, KIND_ORDER), "")
        if tp:
            tick_df = _build_df_from_native(_cached_reader(tp), _tick_columns,
                                            _tick_buf_cols, _tick_time_idx, _tick_updtime_idx,
                                            date, code, _tick_volume_idx, True, "tick")
        if dp:
            deal_df = _build_df_from_native(_cached_reader(dp), _deal_columns,
                                            _deal_buf_cols, _deal_time_idx, _deal_updtime_idx,
                                            date, code, _deal_volume_idx, True, "deal")
        if op:
            order_df = _build_df_from_native(_cached_reader(op), _order_columns,
                                             _order_buf_cols, _order_time_idx, _order_updtime_idx,
                                             date, code, _order_volume_idx, True, "order")
    return build_stock_data(
        code=code, date=date, end_time=label,
        tick_df=tick_df, deal_df=deal_df, order_df=order_df,
        market_df=market, factor_info=factor_info,
        state=None, validate=True,
    )


def _replay_init(date: str, codes: List[str], factor_info: Dict) -> None:
    """回放模式一次性初始化：OSS 归档 bundle + 按码过滤缓存。"""
    if _REPLAY.get("date") == date:
        return
    from quant_platform.data.api import DataAPI
    from quant_platform.factor import engine as E

    api = DataAPI(mode="backtest", oss_base_path=date[:4])
    market = api.get_daily_data(date, "daily_basic")
    bundle = E._load_day_bundle(date, factor_info, api, codes, market_override=market)
    sid = E._build_security_id_map(market)
    fcs = E._filter_codes_from_bundle(bundle, codes, sid, factor_info)
    _REPLAY.clear()
    _REPLAY.update(date=date, market=market,
                   fc_by_code={fc.code: fc for fc in fcs})
    logger.info("[minagg] 回放 bundle 就绪: %d/%d 只", len(fcs), len(codes))


def _minagg_pool_task(args):
    """引擎 pool worker 任务: 一个分片构建+一次策略调用, 返回行列表。

    与老策略(_compute_code_batch_shm)同一个 pool。身份帧由父进程算好经
    args 传入 —— 不能读 NE._market_df 模块全局: 它是 pool 创建时
    _worker_init 快照, 引擎日后刷新 self._market_df 不会同步进已 fork 的
    worker, 读到空/旧帧时整片静默返回 [](2026-12-17 10:30 实盘 44 片
    全空、零日志的根因)。策略加载用 _worker_strategy 路径式(模块名协议
    对 .py 路径必炸)。不走 F_ 的 _normalize_multi_code_batch_results
    协议 —— min-agg 盘中返回 {code: row}, 这里直接收集。
    """
    codes, date, label, ident_day, files, strategy_path, feature_env = args
    # FEATURE_* 只在本任务期间生效, 用完恢复 —— 同一池 worker 还要跑老 F_
    # 策略, 不能永久改它的回执/缓存目录
    _saved_env = {k: os.environ.get(k) for k in (feature_env or {})}
    for key, val in (feature_env or {}).items():
        os.environ.setdefault(key, val)      # worker 可能先于 parent 设定而 fork
    from quant_platform.factor.stock_data_builder import _ensure_daily_group_cache

    def _restore_env():
        for k, v in _saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    try:
        if ident_day is None or ident_day.empty:
            logger.error("[minagg] pool task 收到空身份帧 date=%s label=%s "
                         "(父进程 ident 合成失败?)", date, label)
            return []
        # _build_df_from_native 读 NE._base_ns 模块全局(缺省 0 → Time 全解成
        # 1970 → EMPTY_VISIBLE_*)。老链路任务在函数内自设, 本任务同样自设,
        # 不依赖"同 worker 跑过老任务"的副作用(2026-12-17 独立复现踩中)。
        import quant_platform.live_engine.native_engine as NE
        NE._base_ns = pd.Timestamp(date).value
        _ensure_daily_group_cache(ident_day)
        factor_fn, factor_info = _worker_strategy(strategy_path)
        own_files = {k: v for k, v in (files or {}).items() if k[0] in set(codes)}
        # 分片内再按 MINAGG_BATCH_STOCKS 分小批(内存受控, 与收盘档同款)
        batch_n = max(1, _env_int("MINAGG_BATCH_STOCKS", 48))
        rows: List[dict] = []
        n_build_fail = 0
        n_factor_fail = 0
        for i in range(0, len(codes), batch_n):
            dm = {}
            for code in codes[i:i + batch_n]:
                try:
                    sd = _build_stock(code, date, label, ident_day, factor_info, own_files, "shm")
                except Exception:
                    sd = None
                if sd is not None:
                    dm[code] = sd
                else:
                    n_build_fail += 1
            if not dm:
                continue
            try:
                out = factor_fn(dm, list(dm), date, [label])
            except BaseException:
                if n_factor_fail == 0:
                    logger.error("[minagg] pool task 策略调用异常 date=%s label=%s "
                                 "首批 %d 只:", date, label, len(dm), exc_info=True)
                out = {}
                n_factor_fail += 1
            if isinstance(out, dict):
                rows.extend(r for r in out.values() if isinstance(r, dict))
            dm.clear()
        if not rows and (n_build_fail or n_factor_fail):
            logger.warning("[minagg] pool task 空产出 date=%s label=%s codes=%d "
                           "构建失败=%d 策略异常批=%d", date, label, len(codes),
                           n_build_fail, n_factor_fail)
        return rows
    finally:
        _restore_env()


def _minagg_daily_pool_task(args):
    """引擎 pool worker 任务(收盘全天档): 历史模式 [''], 每码 241 行。

    历史模式契约: daily_basic 只允许当日身份列(ID_QI/TS/SECURITY_ID),
    全列会触发 DAILY_TOTAL_MISMATCH。身份帧由父进程算好经 args 传入
    (不读 NE._market_df fork 快照, 同 _minagg_pool_task 的 2026-12-17 教训)。
    worker 内再按 MINAGG_BATCH_STOCKS 分小批调用(内存受控)。
    """
    codes, date, ident_day, files, strategy_path, feature_env = args
    _saved_env = {k: os.environ.get(k) for k in (feature_env or {})}
    for key, val in (feature_env or {}).items():
        os.environ.setdefault(key, val)

    def _restore_env():
        for k, v in _saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    try:
        if ident_day is None or ident_day.empty:
            logger.error("[minagg-daily] pool task 收到空身份帧 date=%s "
                         "(父进程 ident 合成失败?)", date)
            return []
        # 同 _minagg_pool_task: 自设时间基址, 不依赖老任务副作用
        import quant_platform.live_engine.native_engine as NE
        NE._base_ns = pd.Timestamp(date).value
        ident = {c: g[["ID_QI", "TS", "SECURITY_ID"]].reset_index(drop=True)
                 for c, g in ident_day.groupby("_ID_QI_PAD", sort=False)}
        factor_fn, factor_info = _worker_strategy(strategy_path)
        own_files = {k: v for k, v in (files or {}).items() if k[0] in set(codes)}
        batch_n = max(1, _env_int("MINAGG_BATCH_STOCKS", 48))
        rows: List[dict] = []
        for i in range(0, len(codes), batch_n):
            dm = {}
            for code in codes[i:i + batch_n]:
                ident_df = ident.get(code)
                if ident_df is None:
                    continue
                try:
                    sd = _build_stock(code, date, "", ident_df, factor_info, own_files, "shm")
                except Exception:
                    sd = None
                if sd is not None:
                    dm[code] = sd
            if not dm:
                continue
            try:
                out = factor_fn(dm, list(dm), date, [""])
            except BaseException:
                continue
            if isinstance(out, dict):
                for v in out.values():
                    if isinstance(v, dict):
                        rows.extend(r for r in v.values() if isinstance(r, dict))
        return rows
    finally:
        _restore_env()


# ─────────────────────────────────────────────────────────────────
# 时钟点主流程（引擎线程调用）
# ─────────────────────────────────────────────────────────────────

def run_minagg_clock_tick(engine) -> None:
    """每分钟被 "minagg" 调度调用一次；只在时钟命中且过 +481ms 时执行一次。"""
    from .pause_switch import new_factor_paused
    paused, _why = new_factor_paused("minagg")
    if paused:
        return
    clocks = parse_clocks()
    now = datetime.now()
    label = now.strftime("%H%M") + "00"
    if label not in clocks:
        return
    # 黑名单窗口: 老逻辑锁敏感时段不算(整轮持锁不能拖晚 14:50/14:51/15:10),
    # 窗口内的档直接放弃(与正常跳档同语义, 不回补)。
    # 准入保护: 黑名单只拦"开始"拦不住在跑的轮次 —— 窗口开始前, 预计整轮
    # 跑不完(now + 单轮预算 > 窗口开始)的档也不启动, 保证已启动的轮次必然
    # 在窗口开始前放锁。
    lab_min = int(label[:2]) * 60 + int(label[2:4])
    budget_min = _round_budget_secs(engine) / 60.0
    now_min = now.hour * 60 + now.minute + now.second / 60.0
    for a, b in _blackout_windows():
        if a <= lab_min < b:
            logger.info("[minagg] %s 在黑名单窗口 %02d%02d-%02d%02d, 跳过(不与老调仓抢锁)",
                        label, a // 60, a % 60, b // 60, b % 60)
            return
        if lab_min < a and now_min + budget_min > a:
            logger.info("[minagg] %s 距窗口 %02d%02d 不足单轮预算 %.0fs, 跳过(防整轮持锁跨进老调仓)",
                        label, a // 60, a % 60, budget_min * 60)
            return
    td = getattr(engine, "trading_day", "") or now.strftime("%Y%m%d")
    # +481ms 成熟等待: 调度相位若恰好落在分钟头 0.481s 内, 睡到 0.5s 再算
    # (本调度独立线程, 短睡不影响其他调度)。不能直接丢档 —— 否则相位卡在
    # 0.481s 前时该分钟档会整档丢失。
    s = (now - now.replace(second=0, microsecond=0)).total_seconds()
    if s < 0.481:
        time.sleep(0.5 - s)
    if getattr(engine, "_minagg_done_day", "") != td:
        engine._minagg_done = set()
        engine._minagg_done_day = td
    done = getattr(engine, "_minagg_done", None)
    if done is None:
        done = engine._minagg_done = set()
    if label in done:
        return
    if not _RUNNING.acquire(blocking=False):
        if _skip_alert_rate_ok():
            _alert("[minagg] 上一档未完成", f"{td} {label}: 上一时钟点仍在算, 本档跳过(10分钟内不重复告警)")
        logger.info("[minagg] previous clock still running, skip %s %s", td, label)
        return
    try:
        done.add(label)  # 当日该档只跑一次
        t_round = time.time()
        try:
            run_minagg_clock(engine, td, label)
        finally:
            # 记录单轮实测耗时(成功/失败都记) —— 下一档的准入预算用它×1.5,
            # 全市场单轮变慢时黑名单准入自动前移, 不需要人工调参
            engine._minagg_last_round_secs = time.time() - t_round
    finally:
        _RUNNING.release()


def run_minagg_clock(engine, td: str, label: str) -> None:
    t0 = time.time()
    strategy, factor_info = _load_strategy()
    source = os.environ.get("MINAGG_SOURCE", "shm").strip() or "shm"

    out_dir = None
    if getattr(engine, "output_path", None):
        out_dir = Path(str(engine.output_path)) / "minagg-feature"
        out_dir.mkdir(parents=True, exist_ok=True)
        final = out_dir / f"{td}_{label}.parquet"
        if final.is_file():
            logger.info("[minagg] %s 已存在, 跳过(防同股同分钟重复写入)", final.name)
            return
    else:
        final = Path(os.environ.get("MINAGG_WORK_DIR", "/data/quant/minagg")) \
            / td / f"{td}_{label}.parquet"

    # 1. 代码池（整个时钟点只扫一次 shm 目录; 迟入场的新票下一档再算）
    files = None
    if source == "oss":
        from quant_platform.data.api import DataAPI
        api_market = DataAPI(mode="backtest", oss_base_path=td[:4]).get_daily_data(td, "daily_basic")
        codes = _pool_codes(sorted(api_market["ID_QI"].astype(str).str.zfill(6).unique().tolist()))
        if not codes:
            _alert("[minagg] 无票可算", f"{td} {label}: 池过滤后为空")
            logger.error("[minagg] no codes for %s %s", td, label)
            return
        # 注意: 必须先过滤池再加载回放 bundle —— 全市场列表会把整天文件整读进内存
        _replay_init(td, codes, factor_info)
    else:
        from ..data.native_shm_reader import KIND_TICK, scan_shm_dir
        try:
            files = scan_shm_dir(os.environ.get("NATIVE_SHM_DIR", "/data/quant/shm"))
        except Exception:
            logger.error("[minagg] shm 目录扫描失败", exc_info=True)
            files = {}
        codes = _pool_codes(sorted({code for (code, kind) in files if kind == KIND_TICK}))
    if not codes:
        _alert("[minagg] 无票可算", f"{td} {label}: shm 扫描/池过滤后为空")
        logger.error("[minagg] no codes for %s %s", td, label)
        return

    market = getattr(engine, "_market_df", None)
    if market is None or len(market) == 0:
        if source == "oss":
            market = _REPLAY["market"]
        else:
            _alert("[minagg] market_df 为空", f"{td} {label}: 引擎 daily_basic 未就绪")
            logger.error("[minagg] engine._market_df empty")
            return
    # 盘中 T-0 daily_basic 未产出 → 合成当日身份帧(live 契约只要三列身份)
    ident_day = _market_ident_for_day(market, td)
    if ident_day.empty:
        _alert("[minagg] 身份帧为空", f"{td} {label}: 无法从 _market_df 合成当日身份行")
        logger.error("[minagg] ident frame empty for %s %s", td, label)
        return
    from quant_platform.factor.stock_data_builder import _ensure_daily_group_cache
    _ensure_daily_group_cache(ident_day)
    market = ident_day

    lock = getattr(engine, "_compute_lock", None)
    batch_n = max(1, _env_int("MINAGG_BATCH_STOCKS", 48))
    rows: List[dict] = []
    n_none = n_build_fail = 0
    t_batch = t0

    # 池模式(默认, 与老策略同款): 引擎自己的进程池并行分片, 整轮一把
    # _compute_lock —— "老因子整轮算完 → 接着算 min-agg 整轮", 和
    # minute/minute_daily 的轮次互斥完全同模式。分片数默认=引擎 pool
    # worker 数; MINAGG_POOL_WORKERS 可覆盖(0=强制串行, 联调/兜底)。
    pool_workers = _env_int("MINAGG_POOL_WORKERS", -1)
    if pool_workers < 0:
        pool_workers = int(getattr(engine, "n_workers", 0) or 8)
    pool = getattr(engine, "_pool", None)
    if pool_workers > 0 and pool is not None and source != "oss":
        n_shards = max(1, min(pool_workers, len(codes)))
        shards = [codes[i::n_shards] for i in range(n_shards)]
        tasks = [(shard, td, label, ident_day, files, strategy_path_env(), _feature_env_defaults())
                 for shard in shards if shard]
        with (lock if lock is not None else nullcontext()):
            done_tasks = 0
            for part in pool.imap_unordered(_minagg_pool_task, tasks, chunksize=1):
                rows.extend(part)
                done_tasks += 1
                logger.info("[minagg] %s %s 池模式进度 %d/%d 片, 已出 %d 行, %.0fs",
                            td, label, done_tasks, len(tasks), len(rows), time.time() - t0)
        n_none = len(codes) - len(rows)
    else:
        for i in range(0, len(codes), batch_n):
            batch = codes[i:i + batch_n]
            # 与分钟 F_ 计算用同一把锁互斥: 锁内构建+调用, 算完放锁(等价于
            # "分钟因子算完 → 再算这批"; F_ 计算最多等一批)
            with (lock if lock is not None else nullcontext()):
                data_map = {}
                for code in batch:
                    try:
                        sd = _build_stock(code, td, label, market, factor_info, files, source)
                    except Exception as exc:
                        logger.warning("[minagg] %s 构建失败: %s", code, exc)
                        sd = None
                    if sd is not None:
                        data_map[code] = sd
                n_build_fail += len(batch) - len(data_map)
                if not data_map:
                    n_none += len(batch)
                    continue
                try:
                    out = strategy.factor_calculation(data_map, list(data_map), td, [label])
                except BaseException as exc:  # 批间隔离: 一批崩了不让整档陪葬
                    logger.error("[minagg] 批次异常(%d 只): %s", len(data_map), exc)
                    out = {}
                    n_none += len(batch)
            if isinstance(out, dict):
                for code in batch:
                    row = out.get(code)
                    if isinstance(row, dict):
                        rows.append(row)
                    else:
                        n_none += 1
            else:
                n_none += len(batch)
            data_map.clear()
            done_n = min(i + batch_n, len(codes))
            logger.info("[minagg] %s %s 进度 %d/%d 只, 已出 %d 行, 本批 %.1fs",
                        td, label, done_n, len(codes), len(rows), time.time() - t_batch)
            t_batch = time.time()

    elapsed = time.time() - t0
    df = pd.DataFrame(rows)
    if df.empty:
        _alert("[minagg] 时钟点无产出", f"{td} {label}: {len(codes)} 只全部失败/None")
        logger.error("[minagg] %s %s: EMPTY result (%d codes)", td, label, len(codes))
        return
    final.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(final, index=False)
    logger.info("[minagg] %s %s: %d/%d 行 (None=%d 构建失败=%d, 模式=%s), %.0fs -> %s",
                td, label, len(df), len(codes), n_none, n_build_fail,
                "pool" if (pool_workers > 0 and pool is not None and source != "oss") else "serial",
                elapsed, final)

    # OSS: 分钟文件传交易员日前缀(次日 T-1 的来源; FACTOR_OSS_UPLOAD_ENABLED=false
    # 时自动跳过, 测试 pod 安全)
    _upload_v2_minute_oss(df, td, label)

    if len(df) < len(codes) * 0.9:
        _alert("[minagg] 时钟点产出不完整",
               f"{td} {label}: {len(df)}/{len(codes)} 行, {elapsed:.0f}s")
    return


def _upload_v2_minute_oss(df: pd.DataFrame, td: str, label: str) -> None:
    """v2 档位上传到交易员同前缀 eileen_min_agg_batch2/{y}/{ym}/{d}/{td}_{label}.parquet。

    label=HHMMSS 为盘中分钟档, label="daily" 为收盘全天档(15:25, 补齐分钟档
    因盘尾 blackout 缺的 09:30/尾盘/15:00 行 —— eileen 前日 v2 契约要求全天
    含 15:00)。次日 T-1 由 eileen 列目录拼接全部 parquet、按 (ID_QI,TS) 去重
    得到 —— 与交易员离线批的 {d}_s{i}_p{j} 股票分片(8片×4部分, 互不相交)
    同目录同读法, 历史日/实盘日/回补日一个加载器通吃。盘中推理仍读本地
    文件(每分钟落盘即读, 无 OSS 延迟), OSS 只作跨日持久层。"""
    try:
        import io

        import oss2

        if os.environ.get("FACTOR_OSS_UPLOAD_ENABLED", "true").lower() not in {
                "1", "true", "yes", "y", "on"}:
            logger.info("[minagg] OSS 上传已禁用(FACTOR_OSS_UPLOAD_ENABLED), 跳过")
            return
        endpoint = os.environ.get("OSS_ENDPOINT", "")
        ak_id = os.environ.get("OSS_ACCESS_KEY_ID", "")
        ak_secret = os.environ.get("OSS_ACCESS_KEY_SECRET", "")
        bucket_name = os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result")
        if not all([endpoint, ak_id, ak_secret]):
            logger.warning("[minagg] OSS 凭据不全, 跳过上传")
            return
        auth = oss2.Auth(ak_id, ak_secret)
        bucket = oss2.Bucket(auth, endpoint.replace("https://", "").replace("http://", ""),
                             bucket_name)
        key = f"eileen_min_agg_batch2/{td[:4]}/{td[:6]}/{td}/{td}_{label}.parquet"
        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        payload = buf.getvalue()
        bucket.put_object(key, payload)
        logger.info("[minagg] uploaded oss://%s/%s (%d rows, %d bytes)",
                    bucket_name, key, len(df), len(payload))
    except Exception as exc:
        logger.error("[minagg] OSS 上传失败: %s", exc)


def run_minagg_daily(engine) -> None:
    """收盘全天档(默认 15:25, 老 daily 15:10 之后): 历史模式 [''] 算当天
    241 行/只 → minagg-feature。

    本地 minagg-feature/{td}_daily.parquet 全天对账/回放用, 并上传 OSS 同前缀
    (eileen_min_agg_batch2/{y}/{ym}/{d}/{td}_daily.parquet): 盘中分钟文件因
    盘尾 blackout(14:47-15:21) 只到 ~14:46 且缺 09:30 行, 而 eileen(新版包)
    的前日 v2 契约要求"完整全天含 15:00 行" —— 收盘全天档(与交易员离线批
    逐位一致)补齐头尾, 次日 _load_v2_daily 列目录拼接时按 (ID_QI,TS) 去重
    (字典序分钟文件 < _daily, keep=last 以全天档为准, 值相同无副作用)。
    全市场全天档整轮持锁若干分钟 —— 15:25 起跑最坏排队等老 daily 放锁,
    之后无订单敏感窗口。
    """
    from .pause_switch import new_factor_paused
    paused, why = new_factor_paused("minagg_daily")
    if paused:
        logger.warning("[minagg-daily] 新因子已暂停, 收盘全天档跳过(当日不再重试): %s", why)
        return
    t0 = time.time()
    strategy, _ = _load_strategy()
    td = getattr(engine, "trading_day", "")
    if not td:
        logger.error("[minagg-daily] trading_day 为空, 跳过")
        return
    out_dir = Path(str(getattr(engine, "output_path", "") or
                       os.environ.get("MINAGG_WORK_DIR", "/data/quant/minagg"))) / "minagg-feature"
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"{td}_daily.parquet"
    if final.is_file():
        logger.info("[minagg-daily] %s 已存在, 跳过", final.name)
        return

    from ..data.native_shm_reader import KIND_TICK, scan_shm_dir
    try:
        files = scan_shm_dir(os.environ.get("NATIVE_SHM_DIR", "/data/quant/shm"))
    except Exception:
        logger.error("[minagg-daily] shm 目录扫描失败", exc_info=True)
        files = {}
    codes = _pool_codes(sorted({code for (code, kind) in files if kind == KIND_TICK}))
    if not codes:
        _alert("[minagg-daily] 无票可算", f"{td}: shm 扫描/池过滤后为空")
        return

    # 身份帧在父进程算好传给 worker(fork 快照不可靠, 见 _minagg_pool_task 注释)
    market = getattr(engine, "_market_df", None)
    ident_day = _market_ident_for_day(market, td) if market is not None else pd.DataFrame()
    if ident_day.empty:
        _alert("[minagg-daily] 身份帧为空", f"{td}: 无法从 _market_df 合成当日身份行")
        logger.error("[minagg-daily] ident frame empty for %s", td)
        return

    pool_workers = _env_int("MINAGG_POOL_WORKERS", -1)
    if pool_workers < 0:
        pool_workers = int(getattr(engine, "n_workers", 0) or 8)
    pool = getattr(engine, "_pool", None)
    lock = getattr(engine, "_compute_lock", None)
    rows: List[dict] = []
    if pool is not None and pool_workers > 0:
        n_shards = max(1, min(pool_workers, len(codes)))
        shards = [codes[i::n_shards] for i in range(n_shards)]
        tasks = [(shard, td, ident_day, files, strategy_path_env(), _feature_env_defaults())
                 for shard in shards if shard]
        with (lock if lock is not None else nullcontext()):
            done_tasks = 0
            for part in pool.imap_unordered(_minagg_daily_pool_task, tasks, chunksize=1):
                rows.extend(part)
                done_tasks += 1
                logger.info("[minagg-daily] %s 池进度 %d/%d 片, 累计 %d 行, %.0fs",
                            td, done_tasks, len(tasks), len(rows), time.time() - t0)

    elapsed = time.time() - t0
    df = pd.DataFrame(rows)
    if df.empty:
        _alert("[minagg-daily] 无产出", f"{td}: {len(codes)} 只全部失败")
        logger.error("[minagg-daily] %s: EMPTY result (%d codes)", td, len(codes))
        return
    df.to_parquet(final, index=False)
    n_stocks = df["ID_QI"].nunique() if "ID_QI" in df else 0
    logger.info("[minagg-daily] %s: %d 行 / %d 只(应≈241行/只), %.0fs -> %s",
                td, len(df), n_stocks, elapsed, final)
    # 上传收盘全天档(次日 T-1 契约要求全天含 15:00; 分钟文件只到 ~14:46)。
    # 读侧按 (ID_QI,TS) 去重, 与分钟文件/交易员批分片共存不重复计数。
    _upload_v2_minute_oss(df, td, "daily")
    if n_stocks < len(codes) * 0.9:
        _alert("[minagg-daily] 产出不完整", f"{td}: {n_stocks}/{len(codes)} 只, {elapsed:.0f}s")
    elif n_stocks and len(df) / n_stocks < 230:
        _alert("[minagg-daily] 行数异常", f"{td}: {len(df)}行/{n_stocks}只 = "
               f"{len(df) / n_stocks:.0f}行/只(应≈241) —— 建议当日回补全天档")
    return
