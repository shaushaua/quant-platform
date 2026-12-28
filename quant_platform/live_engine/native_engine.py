# -*- coding: utf-8 -*-
"""
Native Engine: reads mmap files from C++ native-mdl-collector.
No pymdl import — data collection is entirely in C++.

Data flow:
    C++ native-mdl-collector → /data/quant/shm/*.mmap
    native_engine → read mmap → build DataFrame → factor computation

Environment variables:
    NATIVE_SHM_DIR         mmap directory (default: /data/quant/shm)
    FACTOR_MODULE          factor module path
    COMPUTE_INTERVAL       compute interval seconds (default: 60)
    FACTOR_OUTPUT_PATH     factor output directory
    FACTOR_WORKERS         number of parallel workers (default: 40)
"""

from __future__ import annotations

import copy
import gc
import hashlib
import importlib
import inspect
import json
import logging
import multiprocessing
import os
import queue
import re
import resource
import shutil
import signal
import struct
import subprocess
import sys
import tarfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from ..core.constants import (
    TICK_COLUMNS, ORDER_COLUMNS, DEAL_COLUMNS,
    MARKET_SH, MARKET_SZ,
)
from ..data.native_shm_reader import (
    NativeShmReader, scan_shm_dir, get_codes, open_all_readers,
    KIND_TICK, KIND_ORDER, KIND_DEAL, COLS_BY_KIND, SHM_HEADER_SIZE, SHM_MAGIC, SHM_VERSION,
)
from ..data.mysql_loader import DailyBasicCache, IdxConsCache
from ..data.oss_loader import OSSDataLoader
from ..factor.base import StockData, StockState
from ..inference.interface import (
    build_trading_universe_df,
    call_inference,
    compute_index_composition,
    compute_trading_universe,
)
from ..strategies.protected_loader import import_strategy_module
from .runtime_utils import (
    _is_trading_hours,
    _time_to_seconds,
    _upload_to_oss,
)
from .pipeline_logger import get_streaming_logger
from .schedule import ComputationSchedule, build_schedules_from_env

logger = logging.getLogger(__name__)

# Execution policy is owned by the engine. The gateway translates this value
# to the broker protocol but does not choose or override the algorithm.
ORDER_EXECUTION_ALGO = "vwap"
# Preserve the legacy idempotency-key component even though price_type is no
# longer sent to the gateway. This prevents a same-day retry across versions
# from producing a different order_id and bypassing gateway deduplication.
ORDER_ID_EXECUTION_MODE = "market"

# Module-level globals: set before fork, inherited by child processes via COW
_factor_fn: Optional[Callable] = None
_factor_info: Dict[str, Any] = {}
_market_df: pd.DataFrame = pd.DataFrame()
_daily_basic_df: pd.DataFrame = pd.DataFrame()
_reader_cache: Dict[str, NativeShmReader] = {}
_strategy_cache: Dict[str, tuple[Callable, Dict[str, Any]]] = {}
_base_ns: int = 0  # pd.Timestamp(trading_day).value, set once per day
_hist_compat_log_count = 0
_hist_compat_log_lock = threading.Lock()


def _drop_limit_up_buy_orders(orders: pd.DataFrame, held_codes: set,
                              latest_prices: dict, limit_prices: dict):
    """推送前剔除"未持有且现价≥涨停价"的买单, 返回 (过滤后订单, 剔除code列表)。

    与全指转换核(positions_to_orders)内置的高涨停闸同口径: 只挡新开仓的
    涨停买入(挂到 expiry 只会打不进), 已持有票的卖出/加仓不挡。
    """
    if orders is None or orders.empty:
        return orders, []
    code_col = "code" if "code" in orders.columns else "_code6"
    drop_mask = []
    dropped = []
    for _, r in orders.iterrows():
        code6 = str(r[code_col]).split(".")[0].zfill(6)
        if str(r.get("side")) != "buy" or code6 in held_codes:
            drop_mask.append(False)
            continue
        lim = limit_prices.get(code6)
        px = float(latest_prices.get(code6, 0) or 0)
        drop_mask.append(bool(lim is not None and float(lim[0]) > 0
                              and px > 0 and px >= float(lim[0])))
        if drop_mask[-1]:
            dropped.append(code6)
    if dropped:
        orders = orders[~pd.Series(drop_mask, index=orders.index)]
    return orders, dropped


def _compact_output_copy(df: pd.DataFrame, decimal_places: int = 6) -> pd.DataFrame:
    """Return an output-only copy with float columns rounded and downcast to float32.

    For parquet: float32 halves column storage vs float64.
    For CSV: round(n) limits decimal digits in text representation.
    """
    float_cols = df.select_dtypes(include=["float64", "float32"]).columns
    if len(float_cols) == 0:
        return df
    out_df = df.copy()
    out_df[float_cols] = out_df[float_cols].round(decimal_places).astype("float32")
    return out_df


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int, minimum: Optional[int] = None) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        logger.warning("[native] invalid %s=%r, fallback to %d", name, raw, default)
        return default
    if minimum is not None and value < minimum:
        logger.warning("[native] invalid %s=%r < %d, fallback to %d", name, raw, minimum, default)
        return default
    return value


def _env_float(name: str, default: float, minimum: Optional[float] = None) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except (TypeError, ValueError):
        logger.warning("[native] invalid %s=%r, fallback to %s", name, raw, default)
        return default
    if not np.isfinite(value) or (minimum is not None and value < minimum):
        logger.warning("[native] invalid %s=%r, fallback to %s", name, raw, default)
        return default
    return value


def _seqnum_stats(df: pd.DataFrame) -> Optional[Dict[str, Any]]:
    if df.empty or "SeqNum" not in df.columns:
        return None
    seq = pd.to_numeric(df["SeqNum"], errors="coerce")
    valid = seq.dropna()
    if valid.empty:
        return {
            "rows": int(len(df)),
            "valid": 0,
            "monotonic": False,
            "head": [],
            "tail": [],
        }
    return {
        "rows": int(len(df)),
        "valid": int(valid.size),
        "monotonic": bool(seq.is_monotonic_increasing),
        "head": [int(x) for x in valid.head(3).tolist()],
        "tail": [int(x) for x in valid.tail(3).tolist()],
    }


def _log_historical_compat_order(
    code: str,
    kind: str,
    before: Optional[Dict[str, Any]],
    after: Optional[Dict[str, Any]],
) -> None:
    if not _env_bool("HIST_COMPAT_ORDER_LOG", True):
        return
    if before is None or after is None:
        return

    limit = _env_int("HIST_COMPAT_ORDER_LOG_LIMIT", 200, minimum=0)
    was_unsorted = not before["monotonic"]
    global _hist_compat_log_count
    with _hist_compat_log_lock:
        if not was_unsorted and _hist_compat_log_count >= limit:
            return
        _hist_compat_log_count += 1

    logger.info(
        "[hist-compat] code=%s kind=%s rows=%d valid_seq=%d "
        "seq_before_monotonic=%s seq_after_monotonic=%s "
        "before_head=%s before_tail=%s after_head=%s after_tail=%s",
        code,
        kind,
        before["rows"],
        before["valid"],
        before["monotonic"],
        after["monotonic"],
        before["head"],
        before["tail"],
        after["head"],
        after["tail"],
    )


def _get_worker_strategy(module_path: str, fallback_info: Optional[Dict[str, Any]] = None) -> tuple[Callable, Dict[str, Any]]:
    """Import/cache a strategy inside the worker process.

    Avoid sending function objects through multiprocessing queues and let
    persistent workers switch between minute/daily strategy modules by task.
    """
    if not module_path:
        if _factor_fn is None:
            raise RuntimeError("factor module is empty and worker has no default factor")
        return _factor_fn, (fallback_info or _factor_info or {})

    cached = _strategy_cache.get(module_path)
    if cached is not None:
        return cached

    mod = import_strategy_module(module_path)
    fn = mod.factor_calculation
    info = getattr(mod, "FACTOR_INFO", getattr(mod, "factor_info", None)) or fallback_info or {}
    _strategy_cache[module_path] = (fn, info)
    return fn, info


# ── DataFrame construction from native mmap ────────────────────────

_tick_columns = TICK_COLUMNS
_order_columns = ORDER_COLUMNS
_deal_columns = DEAL_COLUMNS
_tick_buf_cols = TICK_COLUMNS[2:]
_order_buf_cols = ORDER_COLUMNS[2:]
_deal_buf_cols = DEAL_COLUMNS[2:]
_tick_time_idx = _tick_buf_cols.index('Time')       # 0
_tick_updtime_idx = _tick_buf_cols.index('UpdateTime')  # 1
_deal_time_idx = _deal_buf_cols.index('Time')       # 0
_deal_updtime_idx = _deal_buf_cols.index('UpdateTime')  # 1
_order_time_idx = _order_buf_cols.index('Time')       # 0
_order_updtime_idx = _order_buf_cols.index('UpdateTime')  # 1

# Volume 列在 buf_cols 中的下标（用于实盘 ×100 对齐回测）。
# 历史回测 _restore_oss_precision OSS 还原分支错误地把 Volume ×100
# （Go converter 实际不缩放 Volume，存原始 Int64）。历史因子已基于
# ×100 Volume 训练完毕，实盘必须同比放大，否则 Volume² 类因子差 10000 倍。
# 实盘路径不经过 _restore_oss_precision，所以在这里直接放大。
_tick_volume_idx = [i for i, c in enumerate(_tick_buf_cols) if "Volume" in c]
_order_volume_idx = [i for i, c in enumerate(_order_buf_cols) if "Volume" in c]
_deal_volume_idx = [i for i, c in enumerate(_deal_buf_cols) if "Volume" in c]
_columns_by_kind = {
    KIND_TICK: TICK_COLUMNS,
    KIND_ORDER: ORDER_COLUMNS,
    KIND_DEAL: DEAL_COLUMNS,
}
_kind_names = {
    KIND_TICK: "tick",
    KIND_ORDER: "order",
    KIND_DEAL: "deal",
}
_kind_by_name = {name: kind for kind, name in _kind_names.items()}
_DEFAULT_ARCHIVE_KINDS = ("order", "deal", "tick")
_DEFAULT_POST_CLOSE_ARCHIVE_KINDS = ("order", "deal", "tick")


def _round_price_to_cent_values(values: np.ndarray) -> np.ndarray:
    """Round positive market prices to historical int-cent semantics.

    The historical Go converter stores price columns as integer cents using
    decimal-string half-up rounding.  Live SHM has float64 values, so use a
    positive-price half-up expression instead of np.rint (bankers rounding) to
    avoid 3rd-decimal boundary divergence.
    """
    return np.floor(values * 100.0 + 0.5) / 100.0


def _code_to_id_qi(code: str) -> str:
    """保留：_add_code_key 使用。"""
    return str(code).split(".")[0].zfill(6)


def _add_code_key(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "_ID_QI_PAD" in df.columns:
        return df
    if "ID_QI" in df.columns:
        df = df.copy()
        df["_ID_QI_PAD"] = df["ID_QI"].astype(str).str.split(".").str[0].str.zfill(6)
    elif "TICKER_SYMBOL" in df.columns:
        df = df.copy()
        df["_ID_QI_PAD"] = df["TICKER_SYMBOL"].astype(str).str.split(".").str[0].str.zfill(6)
    return df


def _minute_end_time(now_dt: datetime) -> str:
    """Return minute-boundary end_time to match historical minute slices."""
    return now_dt.replace(second=0, microsecond=0).strftime("%H%M%S")


def _build_df_from_native(reader: NativeShmReader, columns: list,
                          buf_cols: list, time_idx: int, updtime_idx: int,
                          trading_day: str, code: str,
                          volume_idx: Optional[list] = None,
                          historical_compat: bool = False,
                          kind_name: str = "") -> pd.DataFrame:
    """Build DataFrame from native SHM reader.

    性能优化（profile 实测活跃票 104ms→72ms，deal 1.5x 加速）：
    - view_rows: zero-copy mmap, ~0ms
    - 时间转换: 跳过 np.isfinite（SHM 数据无 NaN），view('datetime64[ns]')
               替代 astype（zero-copy），ns<0 后置 mask 为 NaT
    - 整数列: int32 替代 int64（实测 OrderID max≈4600万 << 21亿上限），
              跳过逐列 isfinite，NaN 后置批量修正
    - 价格量化: 只用 >0 mask（跳过 isfinite）
    - SeqNum: 完整单调性检查，异常时在 DataFrame 构造前稳定排序整行
    - insert TradingDay/Code: 标量广播
    """
    arr = reader.view_rows()
    n_rows = arr.shape[0]
    if n_rows == 0:
        return pd.DataFrame()

    # 必须在 DataFrame 及派生列构造前排序整行，否则后续从 arr 回填的
    # 整数列会与已经写入 df 的时间、价格和成交量错位。
    if historical_compat and "SeqNum" in buf_cols and n_rows > 1:
        _seq_idx = buf_cols.index("SeqNum")
        _seq = arr[:, _seq_idx]
        if not np.all(_seq[1:] >= _seq[:-1]):
            logger.warning("[build] %s %s SeqNum not monotonic, sorting", code, kind_name)
            arr = arr[np.argsort(_seq, kind="mergesort")]

    # Zero-copy DataFrame
    df = pd.DataFrame(arr, columns=buf_cols, copy=False)

    # 时间转换：view 替代 astype（zero-copy），ns<0 后置 NaT
    # 注意：必须先 rint→astype(int64) 再加 base_ns，不能在 float64 域相加
    # （1.78e18 + ns 在 float64 下精度不足，差 128ns）
    base_ns = _base_ns
    for _tc_idx in (time_idx, updtime_idx):
        _col_secs = arr[:, _tc_idx]
        _ns = np.rint(_col_secs * 1_000_000_000).astype(np.int64) + base_ns
        _ns[_col_secs < 0] = np.datetime64('NaT').view('i8')
        df[buf_cols[_tc_idx]] = _ns.view('datetime64[ns]')

    if historical_compat:
        # 价格量化：只用 >0 mask（SHM 价格无 NaN）
        for _col_idx, _col_name in enumerate(buf_cols):
            if "Price" in _col_name or "IOPV" in _col_name:
                _v = arr[:, _col_idx]
                _out = _v.copy()
                _m = _out > 0
                _out[_m] = np.floor(_out[_m] * 100 + 0.5) / 100
                df[_col_name] = _out

        # Volume ×100 对齐回测（不能改 arr——view_rows 返回 mmap read-only view）
        if volume_idx:
            for _vi in volume_idx:
                df[buf_cols[_vi]] = arr[:, _vi] * 100.0

        # 整数列：int32 替代 int64（实测 OrderID max≈4600万 << int32 上限 21亿），
        # 跳过逐列 isfinite，NaN 后置批量修正。
        _int_col_names = {"OrderID", "SaleOrderID", "BuyOrderID", "Side",
                          "OrderType", "TradeNum", "Channel", "SeqNum"}
        for _col_idx, _col_name in enumerate(buf_cols):
            if _col_name in _int_col_names:
                _raw = arr[:, _col_idx]
                _ints = _raw.astype(np.int32)
                # NaN 经 astype 变成 INT32_MIN，后置填 0（实测 SHM 无 NaN，此分支几乎不触发）
                _bad = ~np.isfinite(_raw)
                if _bad.any():
                    _ints[_bad] = 0
                df[_col_name] = _ints

    # insert TradingDay/Code（标量广播，避免 np.full object 数组开销）
    df.insert(0, 'TradingDay', trading_day)
    df.insert(1, 'Code', code)
    return df


def _read_native_df_for_worker(path: str, kind: int, code: str, trading_day: str,
                               start_row: int = 0, end_row: Optional[int] = None) -> pd.DataFrame:
    columns = _columns_by_kind[kind]
    reader = NativeShmReader(path)
    try:
        arr = reader.read_rows_from(start_row) if start_row > 0 else reader.read_rows()
    finally:
        reader.close()
    if end_row is not None:
        arr = arr[:max(0, end_row - start_row)]
    if arr.shape[0] == 0:
        return pd.DataFrame()
    buf_cols = columns[2:]
    df = pd.DataFrame(arr, columns=buf_cols, copy=False)
    base_ns = pd.Timestamp(trading_day).value
    _nat_int = np.datetime64('NaT').view('i8')
    for col in ("Time", "UpdateTime"):
        if col in df.columns:
            _secs = df[col].to_numpy()
            _valid = np.isfinite(_secs) & (_secs >= 0)
            _ns = np.full(len(_secs), _nat_int, dtype=np.int64)
            _ns[_valid] = base_ns + np.rint(_secs[_valid] * 1_000_000_000).astype(np.int64)
            df[col] = _ns.astype("datetime64[ns]")
    df.insert(0, "TradingDay", trading_day)
    df.insert(1, "Code", code)
    return df[columns]


# ── Worker function for parallel factor computation ────────────────

def _reader_cache_key(path) -> str:
    if isinstance(path, (list, tuple)):
        return "|".join(str(p) for p in path)
    return str(path)


def _cached_reader(path) -> NativeShmReader:
    key = _reader_cache_key(path)
    reader = _reader_cache.get(key)
    if reader is None:
        reader = NativeShmReader(path)
        _reader_cache[key] = reader
    return reader


_df_build_ms = 0.0
_factor_ms = 0.0
_profile_count = 0


def _compute_code_batch_shm(args):
    """Worker path: build a per-process code batch and call strategy once."""
    global _base_ns, _df_build_ms, _factor_ms, _profile_count
    codes, date_str, end_time, wall_secs, states_snapshot, tick_paths, deal_paths, order_paths, trading_day, factor_module, factor_info, is_daily = args
    results = []
    errors = 0
    build_t0 = time.perf_counter()
    data_map = {}
    try:
        _base_ns = pd.Timestamp(trading_day).value
        factor_fn, active_factor_info = _get_worker_strategy(factor_module, factor_info)
        from ..factor.stock_data_builder import build_stock_data, _ensure_daily_group_cache

        # Parent normally pre-warms this before forking the pool. Keep a cheap
        # fallback for inline execution or old workers created before pre-warm.
        if not _market_df.empty and not hasattr(_market_df, "_group_cache"):
            _ensure_daily_group_cache(_market_df)

        need_tick = active_factor_info.get("need_l1_tick", True)
        need_deal = active_factor_info.get("need_l2_deal", True)
        need_order = active_factor_info.get("need_l2_order", False)

        for code in codes:
            try:
                tick_path = tick_paths.get(code, "")
                deal_path = deal_paths.get(code, "")
                order_path = order_paths.get(code, "")
                tick_df = (
                    _build_df_from_native(_cached_reader(tick_path), _tick_columns, _tick_buf_cols, _tick_time_idx, _tick_updtime_idx, trading_day, code, _tick_volume_idx, True, "tick")
                    if tick_path and need_tick
                    else pd.DataFrame()
                )
                deal_df = (
                    _build_df_from_native(_cached_reader(deal_path), _deal_columns, _deal_buf_cols, _deal_time_idx, _deal_updtime_idx, trading_day, code, _deal_volume_idx, True, "deal")
                    if deal_path and need_deal
                    else pd.DataFrame()
                )
                order_df = (
                    _build_df_from_native(_cached_reader(order_path), _order_columns, _order_buf_cols, _order_time_idx, _order_updtime_idx, trading_day, code, _order_volume_idx, True, "order")
                    if order_path and need_order
                    else pd.DataFrame()
                )
                data_map[code] = build_stock_data(
                    code=code, date=date_str, end_time=end_time,
                    tick_df=tick_df, deal_df=deal_df, order_df=order_df,
                    market_df=_market_df,
                    daily_basic_df=_market_df,
                    factor_info=active_factor_info,
                    state=states_snapshot.get(code),
                    validate=True,
                )
            except Exception as exc:
                logger.warning("[%s] build StockData failed: %s", code, exc)
                errors += 1

        build_ms = (time.perf_counter() - build_t0) * 1000
        factor_t0 = time.perf_counter()
        requested_codes = list(data_map.keys())

        from ..factor.engine import (
            _flatten_factor_result,
            _normalize_multi_code_batch_results,
        )

        # DAILY_USE_MULTI_CODE: when true, daily schedule uses the multi-code
        # batch protocol (factor_fn(data_map, codes, date, [end_time])) instead
        # of the legacy single-code loop. Required for strategies like V2 that
        # only expose the batch entry point.
        daily_multicode = _env_bool("DAILY_USE_MULTI_CODE", False)
        if is_daily and not daily_multicode:
            returned_codes = set()
            for code, stock_data in data_map.items():
                try:
                    raw_one = factor_fn(stock_data, code, date_str, end_time)
                except Exception as exc:
                    logger.warning("[%s] daily factor_calculation failed: %s", code, exc)
                    errors += 1
                    continue
                rows = _flatten_factor_result(raw_one)
                if not rows:
                    continue
                returned_codes.add(code)
                results.extend(rows)

            factor_ms = (time.perf_counter() - factor_t0) * 1000
            missing = set(data_map.keys()) - returned_codes
            if missing:
                logger.info("[daily] missing results for %d/%d codes", len(missing), len(data_map))
            _df_build_ms += build_ms
            _factor_ms += factor_ms
            _profile_count += 1
            data_map.clear()
            return results, errors, build_ms, factor_ms, None

        raw = factor_fn(data_map, requested_codes, date_str, [end_time]) if data_map else {}
        factor_ms = (time.perf_counter() - factor_t0) * 1000
        try:
            normalized = _normalize_multi_code_batch_results(
                requested_codes, [end_time], raw)
        except Exception as exc:
            normalized = None
            logger.warning("[batch] normalize result failed: %s", exc)

        if normalized is None:
            return results, len(codes), build_ms, factor_ms, (
                f"batch result protocol mismatch: got {type(raw).__name__}"
            )

        returned_codes = set()
        for code, et_map in normalized.items():
            rows = _flatten_factor_result(et_map.get(end_time))
            if not rows:
                continue
            returned_codes.add(code)
            state = states_snapshot.get(code)
            data_latency_ms = None
            if state and state.last_market_time:
                market_secs = _time_to_seconds(state.last_market_time)
                if market_secs > 0:
                    candidate = round((wall_secs - market_secs) * 1000, 1)
                    if abs(candidate) < 600_000:
                        data_latency_ms = candidate
            for res in rows:
                if data_latency_ms is not None:
                    res["data_latency_ms"] = data_latency_ms
                results.append(res)

        missing = set(data_map.keys()) - returned_codes
        if missing:
            logger.info("[batch] missing results for %d/%d codes", len(missing), len(data_map))

        _df_build_ms += build_ms
        _factor_ms += factor_ms
        _profile_count += len(codes)
        if _profile_count and _profile_count % 1000 < len(codes):
            logger.info("[profile] worker=%s stocks=%d build=%.1fms factor=%.1fms total=%.1fms",
                        multiprocessing.current_process().name, _profile_count,
                        _df_build_ms / max(_profile_count, 1),
                        _factor_ms / max(_profile_count, 1),
                        (_df_build_ms + _factor_ms) / max(_profile_count, 1))

        data_map.clear()
        return results, errors, build_ms, factor_ms, None
    except Exception as exc:
        data_map.clear()
        return results, len(codes), (time.perf_counter() - build_t0) * 1000, 0.0, str(exc)


# ── Native Engine ──────────────────────────────────────────────────

class NativeEngine:
    """Production engine that reads C++ mmap files for factor computation."""

    def __init__(self):
        self.shm_dir = os.environ.get("NATIVE_SHM_DIR", "/data/quant/shm")
        self.compute_interval = int(os.environ.get("COMPUTE_INTERVAL", "60"))
        self.factor_module = os.environ.get("FACTOR_MODULE", "")
        self.daily_factor_module = os.environ.get("DAILY_FACTOR_MODULE", "")
        self._daily_factor_fn: Optional[Callable] = None
        self.factor_output_path = os.environ.get("FACTOR_OUTPUT_PATH", "/data/factors")
        self.output_path = Path(self.factor_output_path) if self.factor_output_path else None
        self.n_workers = int(os.environ.get("FACTOR_WORKERS", "40"))
        self.trading_day: str = ""
        self._pool: Optional[multiprocessing.Pool] = None
        self._daily_cache: Optional[DailyBasicCache] = None
        self._daily_limit_prices: Dict[str, Tuple[float, float]] = {}
        self._open_position_limit_prices_ready = False
        self._idx_cons_cache: Optional[IdxConsCache] = None
        self._idx_cons_df: pd.DataFrame = pd.DataFrame()
        self._trading_universe_df: Optional[pd.DataFrame] = None
        self.trading_universe_fn: Optional[Callable] = None
        self._states: Dict[str, StockState] = {}
        self.factor_calculation: Optional[Callable] = None
        self.factor_info: Dict[str, Any] = {}
        self._daily_factor_info: Dict[str, Any] = {}
        # Capture strategy.end_times so live passes the same end_time as backtest
        # (worker_entrypoint.py reads getattr(strategy, "end_times", None)).
        # Without this, daily output columns diverge: backtest emits F_<hash>_150000
        # while live emits F_<hash> (no suffix).
        self._factor_end_times: list = []
        self._daily_end_times: list = []
        self.outfun: Optional[Callable] = None
        self.inference_fn: Optional[Callable] = None
        self.portfolio_context_fn: Optional[Callable] = None
        self._order_queue: Optional[multiprocessing.Queue] = None
        self._order_process: Optional[multiprocessing.Process] = None
        self._prev_day_factors: Optional[pd.DataFrame] = None
        self._prev_valid_rate: Optional[float] = None
        # daily_position(14:50) 现算的日频因子, 内存直传给 14:51 的
        # csi2000_position —— 不再走落盘回读(2026-11-10 实锤: minute 调度
        # 亚秒级重写同名 csv 的竞态让 2000 尾盘调仓硬失败)。
        self._daily_position_factors: Optional[pd.DataFrame] = None
        # open_position target cache, normally calculated after the 9:25 call
        # auction and consumed by the 9:30 order trigger.
        self._open_position_cache: Optional[pd.DataFrame] = None
        self._open_position_cache_lock = threading.Lock()
        # Generation counter: invalidation increments it so a stale calculation
        # cannot publish targets that a later trigger might consume twice.
        self._open_position_cache_generation: int = 0
        self._schedules: list = []  # List[ComputationSchedule]
        self._last_codes: List[str] = []
        self._last_compute: float = 0.0
        self._data_flush_interval: float = float(os.environ.get("DATA_FLUSH_INTERVAL", "0.01"))
        self._round_count: int = 0
        self._st_code6_set: Optional[set] = None  # ST/*ST/退市代码集合，缓存避免每轮扫描
        self._raw_archive_enabled = _env_bool("RAW_DATA_ARCHIVE_ENABLED", True)
        self._archive_interval = int(os.environ.get("ARCHIVE_INTERVAL", "300"))
        self._disk_output_dir = Path(os.environ.get("COLLECTOR_DISK_OUTPUT", "/data/collector_output"))
        self._archive_offsets: Dict[Tuple[str, int], int] = {}
        self._archive_offsets_loaded_day: str = ""
        self._archive_code_map_cache: Optional[Tuple[str, pd.DataFrame]] = None
        self._disk_chunk_idx: Dict[str, int] = {}
        self._uploaded_today = False           # parquet 归档是否已上传
        self._shm_uploaded_today = False       # SHM raw 包是否已上传（独立跟踪，失败可重试）
        self._raw_archive_wait_daily_done = False
        self._post_close_daily_done = threading.Event()
        self._stopped = False
        self._archive_thread: Optional[threading.Thread] = None
        self._compute_lock = threading.Lock()
        self._compute_running = False
        self._open_position_running = threading.Event()
        # 外挂指数产品注册表(INDEX_PRODUCTS, 见 product_registry): 每产品
        # 一份 IndexProduct(基准/broker/账户/输出目录全部配置化)。
        # 上新产品(如中证1000)只加 env, 引擎按注册表循环, 零代码改动。
        from ..inference.product_registry import load_products_from_env
        self._index_specs = load_products_from_env()
        self._index_products: dict = {}   # slug → IndexProduct(懒构造缓存)
        # open_precompute(9:1x)预计算的各产品建仓 targets, 9:3x 一次性消费
        self._index_open_targets: Dict[str, Optional[pd.DataFrame]] = {
            slug: None for slug in self._index_specs}
        # auction_fetch(9:26)取的集合竞价价(code6 → price), 9:30 推单前
        # 涨停过滤用; 为空 = 过滤降级, 直接推(调仓优先于过滤)
        self._auction_prices: dict = {}
        # 9:26 预建的各产品订单包(剔除/重分配/差额/资金预检全过),
        # 9:30 一次性推送; None = 预检未跑/失败, 9:30 走现场路径
        self._index_preflight_orders: Dict[str, Optional[pd.DataFrame]] = {
            slug: None for slug in self._index_specs}
        self._state_offsets: Dict[Tuple[str, int], int] = {}
        self._main_readers: Dict[str, NativeShmReader] = {}
        # _cached_shm_files was removed — SHM files are created lazily by the
        # collector, so every cycle must re-scan to pick up new stocks.
        self._sync_warn_ts: Dict[Any, float] = {}  # rate-limited warning log

    def _index_product(self, slug: str):
        """按 slug 取 IndexProduct 实例(懒构造, broker 在首次使用时建)。"""
        from ..inference.index_product import IndexProduct
        prod = self._index_products.get(slug)
        if prod is None:
            spec = self._index_specs[slug]
            prod = IndexProduct(spec)
            self._index_products[slug] = prod
        return prod

    @staticmethod
    def _parse_archive_kinds(raw: Optional[str], default: Tuple[str, ...]) -> Tuple[str, ...]:
        if not raw:
            return default
        kinds: List[str] = []
        for item in raw.split(","):
            name = item.strip().lower()
            if not name:
                continue
            if name not in _kind_by_name:
                logger.warning("[native-archive] ignore unsupported archive kind: %s", name)
                continue
            if name not in kinds:
                kinds.append(name)
        return tuple(kinds) or default

    def _archive_marker_path(self, name: str) -> Path:
        return self._disk_output_dir / self.trading_day / f"{name}.done"

    def _archive_marker_done(self, name: str) -> bool:
        try:
            return self._archive_marker_path(name).exists()
        except Exception:
            return False

    def _mark_archive_done(self, name: str) -> None:
        marker = self._archive_marker_path(name)
        try:
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text(datetime.now().isoformat(), encoding="utf-8")
        except Exception as exc:
            logger.warning("[native-archive] write marker %s failed: %s", marker, exc)

    def _init_pool(self) -> None:
        """Create persistent worker pool."""
        if self._pool is not None:
            return
        logger.info("[native] creating persistent pool with %d workers", self.n_workers)
        self._pool = multiprocessing.Pool(
            processes=self.n_workers,
            maxtasksperchild=None,
            initializer=_worker_init,
            initargs=(self.factor_module, self._daily_basic_df, self._market_df, self.factor_info),
        )

    def _init_order_worker(self) -> None:
        """Start a persistent order gateway push worker when configured."""
        if self._order_process is not None or not _order_push_configured():
            return
        maxsize = int(os.environ.get("ORDER_QUEUE_MAXSIZE", "32"))
        self._order_queue = multiprocessing.Queue(maxsize=maxsize)
        self._order_process = multiprocessing.Process(
            target=_order_worker_loop,
            args=(self._order_queue,),
            name="order-gateway-worker",
        )
        self._order_process.start()
        logger.info("[order-gateway] started persistent worker pid=%d", self._order_process.pid)

    def _stop_order_worker(self) -> None:
        """Stop the persistent order gateway push worker."""
        if self._order_queue is not None:
            try:
                self._order_queue.put_nowait(None)
            except Exception:
                pass
        if self._order_process is not None:
            self._order_process.join(timeout=10)
            if self._order_process.is_alive():
                logger.warning("[order-gateway] worker did not stop in time; terminating")
                self._order_process.terminate()
                self._order_process.join(timeout=5)
        self._order_queue = None
        self._order_process = None

    def _release_pool(self) -> None:
        """Release factor workers before memory-heavy post-close archive upload."""
        with self._compute_lock:
            if self._pool is None:
                return
            logger.info("[native] releasing factor pool")
            self._pool.close()
            self._pool.join()
            self._pool = None
            gc.collect()

    def _load_daily_basic(self) -> None:
        """Load daily basic data, market_count 跟随策略 FACTOR_INFO.market_count.

        策略 .so 改 market_count 时引擎自动跟随，无需同步改 k8s env。
        优先级：
          1. 扫描 FACTOR_MODULE + DAILY_FACTOR_MODULE 的 FACTOR_INFO.market_count，取 max
          2. 策略没声明或读取失败 → DAILY_BASIC_MARKET_COUNT env 兜底
          3. 都没 → 1 天
        """
        market_count = 1
        # 1. 从策略 factor_info 读
        strategy_modules = [m for m in (self.factor_module, self.daily_factor_module) if m]
        resolved_from_strategy = False
        for mod_path in strategy_modules:
            try:
                mod = import_strategy_module(mod_path)
                fi = getattr(mod, "FACTOR_INFO", getattr(mod, "factor_info", {})) or {}
                mc = int(fi.get("market_count", 1))
                if mc > market_count:
                    market_count = mc
                resolved_from_strategy = True
            except Exception as exc:
                logger.warning("[native] failed to read market_count from %s: %s", mod_path, exc)
        # 2. 策略没读到 → env 兜底
        if not resolved_from_strategy and "DAILY_BASIC_MARKET_COUNT" in os.environ:
            try:
                market_count = int(os.environ["DAILY_BASIC_MARKET_COUNT"])
            except Exception:
                pass
        logger.info("[native] daily_basic market_count=%d (from=%s)",
                    market_count,
                    "strategy" if resolved_from_strategy else
                    ("env" if "DAILY_BASIC_MARKET_COUNT" in os.environ else "default"))

        self._daily_cache = DailyBasicCache(market_count=market_count)
        # 初始化 OSS loader 并传给 cache (优先 OSS,fallback MySQL)
        oss_loader = None
        if os.environ.get("OSS_ACCESS_KEY_ID") and os.environ.get("OSS_ACCESS_KEY_SECRET"):
            try:
                oss_loader = OSSDataLoader()
                self._daily_cache._oss_loader = oss_loader
            except Exception as exc:
                logger.warning(
                    "[native] OSSDataLoader init failed in _load_daily_basic (MySQL fallback): %s",
                    exc,
                )
        # 走 OSS-first 路径
        self._daily_cache.load(self.trading_day)
        market_df = self._daily_cache.get_daily_basic()
        market_df = _add_code_key(market_df)
        try:
            from ..factor.stock_data_builder import _ensure_daily_group_cache
            groups = _ensure_daily_group_cache(market_df)
            if groups is not None:
                logger.info("[native] daily_basic group cache prewarmed: %d codes", len(groups))
        except Exception as exc:
            logger.warning("[native] daily_basic group cache prewarm failed: %s", exc)
        self._market_df = market_df
        # daily_basic 刷新后重置 ST 缓存，下轮因子计算时重建
        self._st_code6_set = None

        if not market_df.empty and "_date" in market_df.columns:
            date_values = market_df["_date"].astype(str).str.replace("-", "", regex=False)
            today_mask = date_values == self.trading_day
            self._daily_basic_df = market_df[today_mask].reset_index(drop=True)
            if self._daily_basic_df.empty:
                latest_date = date_values.max()
                logger.warning(
                    "[native] daily_basic has no rows for trading_day=%s, using latest date=%s as fallback",
                    self.trading_day, latest_date,
                )
                self._daily_basic_df = market_df[date_values == latest_date].reset_index(drop=True)
        else:
            self._daily_basic_df = market_df
        try:
            from ..factor.stock_data_builder import _ensure_daily_group_cache
            _ensure_daily_group_cache(self._daily_basic_df)
        except Exception as exc:
            logger.debug("[native] daily_basic day-slice group cache prewarm failed: %s", exc)

        logger.info(
            "[native] daily_basic: %d stocks, market: %d entries, market_count=%d",
            len(self._daily_basic_df), len(self._market_df), market_count,
        )

    def _load_daily_limit_prices(self) -> bool:
        """Load exact daily limit prices from MySQL ``mkt_limit`` once.

        Shanghai L2 tick messages may report HighLimitPrice/LowLimitPrice as
        zero. The daily table is the authoritative fallback and already
        accounts for ST, ChiNext/STAR, IPO and other board-specific rules.
        Realtime tick limit fields are used only when this table has no value.
        """
        self._daily_limit_prices = {}
        self._open_position_limit_prices_ready = False
        loader = getattr(self._daily_cache, "loader", None)
        if loader is None or not self.trading_day:
            logger.warning("[native] daily limit prices unavailable: loader/day missing")
            return False
        try:
            prices = loader.get_limit_prices(self.trading_day)
            for code, item in prices.items():
                high_limit = float(getattr(item, "high_limit", 0.0) or 0.0)
                low_limit = float(getattr(item, "low_limit", 0.0) or 0.0)
                if high_limit > 0 or low_limit > 0:
                    self._daily_limit_prices[str(code)] = (high_limit, low_limit)
            logger.info(
                "[native] loaded daily limit prices: trading_day=%s codes=%d",
                self.trading_day, len(self._daily_limit_prices),
            )
            self._open_position_limit_prices_ready = bool(self._daily_limit_prices)
            return self._open_position_limit_prices_ready
        except Exception as exc:
            logger.error("[native] daily limit price load failed: %s", exc)
            return False

    def _ensure_open_position_limit_prices(self) -> bool:
        """Ensure limit prices are ready before open-position target conversion."""
        if self._open_position_limit_prices_ready and self._daily_limit_prices:
            return True
        retries = _env_int("OPEN_POSITION_LIMIT_PRICE_LOAD_RETRIES", 3, minimum=1)
        delay = _env_float(
            "OPEN_POSITION_LIMIT_PRICE_LOAD_RETRY_DELAY", 2.0, minimum=0.0)
        for attempt in range(retries):
            if self._load_daily_limit_prices():
                if attempt > 0:
                    logger.info(
                        "[limit-prices] daily limits ready after retry %d/%d",
                        attempt + 1, retries,
                    )
                return True
            if attempt < retries - 1:
                logger.warning(
                    "[limit-prices] daily limits unavailable, retry %d/%d in %.0fs",
                    attempt + 1, retries, delay,
                )
                time.sleep(delay)
        logger.error(
            "[limit-prices] daily limits unavailable after %d attempts; "
            "codes without a limit threshold will continue without limit-up filtering",
            retries,
        )
        return False

    def _one_time_close_on_startup(self) -> None:
        """Flatten all broker holdings once per trading day.

        Triggered by env ONE_TIME_CLOSE_ON_STARTUP=1. Idempotent via
        date-stamped flag file. Spawns a daemon thread that sleeps until
        ONE_TIME_CLOSE_TRIGGER_TIME (default 09:15) then pulls broker
        positions and pushes sell orders — pod may boot before broker ATX
        is open, so the actual push is deferred to trading hours.
        Used for sim reset only; production should leave this off.
        """
        if os.environ.get("ONE_TIME_CLOSE_ON_STARTUP", "0") != "1":
            return
        if self.portfolio_context_fn is None:
            logger.warning("[one-time-close] portfolio_context_fn not loaded, skip")
            return
        trigger = os.environ.get("ONE_TIME_CLOSE_TRIGGER_TIME", "09:15")
        try:
            hh, mm = (int(x) for x in trigger.split(":"))
        except Exception:
            logger.warning("[one-time-close] bad ONE_TIME_CLOSE_TRIGGER_TIME=%r, using 09:15", trigger)
            hh, mm = 9, 15
        flag = f"/data/factors/{self.trading_day}_close_done.flag"
        if os.path.exists(flag):
            logger.info("[one-time-close] already done today (flag=%s), skip", flag)
            return

        def _run() -> None:
            # Sleep until trigger time today
            now = datetime.now()
            target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            wait_secs = (target - now).total_seconds()
            if wait_secs > 0:
                logger.info("[one-time-close] scheduled at %02d:%02d, waiting %.0fs",
                            hh, mm, wait_secs)
                time.sleep(wait_secs)
            elif wait_secs < -600:
                # Already past trigger by >10 min — likely late pod boot.
                # Still attempt; broker may still be open.
                logger.info("[one-time-close] trigger %02d:%02d already passed by %.0fs, running now",
                            hh, mm, -wait_secs)
            try:
                ctx = self.portfolio_context_fn(self.trading_day, f"{hh:02d}{mm:02d}00")
            except Exception as exc:
                logger.error("[one-time-close] portfolio_context failed: %s", exc)
                return
            positions = getattr(ctx, "positions", None)
            if positions is None or positions.empty:
                logger.info("[one-time-close] no holdings, nothing to flatten")
                _write_close_flag(flag)
                return
            if "available_volume" not in positions.columns:
                logger.error("[one-time-close] positions missing available_volume: %s",
                             list(positions.columns))
                return
            sellable = positions[positions["available_volume"].astype(int) > 0]
            if sellable.empty:
                logger.info("[one-time-close] %d holdings but 0 available (T+1 lock)",
                            len(positions))
                _write_close_flag(flag)
                return
            orders = pd.DataFrame({
                "code": sellable["code"].astype(str).values,
                "side": "sell",
                "volume": sellable["available_volume"].astype(int).values,
                "price_type": "latest",
                "strategy": "one_time_close",
                "note": f"one_time_close_{self.trading_day}_{hh:02d}{mm:02d}00",
            })
            csv_path = f"/data/factors/{self.trading_day}_{hh:02d}{mm:02d}00_close_orders.csv"
            orders.to_csv(csv_path, index=False)
            logger.info("[one-time-close] sellable=%d/%d, total_shares=%d, csv=%s",
                        len(orders), len(positions), int(orders["volume"].sum()), csv_path)
            try:
                _push_to_order_gateway(orders, self.trading_day, f"{hh:02d}{mm:02d}00")
                _write_close_flag(flag)
                logger.info("[one-time-close] flatten pushed, flag written")
            except Exception as exc:
                logger.error("[one-time-close] push failed: %s", exc)

        t = threading.Thread(target=_run, name="one-time-close", daemon=True)
        t.start()
        logger.info("[one-time-close] daemon thread started, trigger=%02d:%02d", hh, mm)

    def _load_prev_day_factors(self) -> None:
        """Load previous trading day's factor output for inference.
        Priority: OSS daily result > local CSV fallback.
        """
        # Try OSS first
        oss_df = self._load_prev_day_from_oss()
        if oss_df is not None:
            self._prev_day_factors = oss_df
            return

        # Fallback: local CSV
        if self.output_path is None:
            return
        prev_dir = self.output_path
        if not prev_dir.exists():
            return
        prev_csvs = sorted(
            [f for f in prev_dir.glob("*.csv")
             if not f.name.endswith("_positions.csv")],
            key=lambda f: f.name,
            reverse=True,
        )
        today_prefix = self.trading_day + "_"
        prev_csvs = [f for f in prev_csvs if not f.name.startswith(today_prefix)]
        # Prefer daily CSV
        daily_csvs = [f for f in prev_csvs if f.name.endswith("_daily.csv")]
        target = daily_csvs[0] if daily_csvs else (prev_csvs[0] if prev_csvs else None)
        if target:
            try:
                self._prev_day_factors = pd.read_csv(target)
                logger.info("[native] loaded prev day factors from local: %s (%d rows)",
                            target.name, len(self._prev_day_factors))
            except Exception as exc:
                logger.warning("[native] failed to load prev day factors: %s", exc)

    def _load_prev_day_from_oss(self) -> Optional[pd.DataFrame]:
        """Load the latest available daily factor result from OSS live-factors.

        Strategy: list ``{prefix}/{YYYY}/{YYYYMM}/`` (current month first, up
        to 4 months back), enumerate date folders, and pick the newest date
        strictly before today that has ``daily-feature/daily.parquet``.

        Robust to weekends/holidays and OOM gaps: takes the most recent
        successful daily run instead of guessing T-1..T-5 calendar dates.
        Falls back to legacy ``daily.json`` if no parquet exists.
        """
        try:
            import io as _io
            import oss2
            import re as _re
            endpoint = os.environ.get("OSS_ENDPOINT", "")
            ak_id = os.environ.get("OSS_ACCESS_KEY_ID", "")
            ak_secret = os.environ.get("OSS_ACCESS_KEY_SECRET", "")
            if not all([endpoint, ak_id, ak_secret]):
                return None
            prefix = os.environ.get("OSS_LIVE_PREFIX", "live-factors")
            bucket_name = os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result")
            auth = oss2.Auth(ak_id, ak_secret)
            ep = endpoint.replace("https://", "").replace("http://", "")
            bucket = oss2.Bucket(auth, ep, bucket_name)

            today = datetime.strptime(self.trading_day, "%Y%m%d")
            # Walk year-month prefixes from current month backwards (up to 4 months)
            ym_candidates: list[str] = []
            cur = today.replace(day=1)
            for _ in range(4):
                ym_candidates.append(cur.strftime("%Y%m"))
                if cur.month == 1:
                    cur = cur.replace(year=cur.year - 1, month=12)
                else:
                    cur = cur.replace(month=cur.month - 1)

            date_re = _re.compile(r"^(\d{8})/?$")
            tried_dates: list[str] = []
            for ym in ym_candidates:
                year = ym[:4]
                list_prefix = f"{prefix}/{year}/{ym}/"
                try:
                    it = oss2.ObjectIterator(bucket, prefix=list_prefix, delimiter="/")
                    dates_found: list[str] = []
                    for obj in it:
                        name = obj.key[len(list_prefix):]
                        m = date_re.match(name)
                        if m:
                            dates_found.append(m.group(1))
                except Exception as exc:
                    logger.warning("[native] OSS list %s failed: %s", list_prefix, exc)
                    continue
                # Only consider dates strictly before today (don't reuse today's run)
                dates_found = [d for d in dates_found if d < self.trading_day]
                dates_found.sort(reverse=True)
                for date_str in dates_found:
                    tried_dates.append(date_str)
                    base = f"{prefix}/{date_str[:4]}/{date_str[:6]}/{date_str}"
                    candidates = [
                        f"{base}/daily-feature/daily.parquet",
                        f"{base}/daily.parquet",
                        f"{base}/daily.json",
                    ]
                    for key in candidates:
                        try:
                            payload = bucket.get_object(key)
                            buf = payload.read()
                            if key.endswith(".parquet"):
                                df = pd.read_parquet(_io.BytesIO(buf))
                            else:
                                import json as _json
                                df = pd.DataFrame(_json.loads(buf))
                            if df is not None and not df.empty:
                                logger.info(
                                    "[native] loaded latest daily factors from OSS: "
                                    "%s (date=%s, %d rows, tried=%s)",
                                    key, date_str, len(df), tried_dates[:5])
                                return df
                        except oss2.exceptions.NoSuchKey:
                            continue
                        except Exception:
                            continue
            logger.info(
                "[native] no daily factor result found on OSS "
                "(searched months=%s, dates_seen=%s)", ym_candidates, tried_dates[:10])
        except Exception as exc:
            logger.warning("[native] OSS prev day load failed: %s", exc)
        return None

    def _load_idx_cons(self) -> None:
        """Load index constituent data at startup.

        优先使用 IDX_CONS_CODES (TICKER 代码如 "000300,000905"),
        向后兼容 IDX_CONS_IDS (SECURITY_ID 数字)。
        数据源优先级:OSS composition.parquet > MySQL 直查(含日期)。
        """
        codes_str = os.environ.get("IDX_CONS_CODES", "")
        if not codes_str:
            # 向后兼容:把 IDX_CONS_IDS 映射回 TICKER
            legacy_ids = os.environ.get("IDX_CONS_IDS", "")
            codes_str = self._legacy_ids_to_codes(legacy_ids)

        codes = [s.strip() for s in codes_str.split(",") if s.strip()]
        if not codes:
            logger.warning(
                "[native] IDX_CONS_CODES / IDX_CONS_IDS 均未配置,跳过 idx_cons 加载"
            )
            return

        # 懒加载 OSSDataLoader (读取 composition.parquet 优先,失败 fallback MySQL)
        oss_loader = None
        if os.environ.get("OSS_ACCESS_KEY_ID") and os.environ.get("OSS_ACCESS_KEY_SECRET"):
            try:
                oss_loader = OSSDataLoader()
            except Exception as exc:
                logger.warning("[native] OSSDataLoader init failed (MySQL fallback): %s", exc)

        self._idx_cons_cache = IdxConsCache(
            index_codes=codes,
            oss_loader=oss_loader,
        )
        # 启动时预加载当天数据(填充缓存,避免首轮推理时延迟)
        self._idx_cons_df = self._idx_cons_cache.get_by_date(self.trading_day)
        logger.info(
            "[native] idx_cons: %d rows loaded for trading_day=%s (codes=%s)",
            len(self._idx_cons_df), self.trading_day, codes,
        )

    @staticmethod
    def _legacy_ids_to_codes(ids: str) -> str:
        """IDX_CONS_IDS(SECURITY_ID) → IDX_CONS_CODES(TICKER) 映射,向后兼容。

        1782=沪深300, 2103=中证500, 33736=中证1000,
        3800=中证全指, 1200245=中证2000
        """
        if not ids:
            return ""
        mapping = {
            "1782": "000300",
            "2103": "000905",
            "33736": "000852",
            "3800": "000985",
            "1200245": "932000",
        }
        out = []
        for s in ids.split(","):
            s = s.strip()
            if s and s in mapping:
                out.append(mapping[s])
        return ",".join(out)

    @staticmethod
    def _path_key(path) -> str:
        if isinstance(path, (list, tuple)):
            return "|".join(str(p) for p in path)
        return str(path)

    @staticmethod
    def _offset_path_key(path) -> str:
        if isinstance(path, (list, tuple)):
            # Offsets are keyed by part0 only.  When part001 appears later, the
            # logical stream grows but the offset identity must stay stable;
            # otherwise state/archive readers would replay part0.
            return str(path[0]) if path else ""
        return str(path)

    def _filter_st_codes(self, codes: list) -> list:
        """过滤 ST/*ST/退市股票，不参与因子计算。

        判定规则：当天 daily_basic 的 SEC_SHORT_NAME 含 "ST"（含 *ST）或 "退"。
        必须用当天数据（_daily_basic_df），而非历史窗口 _market_df——
        摘帽的股票当天 SEC_SHORT_NAME 已不含 ST，但历史快照里还有，
        用 _market_df 会误排摘帽股。
        all_codes 格式 "000001.XSHE"，取前 6 位匹配 _ID_QI_PAD。
        """
        # 优先用当天 daily_basic；若为空（首日加载/数据延迟）回退到 _market_df
        mdf = self._daily_basic_df if self._daily_basic_df is not None and not self._daily_basic_df.empty else self._market_df
        if mdf is None or mdf.empty:
            return codes
        name_col = None
        for c in ("SEC_SHORT_NAME", "SEC_NAME", "name"):
            if c in mdf.columns:
                name_col = c
                break
        if name_col is None:
            return codes
        id_col = "_ID_QI_PAD" if "_ID_QI_PAD" in mdf.columns else "ID_QI"
        if id_col not in mdf.columns:
            return codes
        # 构建 ST/退市 6 位代码集合（缓存到实例，避免每轮扫描）
        if not hasattr(self, "_st_code6_set") or self._st_code6_set is None:
            names = mdf[name_col].astype(str).str.upper()
            st_mask = names.str.contains("ST", na=False) | names.str.contains("退", na=False)
            st_ids = mdf.loc[st_mask, id_col].astype(str).str.split(".").str[0].str.zfill(6)
            self._st_code6_set = set(st_ids)
            if self._st_code6_set:
                logger.info("[native] ST/退市股票过滤: %d 只", len(self._st_code6_set))
        if not self._st_code6_set:
            return codes
        filtered = [c for c in codes if c.split(".")[0] not in self._st_code6_set]
        if len(filtered) < len(codes):
            logger.info("[combined] ST 过滤: %d → %d (排除 %d)",
                        len(codes), len(filtered), len(codes) - len(filtered))
        return filtered

    def _scan_shm_files(self) -> Dict[str, Dict[int, object]]:
        """Scan SHM directory, return {code: {kind: path}}.
        Not cached — collector creates files lazily throughout the
        trading day (only ~1800 at startup, up to ~5200+ at peak),
        so every cycle must re-scan to pick up newly-created files.
        This is fast: Path.iterdir on 15k entries takes 1-2ms."""
        files = scan_shm_dir(self.shm_dir)
        by_code: Dict[str, Dict[int, object]] = {}
        for (code, kind), path in files.items():
            if code not in by_code:
                by_code[code] = {}
            by_code[code][kind] = path
        return by_code

    # ───────────────────────────────────────────────────────────────
    # 数据单位诊断 (单位 bug 定位用)
    #
    # 设计原则:
    #   1. 每日只跑一次, 首次 cycle 触发 (trading_day 去重)
    #   2. 纯只读, 所有异常吞掉, 不影响主链路
    #   3. 利用原始数据自洽恒等式定位单位 bug:
    #        TotalMoney / TotalVolume == CurrentPrice   (元÷股 = 元/股)
    #        CurrentPrice ≈ PreClosePrice × (1 ± 10%)   (日内涨跌幅)
    #        AskPrice1 / CurrentPrice ∈ [1.0, 1.1]      (卖一价 ≥ 现价)
    #        BidPrice1 / CurrentPrice ∈ [0.9, 1.0]      (买一价 ≤ 现价)
    #   4. SH/SZ 分别采样, 暴露 parser_sh.cpp vs parser_sz.cpp 解码差异
    # ───────────────────────────────────────────────────────────────

    # Tick 列下标 (与 native_mdl_collector/include/schema.h 一一对应)
    _T_TIME            = 0
    _T_CURRENT_PRICE   = 2
    _T_TOTAL_VOLUME    = 3
    _T_TOTAL_MONEY     = 4
    _T_PRE_CLOSE       = 5
    _T_OPEN            = 6
    _T_HIGH            = 7
    _T_LOW             = 8
    _T_HIGH_LIMIT      = 9
    _T_LOW_LIMIT       = 10
    _T_TOTAL_BID_VOL   = 13
    _T_TOTAL_ASK_VOL   = 14
    _T_ASK_PRICE_1     = 17
    _T_ASK_VOLUME_1    = 27
    _T_BID_PRICE_1     = 47
    _T_BID_VOLUME_1    = 57

    _SANITY_PROBES = [
        ("600519", "XSHG"),  # 贵州茅台 (SH 大盘, 高价股)
        ("601318", "XSHG"),  # 中国平安 (SH 大盘)
        ("000001", "XSHE"),  # 平安银行 (SZ 大盘)
        ("000016", "XSHE"),  # *ST康佳 (SZ)
        ("300750", "XSHE"),  # 宁德时代 (SZ 创业板)
    ]

    def _log_shm_sanity(self, files_by_code: Dict[str, Dict[int, object]]) -> None:
        """记录 SHM 原始字段值, 用于事后与历史 parquet 比对, 定位单位 bug。

        输出:
          1. logger.warning 命中异常的恒等式
          2. JSON 快照落盘到 /tmp/shm_sanity_<trading_day>.json
        """
        today = getattr(self, "trading_day", "")
        if not today:
            return
        sentinel = f"sanity_done_{today}"
        if getattr(self, "_sanity_flag", "") == sentinel:
            return
        self._sanity_flag = sentinel

        import json as _json
        snapshot = {
            "trading_day": today,
            "captured_at": datetime.now().isoformat(),
            "samples": [],
        }

        for ticker, exch in self._SANITY_PROBES:
            sym = f"{ticker}.{exch}"
            kinds = files_by_code.get(sym)
            if not kinds:
                continue
            tick_path = kinds.get(KIND_TICK)
            if not tick_path:
                continue

            sample: Dict[str, Any] = {"code": sym}
            try:
                reader = self._get_cached_reader(tick_path)
                if reader is None:
                    sample["error"] = "no reader"
                    snapshot["samples"].append(sample)
                    continue
                n = reader.refresh()
                if n < 2:
                    sample["error"] = f"too few rows: {n}"
                    snapshot["samples"].append(sample)
                    continue

                arr = reader.view_rows()
                first = arr[0]
                last = arr[-1]

                def _g(row, idx):
                    v = float(row[idx])
                    return v if np.isfinite(v) else None

                sample.update({
                    "row_count": int(n),
                    "first_time_sec":   _g(first, self._T_TIME),
                    "last_time_sec":    _g(last,  self._T_TIME),
                    "first_price":      _g(first, self._T_CURRENT_PRICE),
                    "first_volume":     _g(first, self._T_TOTAL_VOLUME),
                    "first_money":      _g(first, self._T_TOTAL_MONEY),
                    "last_price":       _g(last,  self._T_CURRENT_PRICE),
                    "last_volume":      _g(last,  self._T_TOTAL_VOLUME),
                    "last_money":       _g(last,  self._T_TOTAL_MONEY),
                    "pre_close":        _g(last,  self._T_PRE_CLOSE),
                    "open":             _g(last,  self._T_OPEN),
                    "high":             _g(last,  self._T_HIGH),
                    "low":              _g(last,  self._T_LOW),
                    "high_limit":       _g(last,  self._T_HIGH_LIMIT),
                    "low_limit":        _g(last,  self._T_LOW_LIMIT),
                    "total_bid_vol":    _g(last,  self._T_TOTAL_BID_VOL),
                    "total_ask_vol":    _g(last,  self._T_TOTAL_ASK_VOL),
                    "ask_price_1":      _g(last,  self._T_ASK_PRICE_1),
                    "ask_volume_1":     _g(last,  self._T_ASK_VOLUME_1),
                    "bid_price_1":      _g(last,  self._T_BID_PRICE_1),
                    "bid_volume_1":     _g(last,  self._T_BID_VOLUME_1),
                })

                # ── 恒等式 1: TotalMoney / TotalVolume ≈ CurrentPrice ──
                # 单位自洽时 ratio ≈ 1.0; = 1000 → vol 单位差 1e3; = 1e-4 → money 差 1e4
                lp = sample["last_price"]; lv = sample["last_volume"]; lm = sample["last_money"]
                if lp and lv and lm and lp > 0 and lv > 0:
                    implied_price = lm / lv
                    ratio = implied_price / lp
                    sample["implied_price"] = implied_price
                    sample["implied_vs_actual"] = ratio
                    if not (0.95 <= ratio <= 1.05):
                        sample["UNIT_BUG_AMOUNT_VOL"] = (
                            f"money/volume={implied_price:.6g} vs price={lp:.6g} "
                            f"ratio={ratio:.4g} (1.0=ok; 1000=SH vol÷1e3; "
                            f"1e-4=money÷1e4; 1e-3=SH price÷1e3)"
                        )

                # ── 恒等式 2: CurrentPrice ≈ PreClosePrice (±10%) ──
                pc = sample["pre_close"]
                if lp and pc and pc > 0:
                    ret = lp / pc - 1.0
                    sample["intraday_return"] = ret
                    if abs(ret) > 0.15:
                        sample["PRICE_DRIFT"] = (
                            f"last_price/pre_close - 1 = {ret:.4%} "
                            f"(异常, 检查 price 单位)"
                        )
                else:
                    sample["PRECLOSE_MISSING"] = (
                        f"pre_close={pc} (SH 端可能为 0)"
                    )

                # ── 恒等式 3: AskPrice1 >= CurrentPrice >= BidPrice1 ──
                ap = sample["ask_price_1"]; bp = sample["bid_price_1"]
                if lp and ap and ap > 0:
                    r = ap / lp
                    sample["ask_vs_price"] = r
                    if not (0.99 <= r <= 1.10):
                        sample["ASK_PRICE_BUG"] = (
                            f"ask1/price={r:.4g} (异常)"
                        )
                if lp and bp and bp > 0:
                    r = bp / lp
                    sample["bid_vs_price"] = r
                    if not (0.90 <= r <= 1.01):
                        sample["BID_PRICE_BUG"] = (
                            f"bid1/price={r:.4g} (异常)"
                        )

                # ── 涨跌停: SH 端协议不提供此字段, parser 写 0 (非 bug, 仅作信息) ──
                if exch == "XSHG":
                    hl = sample["high_limit"]; ll = sample["low_limit"]
                    if (hl == 0.0 or ll == 0.0):
                        sample["SH_LIMIT_ZERO"] = (
                            "SH tick high_limit/low_limit=0 (SHL2 协议未提供, 非解码 bug)"
                        )

                # ── AskVolume/BidVolume 比值 ──
                av = sample["ask_volume_1"]; bv = sample["bid_volume_1"]
                if av and bv and bv > 0:
                    r = av / bv
                    sample["ask_vol_bid_vol"] = r
                    # SH ask_vol÷1e3, SZ raw; 比值应在合理区间
                    if r > 1000 or r < 0.001:
                        sample["LVL_VOL_BUG"] = (
                            f"ask_vol1/bid_vol1={r:.4g} (异常, 检查 10 档量单位)"
                        )

                # ── deal/order 行数 + 末笔字段 (用于明天与 OSS parquet 直接 diff) ──
                # Deal 列下标 (schema.h)
                #   0=Time 4=Side 5=Price 6=Volume 7=Money
                # Order 列下标
                #   0=Time 3=Side 4=Price 5=Volume
                sample["deal_rows"] = None
                sample["order_rows"] = None
                deal_path = kinds.get(KIND_DEAL)
                order_path = kinds.get(KIND_ORDER)

                for kind_name, k_path, k_idx in [
                    ("deal",  deal_path,  KIND_DEAL),
                    ("order", order_path, KIND_ORDER),
                ]:
                    if not k_path:
                        continue
                    try:
                        kr = self._get_cached_reader(k_path)
                        if kr is None:
                            continue
                        kn = kr.refresh()
                        if kn == 0:
                            sample[f"{kind_name}_rows"] = 0
                            continue
                        karr = kr.view_rows()
                        first_r = karr[0]; last_r = karr[-1]
                        if kind_name == "deal":
                            sample[f"{kind_name}_rows"] = int(kn)
                            sample[f"{kind_name}_first"] = {
                                "time": float(first_r[0]) if np.isfinite(first_r[0]) else None,
                                "side": int(first_r[4]) if np.isfinite(first_r[4]) else None,
                                "price": float(first_r[5]) if np.isfinite(first_r[5]) else None,
                                "volume": float(first_r[6]) if np.isfinite(first_r[6]) else None,
                                "money": float(first_r[7]) if np.isfinite(first_r[7]) else None,
                            }
                            sample[f"{kind_name}_last"] = {
                                "time": float(last_r[0]) if np.isfinite(last_r[0]) else None,
                                "side": int(last_r[4]) if np.isfinite(last_r[4]) else None,
                                "price": float(last_r[5]) if np.isfinite(last_r[5]) else None,
                                "volume": float(last_r[6]) if np.isfinite(last_r[6]) else None,
                                "money": float(last_r[7]) if np.isfinite(last_r[7]) else None,
                            }
                            # 总成交金额 = 末笔 Money (cumulative), 验证与 tick.last_money 一致
                            sample[f"{kind_name}_total_money"] = (
                                float(last_r[7]) if np.isfinite(last_r[7]) else None
                            )
                        else:  # order
                            sample[f"{kind_name}_rows"] = int(kn)
                            sample[f"{kind_name}_first"] = {
                                "time": float(first_r[0]) if np.isfinite(first_r[0]) else None,
                                "side": int(first_r[3]) if np.isfinite(first_r[3]) else None,
                                "price": float(first_r[4]) if np.isfinite(first_r[4]) else None,
                                "volume": float(first_r[5]) if np.isfinite(first_r[5]) else None,
                            }
                            sample[f"{kind_name}_last"] = {
                                "time": float(last_r[0]) if np.isfinite(last_r[0]) else None,
                                "side": int(last_r[3]) if np.isfinite(last_r[3]) else None,
                                "price": float(last_r[4]) if np.isfinite(last_r[4]) else None,
                                "volume": float(last_r[5]) if np.isfinite(last_r[5]) else None,
                            }
                    except Exception as _e:
                        sample[f"{kind_name}_error"] = f"{type(_e).__name__}: {_e}"

                # ── 关键 diff 指标: tick 行数 + deal 行数 + 时间跨度 ──
                # 这些是明天与 parquet 对比的一锤定音字段
                sample["summary"] = {
                    "tick_rows": sample.get("row_count"),
                    "deal_rows": sample.get("deal_rows"),
                    "order_rows": sample.get("order_rows"),
                    "tick_time_span_sec": (
                        sample["last_time_sec"] - sample["first_time_sec"]
                        if sample.get("first_time_sec") is not None
                            and sample.get("last_time_sec") is not None
                        else None
                    ),
                    "last_price": sample.get("last_price"),
                    "last_volume": sample.get("last_volume"),
                    "last_money": sample.get("last_money"),
                }

            except Exception as exc:
                sample["error"] = f"{type(exc).__name__}: {exc}"

            snapshot["samples"].append(sample)

        # 落盘
        try:
            out_path = f"/tmp/shm_sanity_{today}.json"
            with open(out_path, "w") as f:
                _json.dump(snapshot, f, indent=2, ensure_ascii=False, default=str)
        except Exception:
            out_path = "(write failed)"

        # 告警汇总
        flag_keys = [
            "UNIT_BUG_AMOUNT_VOL", "PRICE_DRIFT", "PRECLOSE_MISSING",
            "ASK_PRICE_BUG", "BID_PRICE_BUG", "SH_LIMIT_ZERO",
            "LVL_VOL_BUG",
        ]
        n_alerts = 0
        for s in snapshot["samples"]:
            for k in flag_keys:
                if k in s:
                    n_alerts += 1
                    logger.warning("[shm-sanity] %s | %s: %s",
                                  s.get("code", "?"), k, s[k])

        logger.info("[shm-sanity] captured %d samples, %d alerts, snapshot=%s",
                    len(snapshot["samples"]), n_alerts, out_path)

    @staticmethod
    def _raw_time_from_seconds(seconds: float) -> str:
        # np.isfinite rejects NaN and inf; combined with `> 0` this covers NaN,
        # -inf, +inf and non-positive values uniformly. `seconds <= 0` alone
        # misses NaN (nan <= 0 is False), which would raise ValueError at
        # int(nan * 1000) and abort the whole snapshot.
        if not np.isfinite(seconds) or seconds <= 0:
            return ""
        total_ms = int(seconds * 1000)
        h, rem = divmod(total_ms, 3600_000)
        m, rem = divmod(rem, 60_000)
        s, ms = divmod(rem, 1000)
        return f"{h:02d}{m:02d}{s:02d}{ms:03d}"

    def _get_cached_reader(self, path) -> Optional[NativeShmReader]:
        """Get or create a cached NativeShmReader for the main process."""
        key = self._path_key(path)
        reader = self._main_readers.get(key)
        if reader is not None:
            return reader
        try:
            reader = NativeShmReader(path)
            self._main_readers[key] = reader
            return reader
        except Exception:
            return None

    def _sync_states(self, files_by_code: Dict[str, Dict[int, object]],
                     wall_secs: float) -> Tuple[set, Dict[str, StockState]]:
        """Update main-process StockState from native mmap increments.

        Returns (dirty_codes, states_snapshot). dirty_codes contains only codes
        that received new data since last round — callers should only dispatch
        factor tasks for these stocks.

        Uses cached readers and vectorized numpy ops to minimize overhead.
        """
        dirty_codes: set = set()
        # Precise wall time at snap start (with ms precision)
        from datetime import datetime as _snap_dt
        _snap_now = _snap_dt.now()
        _snap_wall_secs = (_snap_now.hour * 3600 + _snap_now.minute * 60
                          + _snap_now.second + _snap_now.microsecond / 1_000_000)
        _push_min_delay_ms = float('inf')
        _push_min_code = ""
        _push_min_kind = ""
        _deal_min_delay_ms = float('inf')
        _deal_min_code = ""
        _deal_min_exchange_secs = 0.0

        for code, kinds in files_by_code.items():
            state = self._states.get(code)
            if state is None:
                state = StockState(code=code)
                self._states[code] = state

            for kind in (KIND_TICK, KIND_DEAL, KIND_ORDER):
                path = kinds.get(kind)
                if not path:
                    continue
                offset_key = (self._offset_path_key(path), kind)
                start = self._state_offsets.get(offset_key, 0)

                reader = self._get_cached_reader(path)
                if reader is None:
                    continue
                try:
                    current = reader.refresh()
                except Exception:
                    continue
                try:
                    capacity = int(reader.capacity)
                    if capacity > 0 and current >= int(capacity * 0.8):
                        cap_warn_key = ("capacity", offset_key)
                        _now_warn = time.monotonic()
                        if _now_warn - self._sync_warn_ts.get(cap_warn_key, 0.0) > 60.0:
                            self._sync_warn_ts[cap_warn_key] = _now_warn
                            log_fn = logger.error if current >= capacity else logger.warning
                            log_fn(
                                "[shm-capacity] code=%s kind=%s rows=%d capacity=%d usage=%.1f%%",
                                code, _kind_names.get(kind, str(kind)),
                                current, capacity, current * 100.0 / capacity,
                            )
                except Exception:
                    pass
                if current <= start:
                    continue

                try:
                    arr = reader.view_rows()[start:current]
                except Exception:
                    continue
                n = arr.shape[0]
                if n == 0:
                    self._state_offsets[offset_key] = current
                    continue

                try:
                    if kind == KIND_TICK:
                        self._update_tick_vectorized(state, arr)
                    elif kind == KIND_DEAL:
                        self._update_deal_vectorized(state, arr)
                    elif kind == KIND_ORDER:
                        self._update_order_vectorized(state, arr)

                    # Track push delay: wall time vs exchange timestamp
                    _row_time = float(arr[-1, 1])  # UpdateTime (seconds since midnight)
                    _delay_ms = (_snap_wall_secs - _row_time) * 1000
                    if 0 < _delay_ms < 600_000:
                        if _delay_ms < _push_min_delay_ms:
                            _push_min_delay_ms = _delay_ms
                            _push_min_code = code
                            _push_min_kind = _kind_names.get(kind, str(kind))
                        if kind == KIND_DEAL and _delay_ms < _deal_min_delay_ms:
                            _deal_min_delay_ms = _delay_ms
                            _deal_min_code = code
                            _deal_min_exchange_secs = _row_time
                except Exception as exc:
                    # State update for this kind failed (e.g. malformed rows).
                    # Do NOT mark dirty: the state wasn't updated and the offset
                    # is held for retry, so running factor computation now would
                    # reuse stale state and risk duplicate/expired signals. The
                    # code is simply skipped this round; once the data is healthy
                    # again it re-enters the compute path naturally.
                    # Offset is NOT committed, so these rows are retried next
                    # round. Rate-limit the warning to avoid log flooding.
                    _now_warn = time.monotonic()
                    if _now_warn - self._sync_warn_ts.get(offset_key, 0.0) > 60.0:
                        self._sync_warn_ts[offset_key] = _now_warn
                        logger.warning(
                            "[sync] %s kind=%s update failed (%s); offset held at %d, "
                            "will retry %d rows next round (code skipped this round)",
                            code, _kind_names.get(kind, str(kind)), exc, start, n)
                    continue

                # Commit offset only after state update succeeds
                self._state_offsets[offset_key] = current
                # Mark dirty and stamp update time only after a successful update.
                dirty_codes.add(code)
                state.last_update_ts = wall_secs

        # Log push delay (min = newest data, best indicator of real-time latency)
        if _push_min_delay_ms < float('inf'):
            logger.info(
                "[push-latency] newest=%s/%s delay=%.0fms snap_s=%.3f",
                _push_min_code, _push_min_kind, _push_min_delay_ms, _snap_wall_secs,
            )
        if _deal_min_delay_ms < float('inf'):
            logger.info(
                "[deal-push] %s exchange_deal_s=%.3f snap_s=%.3f delay=%.0fms",
                _deal_min_code, _deal_min_exchange_secs, _snap_wall_secs, _deal_min_delay_ms,
            )

        return dirty_codes, {code: copy.copy(self._states[code]) for code in dirty_codes}

    def _snapshot_latest_prices(self) -> dict:
        """Snapshot {code: latest_price} from in-memory states (realtime tick).

        Used to augment portfolio_context.meta['latest_prices'] so open_position
        inference at 9:30 can size orders off live tick prices instead of
        yesterday close. Returns {} if states are empty.

        Takes a shallow copy of self._states first to avoid
        "dictionary changed size during iteration" if the minute schedule
        (running in parallel under _compute_lock) inserts new codes.
        """
        out: dict = {}
        # GIL makes dict() copy atomic-ish; iteration then runs on private copy
        for code, st in dict(getattr(self, "_states", {})).items():
            try:
                p = getattr(st, "latest_price", 0.0)
            except Exception:
                continue
            if p and float(p) > 0:
                out[code] = float(p)
        return out

    def _snapshot_pre_close_prices(self) -> dict:
        """Snapshot {code: pre_close} from in-memory states.

        Used together with latest_prices to compute limit-up/down prices for
        order filtering. Returns {} if states are empty.
        """
        out: dict = {}
        for code, st in dict(getattr(self, "_states", {})).items():
            try:
                pc = getattr(st, "pre_close", 0.0)
            except Exception:
                continue
            if pc and float(pc) > 0:
                out[code] = float(pc)
        return out

    def _snapshot_limit_prices(self) -> dict:
        """Snapshot {code: (high_limit, low_limit)} from in-memory states.

        Uses the daily ``mkt_limit`` cache as the authoritative source. The
        exchange-published values stored in StockState only fill missing daily
        values; no board-type estimation is performed.
        """
        out: dict = dict(getattr(self, "_daily_limit_prices", {}))
        for code, st in dict(getattr(self, "_states", {})).items():
            try:
                hl = getattr(st, "high_limit", 0.0)
                ll = getattr(st, "low_limit", 0.0)
            except Exception:
                continue
            if hl > 0 or ll > 0:
                old_hl, old_ll = out.get(code, (0.0, 0.0))
                out[code] = (
                    float(old_hl) if old_hl > 0 else float(hl),
                    float(old_ll) if old_ll > 0 else float(ll),
                )
        return out

    def _snapshot_target_prices_from_shm(
        self,
        target_codes: set[str],
        limit_prices: Optional[dict] = None,
    ) -> dict:
        """Read latest prices and optional limit prices from tick mmap files.

        Open-position retries cannot rely only on ``self._states``: newly
        created 9:30 SHM files are not added there until the next minute-state
        sync. This read-only path does not touch state offsets, so it can run
        alongside the minute schedule without replaying factor data. When
        ``limit_prices`` is provided, it is populated from the same latest tick
        row so a newly-created SHM file cannot bypass limit-up filtering while
        ``self._states`` is still catching up.
        """
        if not target_codes:
            return {}

        wanted = {str(code).split(".")[0].zfill(6) for code in target_codes}
        out: dict = {}
        for code, kinds in self._scan_shm_files().items():
            code6 = str(code).split(".")[0].zfill(6)
            if code6 not in wanted:
                continue
            tick_path = kinds.get(KIND_TICK)
            if not tick_path:
                continue
            reader = None
            arr = None
            prices = None
            try:
                reader = NativeShmReader(tick_path)
                arr = reader.view_rows()
                if arr.shape[0] == 0:
                    continue
                prices = arr[:, _tick_buf_cols.index("CurrentPrice")]
                valid = prices[np.isfinite(prices) & (prices > 0)]
                if valid.size:
                    out[code] = float(valid[-1])
                if limit_prices is not None:
                    high_limit = float(arr[-1, _tick_buf_cols.index("HighLimitPrice")])
                    low_limit = float(arr[-1, _tick_buf_cols.index("LowLimitPrice")])
                    if high_limit > 0 or low_limit > 0:
                        limit_prices[code] = (high_limit, low_limit)
            except Exception as exc:
                logger.debug("[open_position] target price read failed %s: %s", code, exc)
            finally:
                # view_rows() is a zero-copy np.frombuffer view over mmap.
                # Drop every exported view before closing the reader; otherwise
                # a late-price SHM read raises BufferError and aborts conversion
                # of the already-precomputed targets.
                prices = None
                arr = None
                if reader is not None:
                    reader.close()
        return out

    def _snapshot_target_prices_from_external(self, target_codes: set[str]) -> dict:
        """Fetch missing target prices from Tencent as a last-resort fallback.

        SHM remains authoritative. This path is called only for target codes
        that still have no usable in-memory or SHM price during order sizing.
        Quotes must carry today's trading date so stale/pre-open responses are
        never used to calculate live order quantities.
        """
        if not target_codes or not _env_bool("OPEN_POSITION_EXTERNAL_QUOTE_FALLBACK", True):
            return {}

        code6s = sorted({str(code).split(".")[0].zfill(6) for code in target_codes})
        symbols = [
            ("sh" if code.startswith(("5", "6", "9")) else "sz") + code
            for code in code6s
        ]
        url = "http://qt.gtimg.cn/q=" + urllib.parse.quote(",".join(symbols), safe=",")
        timeout = _env_float("OPEN_POSITION_EXTERNAL_QUOTE_TIMEOUT", 1.0, minimum=0.1)
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read().decode("gbk", errors="replace")
        except Exception as exc:
            logger.warning("[open_position] Tencent quote fallback failed: %s", exc)
            return {}

        today = self.trading_day or date.today().strftime("%Y%m%d")
        wanted = set(code6s)
        out: dict = {}
        for line in body.splitlines():
            if "=" not in line:
                continue
            raw = line.split("=", 1)[1].strip().strip('";')
            fields = raw.split("~")
            if len(fields) < 31:
                continue
            code6 = fields[2].strip().zfill(6)
            quote_time = fields[30].strip()
            if code6 not in wanted or not quote_time.startswith(today):
                continue
            try:
                price = float(fields[3])
                open_price = float(fields[5])
                traded_volume = float(fields[6])
            except (TypeError, ValueError):
                continue
            # Tencent reports yesterday's close with today's timestamp for
            # suspended/no-trade stocks. Require an actual opening trade so
            # such a placeholder cannot create an unexecutable order.
            if (not np.isfinite(price) or price <= 0
                    or open_price <= 0 or traded_volume <= 0):
                continue
            suffix = ".XSHG" if fields[0].strip() == "1" else ".XSHE"
            out[code6 + suffix] = price

        if out:
            logger.info(
                "[open_position] Tencent quote fallback resolved %d/%d target prices",
                len(out), len(code6s))
        return out

    def _filter_open_position_limit_up_universe(
        self,
        trading_universe_df: Optional[pd.DataFrame],
        daily_basic_df: Optional[pd.DataFrame],
        portfolio_context,
        log_tag: str = "open-position-targets",
    ) -> Optional[pd.DataFrame]:
        """Remove confirmed unheld limit-up stocks before target inference."""
        if trading_universe_df is not None and not trading_universe_df.empty:
            source = trading_universe_df
            code_col = "ID_QI" if "ID_QI" in source.columns else "code"
            candidate_codes = {
                str(code).split(".")[0].zfill(6)
                for code in source[code_col].dropna().astype(str)
            }
        else:
            source = None
            candidate_codes: set[str] = set()
            if daily_basic_df is not None and not daily_basic_df.empty:
                daily = daily_basic_df
                if "trade_date" in daily.columns:
                    trade_dates = daily["trade_date"].dropna().astype(str)
                    if self.trading_day:
                        current = daily[daily["trade_date"].astype(str) == self.trading_day]
                    else:
                        current = pd.DataFrame()
                    if not current.empty:
                        daily = current
                    elif not trade_dates.empty:
                        latest_date = trade_dates.max()
                        daily = daily[daily["trade_date"].astype(str) == latest_date]
                code_col = "ID_QI" if "ID_QI" in daily.columns else "code"
                if code_col in daily.columns:
                    candidate_codes = {
                        str(code).split(".")[0].zfill(6)
                        for code in daily[code_col].dropna().astype(str)
                    }
        if not candidate_codes:
            logger.warning(
                "[%s] cannot build candidate universe for pre-model limit-up filter",
                log_tag)
            return trading_universe_df

        held_codes: set[str] = set()
        positions = getattr(portfolio_context, "positions", None)
        if positions is not None and not positions.empty and "code" in positions.columns:
            held_series = positions["code"].astype(str).map(
                lambda code: code.split(".")[0].zfill(6))
            volume_col = next(
                (col for col in (
                    "current_volume", "volume", "total_qty", "qty", "quantity",
                    "position_volume",
                ) if col in positions.columns),
                None,
            )
            if volume_col is None:
                held_codes = set(held_series)
            else:
                volumes = pd.to_numeric(
                    positions[volume_col], errors="coerce").fillna(0.0)
                held_codes = set(held_series[volumes > 0])

        limit_prices = self._snapshot_limit_prices()
        high_limit_by_code = {
            str(code).split(".")[0].zfill(6): float(values[0])
            for code, values in limit_prices.items()
            if values and float(values[0] or 0.0) > 0
        }
        required_price_codes = (
            candidate_codes - held_codes
        ) & set(high_limit_by_code)

        # Pre-model filtering is deliberately non-blocking. Use whatever opening
        # prices are already visible; a missing price means "not confirmed at
        # limit-up" and the stock remains eligible for model calculation.
        latest_prices = self._snapshot_latest_prices()
        price_by_code = {
            str(code).split(".")[0].zfill(6): float(price)
            for code, price in latest_prices.items()
            if price and float(price) > 0
        }
        missing_codes = required_price_codes - set(price_by_code)
        if missing_codes:
            late_limits: dict = {}
            latest_prices.update(self._snapshot_target_prices_from_shm(
                missing_codes, late_limits))
            for code, values in late_limits.items():
                code6 = str(code).split(".")[0].zfill(6)
                high_limit = float(values[0] or 0.0)
                if high_limit > 0 and code6 not in high_limit_by_code:
                    high_limit_by_code[code6] = high_limit
            price_by_code = {
                str(code).split(".")[0].zfill(6): float(price)
                for code, price in latest_prices.items()
                if price and float(price) > 0
            }
            missing_codes = required_price_codes - set(price_by_code)

        limit_up_codes = {
            code for code in required_price_codes
            if price_by_code.get(code, 0.0) >= high_limit_by_code[code] - 1e-6
        }
        portfolio_context.meta["latest_prices"] = latest_prices
        portfolio_context.meta["limit_prices"] = limit_prices
        if missing_codes:
            logger.info(
                "[%s] pre-model prices unavailable for %d candidates; "
                "treat as not confirmed limit-up and keep them in the universe",
                log_tag, len(missing_codes))
        if not limit_up_codes:
            logger.info(
                "[%s] pre-model limit-up filter: 0/%d excluded",
                log_tag, len(candidate_codes))
            return trading_universe_df

        filtered_codes = sorted(candidate_codes - limit_up_codes)
        logger.info(
            "[%s] pre-model limit-up filter: excluded %d unheld stocks: %s",
            log_tag, len(limit_up_codes), ",".join(sorted(limit_up_codes)[:20]))
        if source is not None:
            normalized = source[code_col].astype(str).map(
                lambda code: code.split(".")[0].zfill(6))
            return source.loc[~normalized.isin(limit_up_codes)].copy()
        return build_trading_universe_df(filtered_codes, daily_basic_df)

    @staticmethod
    def _update_tick_vectorized(state: StockState, arr: np.ndarray) -> None:
        """Vectorized tick state update from numpy rows (zero-copy view)."""
        state.tick_count += arr.shape[0]

        prices = arr[:, 2]  # CurrentPrice
        nonzero = prices[prices > 0]
        if len(nonzero) > 0:
            if state.open == 0.0:
                state.open = float(nonzero[0])
            state.latest_price = float(nonzero[-1])
            state.high = max(state.high, float(nonzero.max()))
            low_val = float(nonzero.min())
            if low_val < state.low:
                state.low = low_val

        pre_close = float(arr[-1, 5])
        if pre_close > 0:
            state.pre_close = pre_close
        high_limit = float(arr[-1, 9])   # HighLimitPrice
        if high_limit > 0:
            state.high_limit = high_limit
        low_limit = float(arr[-1, 10])   # LowLimitPrice
        if low_limit > 0:
            state.low_limit = low_limit
        ask1 = float(arr[-1, 17])
        if ask1 > 0:
            state.ask1 = ask1
        bid1 = float(arr[-1, 47])
        if bid1 > 0:
            state.bid1 = bid1
        state.ask_volume1 = int(arr[-1, 27])
        state.bid_volume1 = int(arr[-1, 57])

        raw_time = NativeEngine._raw_time_from_seconds(float(arr[-1, 1]))
        state.last_tick_time = raw_time
        state._update_market_time_raw(raw_time)

    @staticmethod
    def _update_deal_vectorized(state: StockState, arr: np.ndarray) -> None:
        """Vectorized deal state update from numpy rows (zero-copy view)."""
        n = arr.shape[0]
        state.deal_count += n
        prices = arr[:, 5]   # Price
        volumes = arr[:, 6]  # Volume
        state.cum_amount += float(np.dot(prices, volumes))
        state.cum_volume += int(volumes.sum())

        raw_time = NativeEngine._raw_time_from_seconds(float(arr[-1, 1]))
        state.last_deal_time = raw_time
        state._update_market_time_raw(raw_time)

    @staticmethod
    def _update_order_vectorized(state: StockState, arr: np.ndarray) -> None:
        """Vectorized order state update from numpy rows (zero-copy view)."""
        n = arr.shape[0]
        state.order_count += n

        sides = arr[:, 3]   # Side: 0=buy, 1=sell
        volumes = arr[:, 5]  # Volume
        order_types = arr[:, 6]  # OrderType

        buy_mask = sides == 0
        sell_mask = sides == 1
        state.buy_order_count += int(buy_mask.sum())
        state.sell_order_count += int(sell_mask.sum())
        state.buy_order_volume += int(volumes[buy_mask].sum())
        state.sell_order_volume += int(volumes[sell_mask].sum())
        state.cancel_count += int((order_types == 5).sum())

        raw_time = NativeEngine._raw_time_from_seconds(float(arr[-1, 1]))
        state.last_order_time = raw_time
        state._update_market_time_raw(raw_time)

    def _read_native_df(self, path, kind: int, code: str,
                        start_row: int = 0, end_row: Optional[int] = None) -> pd.DataFrame:
        columns = _columns_by_kind[kind]
        reader = NativeShmReader(path)
        try:
            arr = reader.read_rows_from(start_row) if start_row > 0 else reader.read_rows()
        finally:
            reader.close()
        if end_row is not None:
            keep_rows = max(0, end_row - start_row)
            arr = arr[:keep_rows]
        if arr.shape[0] == 0:
            return pd.DataFrame()
        buf_cols = columns[2:]
        df = pd.DataFrame(arr, columns=buf_cols, copy=False)
        base_ns = pd.Timestamp(self.trading_day).value
        _nat_int = np.datetime64('NaT').view('i8')
        for col in ("Time", "UpdateTime"):
            if col in df.columns:
                _secs = df[col].to_numpy()
                _valid = np.isfinite(_secs) & (_secs >= 0)
                _ns = np.full(len(_secs), _nat_int, dtype=np.int64)
                _ns[_valid] = base_ns + np.rint(_secs[_valid] * 1_000_000_000).astype(np.int64)
                df[col] = _ns.astype("datetime64[ns]")
        df.insert(0, "TradingDay", self.trading_day)
        df.insert(1, "Code", code)
        return df[columns]

    def _append_raw_to_disk(self, kind_name: str, df: pd.DataFrame) -> bool:
        if df.empty:
            return True
        out_dir = self._disk_output_dir / self.trading_day / kind_name
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
            key = f"{self.trading_day}/{kind_name}"
            chunk_idx = self._disk_chunk_idx.get(key)
            if chunk_idx is None:
                existing = sorted(out_dir.glob("*.parquet"))
                chunk_idx = max((int(p.stem) for p in existing if p.stem.isdigit()), default=-1) + 1
            chunk_file = out_dir / f"{chunk_idx:06d}.parquet"
            df.to_parquet(chunk_file, index=False)
            self._disk_chunk_idx[key] = chunk_idx + 1
            logger.info("[native-archive] %s +%d rows -> %s", kind_name, len(df), chunk_file)
            return True
        except Exception as exc:
            logger.error("[native-archive] write %s parquet failed: %s", kind_name, exc, exc_info=True)
            return False

    def _archive_offsets_path(self) -> Path:
        return self._disk_output_dir / self.trading_day / "archive_offsets.json"

    @staticmethod
    def _encode_archive_offset_key(key: Tuple[str, int]) -> str:
        return f"{key[0]}\t{key[1]}"

    @staticmethod
    def _decode_archive_offset_key(raw: str) -> Optional[Tuple[str, int]]:
        try:
            path, kind_raw = raw.rsplit("\t", 1)
            return path, int(kind_raw)
        except Exception:
            return None

    def _load_archive_offsets(self) -> None:
        if not self.trading_day or self._archive_offsets_loaded_day == self.trading_day:
            return
        self._archive_offsets_loaded_day = self.trading_day
        path = self._archive_offsets_path()
        if not path.exists():
            self._archive_offsets = {}
            return
        try:
            raw = json.loads(path.read_text())
            offsets: Dict[Tuple[str, int], int] = {}
            for key_raw, value in raw.items():
                key = self._decode_archive_offset_key(str(key_raw))
                if key is None:
                    continue
                offsets[key] = int(value)
            self._archive_offsets = offsets
            logger.info("[native-archive] loaded %d archive offsets from %s",
                        len(offsets), path)
        except Exception as exc:
            logger.warning("[native-archive] load archive offsets failed (%s), continue with empty offsets: %s",
                           path, exc)
            self._archive_offsets = {}

    def _save_archive_offsets(self) -> None:
        if not self.trading_day:
            return
        path = self._archive_offsets_path()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = path.with_suffix(".json.tmp")
            payload = {
                self._encode_archive_offset_key(key): int(value)
                for key, value in self._archive_offsets.items()
            }
            # Archive offsets used to live only in process memory, so a midday
            # pod restart made the afternoon snapshot replay rows already
            # flushed before lunch. Persisting offsets makes chunk generation
            # restart-safe; final merge de-dup below remains a second guard.
            tmp_path.write_text(json.dumps(payload, sort_keys=True))
            tmp_path.replace(path)
        except Exception as exc:
            logger.warning("[native-archive] save archive offsets failed (%s): %s",
                           path, exc)

    @staticmethod
    def _parse_upload_time(raw: str) -> Tuple[int, int]:
        if ":" in raw:
            hour, minute = raw.split(":", 1)
            return int(hour), int(minute)
        return int(raw), 0

    def _build_archive_code_map(self) -> Optional["pd.DataFrame"]:
        """归档用的 code map（TICKER_SYMBOL → SECURITY_ID）。

        优先用 md_security（证券基础信息表，~2万 A 股，新股上市当天就有），
        不受 daily_basic 开盘前查询不完整的影响。

        fallback 才用 _daily_basic_df（可能缺新股，但聊胜于无）。
        """
        # 优先：md_security（MySQL，完整且实时）
        try:
            import pymysql
            conn = pymysql.connect(
                host=os.environ["MYSQL_HOST"],
                port=int(os.environ.get("MYSQL_PORT", "23307")),
                user=os.environ["MYSQL_USER"],
                password=os.environ["MYSQL_PASSWORD"],
                database=os.environ.get("MYSQL_DATABASE", "hermes"),
                connect_timeout=10,
            )
            try:
                with conn.cursor() as cur:
                    # A 股股票：6 位代码，0/3/6 开头。
                    # ASSET_CLASS='E' 排除指数(IDX)——同代码可能同时有深交所股票
                    # 和上交所指数（如 000001: 平安银行[E] vs 上证综指[IDX]），
                    # MIN(SECURITY_ID) 会取到指数的 ID，导致归档 Code 列写错。
                    # 带 EXCHANGE_CD 用于 join 时按代码+交易所后缀消歧。
                    cur.execute(
                        "SELECT TICKER_SYMBOL, SECURITY_ID, EXCHANGE_CD FROM md_security "
                        "WHERE ASSET_CLASS = 'E' "
                        "AND EXCHANGE_CD IN ('XSHG', 'XSHE') "
                        "AND TICKER_SYMBOL RLIKE '^[036][0-9]{5}'"
                    )
                    rows = cur.fetchall()
            finally:
                conn.close()
            if rows:
                import pandas as pd
                map_df = pd.DataFrame(rows, columns=["ID_QI", "SECURITY_ID", "EXCHANGE_CD"])
                map_df["ID_QI"] = map_df["ID_QI"].astype(str).str.zfill(6)
                logger.info("[native-archive] code map from md_security: %d codes", len(map_df))
                return map_df
        except Exception as exc:
            logger.warning("[native-archive] md_security map failed: %s, fallback to daily_basic", exc)

        # fallback：_daily_basic_df（可能缺新股）
        if self._daily_basic_df is not None and not self._daily_basic_df.empty:
            import pandas as pd
            col = "_ID_QI_PAD" if "_ID_QI_PAD" in self._daily_basic_df.columns else "ID_QI"
            map_df = self._daily_basic_df[[col, "SECURITY_ID"]].drop_duplicates()
            map_df = map_df.rename(columns={col: "ID_QI"})
            map_df["ID_QI"] = map_df["ID_QI"].astype(str).str.zfill(6)
            # 从代码推断交易所（6 开头=上交所 XSHG，0/3 开头=深交所 XSHE）
            map_df["EXCHANGE_CD"] = map_df["ID_QI"].str[0].map({"6": "XSHG", "0": "XSHE", "3": "XSHE"}).fillna("XSHG")
            logger.warning("[native-archive] code map from daily_basic (fallback): %d codes", len(map_df))
            return map_df

        # 最后兜底：缓存
        if self._archive_code_map_cache is not None:
            map_code_col, map_df = self._archive_code_map_cache
            map_df = map_df.rename(columns={map_code_col: "ID_QI"})
            if "EXCHANGE_CD" not in map_df.columns:
                map_df["EXCHANGE_CD"] = map_df["ID_QI"].astype(str).str[0].map({"6": "XSHG", "0": "XSHE", "3": "XSHE"}).fillna("XSHG")
            logger.warning("[native-archive] code map from cache (last resort): %d codes", len(map_df))
            return map_df

        return None

    def _get_oss_bucket(self):
        import oss2
        auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
        endpoint = os.environ.get("OSS_ENDPOINT", "")
        if endpoint and not endpoint.startswith("http"):
            endpoint = f"https://{endpoint}"
        bucket_name = os.environ.get("OSS_DATA_BUCKET", "quant-mdl-data")
        return oss2.Bucket(auth, endpoint, bucket_name)

    def _check_raw_upload_time(self, files_by_code: Dict[str, Dict[int, object]]) -> None:
        # 退出兜底：parquet 和 SHM 任一未完成都尝试补传。
        if not self._raw_archive_enabled:
            return
        if self._uploaded_today and self._shm_uploaded_today:
            return
        upload_hour, upload_minute = self._parse_upload_time(
            os.environ.get("RAW_DATA_UPLOAD_TIME", os.environ.get("RAW_DATA_UPLOAD_HOUR", "16"))
        )
        now = datetime.now()
        if (now.hour, now.minute) < (upload_hour, upload_minute):
            return
        fallback_kinds = self._parse_archive_kinds(
            os.environ.get("RAW_ARCHIVE_EXIT_SNAPSHOT_KINDS"),
            _DEFAULT_POST_CLOSE_ARCHIVE_KINDS,
        )
        if not self._archive_native_incremental(files_by_code, kinds=fallback_kinds):
            logger.warning("[native-archive] fallback snapshot incomplete, skip upload")
            return
        self._release_pool()
        full_fallback = fallback_kinds == _DEFAULT_ARCHIVE_KINDS
        if (not full_fallback) or not self._uploaded_today:
            if self._upload_raw_day_to_oss(kinds=fallback_kinds) and full_fallback:
                self._uploaded_today = True
        if _env_bool("RAW_ARCHIVE_EXIT_UPLOAD_SHM", False) and not self._shm_uploaded_today:
            # 上传 SHM 原始数据到 OSS（float64，不做转换，用于调试重放）
            if self._upload_shm_raw_to_oss():
                self._shm_uploaded_today = True

    def _upload_raw_snapshot_now(
        self,
        kinds: Optional[Tuple[str, ...]] = None,
        *,
        include_shm: bool = True,
    ) -> bool:
        """Upload already-snapshotted raw chunks without a wall-clock gate.

        parquet 归档和 SHM raw 包独立跟踪成功状态，任一未完成就尝试上传：
          - parquet 失败 → 整个返回 False（_uploaded_today 不变，外层重试）
          - parquet 成功但 SHM 失败 → _uploaded_today=True，_shm_uploaded_today=False，
            外层根据 _shm_uploaded_today 重试（_upload_raw_day_to_oss 内部会跳过已传）
        """
        if not self._raw_archive_enabled:
            return self._uploaded_today and self._shm_uploaded_today
        self._release_pool()
        all_parquet_kinds = kinds is None or tuple(kinds) == _DEFAULT_ARCHIVE_KINDS
        parquet_ok = self._uploaded_today if all_parquet_kinds else False
        if (not all_parquet_kinds) or not self._uploaded_today:
            parquet_ok = self._upload_raw_day_to_oss(kinds=kinds)
            if parquet_ok and all_parquet_kinds:
                self._uploaded_today = True
        if include_shm and not self._shm_uploaded_today:
            # 上传 SHM 原始数据到 OSS（float64，不做转换，用于调试重放）
            if self._upload_shm_raw_to_oss():
                self._shm_uploaded_today = True
                self._archive_shm_note = "shm=OK"
            else:
                self._archive_shm_note = "shm=FAIL"
        return parquet_ok and (self._shm_uploaded_today or not include_shm)

    def _upload_raw_day_to_oss(self, kinds: Optional[Tuple[str, ...]] = None) -> bool:
        date_str = self.trading_day
        year = date_str[:4]
        month = date_str[4:6]
        prefix = f"{year}/{year}{month}/{date_str}"
        disk_dir = self._disk_output_dir / date_str
        if not disk_dir.exists():
            logger.warning("[native-archive] disk dir missing, skip upload: %s", disk_dir)
            return False

        try:
            bucket = self._get_oss_bucket()
        except Exception as exc:
            logger.error("[native-archive] OSS bucket init failed: %s", exc)
            return False

        try:
            import duckdb
        except Exception as exc:
            logger.error("[native-archive] duckdb unavailable, cannot merge parquet: %s", exc)
            return False

        map_tmp_path = disk_dir / "tmp_code_map.parquet"
        try:
            # 归档 code map 优先用 md_security（证券基础信息表，新股上市当天就有，
            # 不受 daily_basic 开盘前查询不完整的影响）。fallback 才用 _daily_basic_df。
            map_df = self._build_archive_code_map()
            if map_df is None or map_df.empty:
                raise RuntimeError("code map empty (md_security and daily_basic both failed)")
            # md_security 的列名是 ID_QI/SECURITY_ID，统一列名给后续 JOIN 用
            map_code_col = "ID_QI"
            self._archive_code_map_cache = (map_code_col, map_df.copy())
            map_df.to_parquet(map_tmp_path, index=False)
        except Exception as exc:
            logger.error("[native-archive] code map write failed: %s", exc)
            return False

        # Upload runs after all compute cycles are done (post-close,
        # active_hours ended). Free ~80 GB of SHM mmap data so DuckDB
        # has enough memory for the JOIN + ORDER BY merge.
        import gc
        logger.info("[native-archive] freeing pre-upload memory ...")
        # 1) Close main-process SHM readers
        for _path, _reader in list(self._main_readers.items()):
            try:
                _reader.close()
            except Exception:
                pass
        self._main_readers.clear()
        self._state_offsets.clear()
        self._states.clear()
        # 3) Release cached DataFrames
        self._daily_basic_df = None
        self._market_df = None
        self._trading_universe_df = None
        self._st_code6_set = None
        # 4) Collect; try a second pass for any cycle references
        gc.collect()
        gc.collect()
        logger.info("[native-archive] pre-upload memory freed, starting upload")

        uploaded_kinds: set[str] = set()
        notes: list[str] = []          # 各 kind 上传结果(飞书通知明细)
        had_error = False

        upload_kinds = kinds or _DEFAULT_ARCHIVE_KINDS
        for kind in upload_kinds:
            chunk_dir = disk_dir / kind
            chunks = sorted(chunk_dir.glob("*.parquet")) if chunk_dir.exists() else []
            if not chunks:
                oss_key = f"{prefix}/{date_str}_{kind}.parquet"
                try:
                    meta = bucket.head_object(oss_key)
                    if getattr(meta, "content_length", 0) > 0:
                        logger.info("[native-archive] %s already on OSS, no local chunks: oss://%s/%s (%d bytes)",
                                    kind, os.environ.get("OSS_DATA_BUCKET", "quant-mdl-data"),
                                    oss_key, meta.content_length)
                        uploaded_kinds.add(kind)
                        notes.append(f"{kind}=已传{meta.content_length/1e6:.0f}MB")
                        continue
                except Exception:
                    pass
                logger.error("[native-archive] requested %s upload but no local chunks found: %s",
                             kind, chunk_dir)
                had_error = True
                notes.append(f"{kind}=无chunks")
                continue
            tmp_file = disk_dir / f"tmp_{kind}.parquet"
            con = None
            try:
                tmp_file.unlink(missing_ok=True)
                duckdb_tmp_dir = disk_dir / "duckdb_tmp"
                duckdb_tmp_dir.mkdir(parents=True, exist_ok=True)
                con = duckdb.connect(":memory:")
                con.execute(f"SET memory_limit='{os.environ.get('ARCHIVE_DUCKDB_MEMORY', '8GB')}'")
                con.execute(f"SET threads={_env_int('ARCHIVE_DUCKDB_THREADS', 4, minimum=1)}")
                con.execute("SET preserve_insertion_order=false")
                con.execute(f"SET temp_directory='{str(duckdb_tmp_dir).replace(chr(39), chr(39) + chr(39))}'")
                con.execute(f"SET max_temp_directory_size='{os.environ.get('ARCHIVE_DUCKDB_MAX_TEMP', '200GB')}'")
                select_clause = self._archive_select_clause(kind)
                # map_code_col determined before _daily_basic_df was freed below;
                # map_df carries either "_ID_QI_PAD" (zero-padded str) or "ID_QI".
                output_cols = ", ".join(self._archive_output_columns(kind))
                if _env_bool("ARCHIVE_DUPLICATE_STATS_ENABLED", False):
                    self._log_archive_duplicate_stats(
                        con, kind, chunk_dir, map_tmp_path, map_code_col)
                con.execute(f"""
                    COPY (
                        WITH merged AS (
                            SELECT
                                {select_clause}
                            FROM read_parquet('{chunk_dir}/*.parquet') x
                            JOIN read_parquet('{map_tmp_path}') m
                              ON regexp_extract(x.Code, '^\\d+') = m.{map_code_col}::VARCHAR
                              AND regexp_extract(x.Code, '\\.([A-Z]+)$', 1) = m.EXCHANGE_CD::VARCHAR
                        ),
                        ranked AS (
                            SELECT
                                *,
                                -- Restart-safe offsets prevent most duplicate
                                -- chunks.  Keep this de-dup as a hard guard for
                                -- manual retries or interrupted deployments.
                                ROW_NUMBER() OVER (
                                    PARTITION BY Code, SeqNum
                                    ORDER BY Time, UpdateTime
                                ) AS _rn
                            FROM merged
                        )
                        SELECT {output_cols}
                        FROM ranked
                        WHERE _rn = 1
                        ORDER BY Code, SeqNum
                    ) TO '{tmp_file}' (FORMAT PARQUET, COMPRESSION 'zstd')
                """)
                if _env_bool("ARCHIVE_VALIDATE_TIMES_ENABLED", True) and not self._validate_archive_times(
                    con, kind, chunk_dir, map_tmp_path, map_code_col, tmp_file
                ):
                    had_error = True
                    tmp_file.unlink(missing_ok=True)
                    continue
                oss_key = f"{prefix}/{date_str}_{kind}.parquet"
                bucket.put_object_from_file(oss_key, str(tmp_file))
                size_mb = tmp_file.stat().st_size / 1024 / 1024
                logger.info("[native-archive] uploaded %s -> oss://%s/%s (%.1f MB, %d chunks)",
                            kind, os.environ.get("OSS_DATA_BUCKET", "quant-mdl-data"), oss_key, size_mb, len(chunks))
                notes.append(f"{kind}={size_mb:.0f}MB")
                uploaded_kinds.add(kind)
                tmp_file.unlink(missing_ok=True)
                for chunk in chunks:
                    chunk.unlink()
            except Exception as exc:
                had_error = True
                logger.error("[native-archive] upload %s failed: %s", kind, exc, exc_info=True)
                notes.append(f"{kind}=FAIL")
                tmp_file.unlink(missing_ok=True)
            finally:
                if con is not None:
                    try:
                        con.close()
                    except Exception:
                        pass

        map_tmp_path.unlink(missing_ok=True)
        logger.info("[native-archive] %s upload finished", date_str)
        missing = [kind for kind in upload_kinds if kind not in uploaded_kinds]
        if missing:
            logger.error("[native-archive] upload incomplete, missing kinds: %s", ",".join(missing))
            had_error = True
            notes.append("missing=" + ",".join(missing))
        self._archive_parquet_note = "; ".join(notes) if notes else "无新上传"
        return not had_error

    def _shm_effective_size(self, mmap_path: Path) -> int:
        """读 mmap header 的 row_count，计算有效数据字节数。

        mmap 文件是 ftruncate 按 capacity 预分配的 sparse file（虚拟大小 = capacity ×
        n_cols × 8 + header，但实际磁盘块只占已写入部分）。tarfile / cat 不感知
        sparse hole，会把整个虚拟大小读出来，膨胀到 TB 级。

        这里只截取 header + row_count × n_cols × 8 字节（有效行），跳过 capacity
        空洞。截断后的文件 header.capacity 字段保留原值（replay 时 reader 只看
        row_count，不依赖 capacity）。

        返回 0 表示文件 header 损坏，应跳过（不要 fallback 到 stat().st_size ——
        那是 sparse 虚拟大小，打进去会膨胀到 TB 级）。
        """
        try:
            with open(mmap_path, "rb") as f:
                header = f.read(SHM_HEADER_SIZE)
        except OSError as exc:
            logger.warning("[shm-upload] read header failed %s: %s, skip",
                           mmap_path.name, exc)
            return 0
        if len(header) < SHM_HEADER_SIZE:
            logger.warning("[shm-upload] header truncated %s (%d bytes), skip",
                           mmap_path.name, len(header))
            return 0
        magic, version, kind, capacity, n_cols, row_count, _td, _gen = \
            struct.unpack_from("<QQQQQQQQ", header, 0)
        if magic != SHM_MAGIC:
            logger.warning("[shm-upload] bad magic %s (0x%016x), skip",
                           mmap_path.name, magic)
            return 0
        if version != SHM_VERSION:
            logger.warning("[shm-upload] bad version %s (%d), skip",
                           mmap_path.name, version)
            return 0
        if n_cols == 0 or n_cols > 1024:
            logger.warning("[shm-upload] bad n_cols %s (%d), skip",
                           mmap_path.name, n_cols)
            return 0
        if row_count > capacity:
            logger.warning("[shm-upload] row_count>capacity %s (%d>%d), skip",
                           mmap_path.name, row_count, capacity)
            return 0
        # 行数据：row_count 行 × n_cols 列 × 8 字节（float64）
        return SHM_HEADER_SIZE + row_count * n_cols * 8

    def _upload_shm_raw_to_oss(self) -> bool:
        """把当天 SHM 目录的 mmap 文件（有效行二进制）打包上传到 OSS。

        SHM 是 collector 写的原始数据（float64，mdl_float_to_f64 decode 后的值），
        包含 tick/order/deal 三种 kind，按 code 分散成 quant_{kind}_{code}.mmap 文件。
        这里把整个目录的有效数据打成一个 tar.zst 上传，回放时解压还原目录，用 live
        engine 的 NativeShmReader 直接 mmap 读——跟实盘读取方式完全一致。

        关键：mmap 是 ftruncate 按 capacity 预分配的 sparse file，tarfile 不感知
        hole 会把整个虚拟大小读出来（膨胀到 TB 级）。所以只截取每个文件的 header +
        row_count × n_cols × 8 字节（有效行），跳过 capacity 空洞。

        与归档 parquet（{date}_tick/order/deal.parquet）的区别：
          - 归档 parquet：从 SHM 读出后加工（价格×100、Time微秒、去重排序），用于回测
          - SHM 原始包：mmap 二进制有效行原样，用于调试重放（用 live 逻辑读，对比差异）

        OSS 路径：{year}/{ym}/{date}/{date}_shm.tar.zst

        返回 True 表示成功上传（含 OSS 已存在跳过）；False 表示失败，调用方可重试。
        """
        date_str = self.trading_day
        year = date_str[:4]
        month = date_str[4:6]
        prefix = f"{year}/{year}{month}/{date_str}"
        shm_dir = Path(os.environ.get("NATIVE_SHM_DIR", "/data/quant/shm"))

        if not shm_dir.exists():
            logger.warning("[shm-upload] SHM dir not exists: %s, skip", shm_dir)
            return False

        # 统计 SHM 目录：实际磁盘块占用（du）和文件数
        shm_files = sorted(shm_dir.glob("*.mmap"))
        if not shm_files:
            logger.warning("[shm-upload] no .mmap files in %s, skip", shm_dir)
            return False
        total_disk = sum(f.stat().st_blocks * 512 for f in shm_files)
        logger.info("[shm-upload] %d files, %.1f GB on disk (sparse, du)",
                    len(shm_files), total_disk / 1e9)

        # 计算有效数据大小（header + row_count 行，跳过 capacity 空洞）。
        # _shm_effective_size 返回 0 表示 header 损坏，跳过该文件（不 fallback 到
        # 虚拟大小，否则会把 sparse hole 打进去膨胀到 TB 级）。
        pack_list = []  # [(path, eff_size), ...]
        skipped = 0
        for f in shm_files:
            eff = self._shm_effective_size(f)
            if eff > 0:
                pack_list.append((f, eff))
            else:
                skipped += 1
        if skipped:
            logger.warning("[shm-upload] %d files skipped (bad header)", skipped)
        if not pack_list:
            logger.error("[shm-upload] all files bad, abort")
            return False
        total_effective = sum(eff for _, eff in pack_list)
        logger.info("[shm-upload] %d valid files, effective data: %.1f GB (header+rows only)",
                    len(pack_list), total_effective / 1e9)

        try:
            bucket = self._get_oss_bucket()
        except Exception as exc:
            logger.error("[shm-upload] OSS bucket init failed: %s", exc)
            return False

        disk_dir = self._disk_output_dir / date_str
        disk_dir.mkdir(parents=True, exist_ok=True)

        # 决定压缩格式 + oss_key。zstd 优先，没装则 gzip。
        use_zstd = bool(shutil.which("zstd"))
        ext = ".tar.zst" if use_zstd else ".tar.gz"
        oss_key = f"{prefix}/{date_str}_shm{ext}"
        local_out = disk_dir / f"{date_str}_shm{ext}"

        # 跳过已上传的（同时检查 .tar.zst 和 .tar.gz 两种历史产物，
        # 避免换压缩格式后旧文件还在导致重复打包）
        already_uploaded = False
        for try_key in (oss_key,
                        f"{prefix}/{date_str}_shm.tar.zst",
                        f"{prefix}/{date_str}_shm.tar.gz"):
            if try_key == oss_key:
                continue
            try:
                bucket.head_object(try_key)
                logger.info("[shm-upload] OSS 已存在（历史格式）: %s, 跳过", try_key)
                already_uploaded = True
                break
            except Exception:
                pass
        if not already_uploaded:
            try:
                bucket.head_object(oss_key)
                logger.info("[shm-upload] OSS 已存在: %s, 跳过", oss_key)
                already_uploaded = True
            except Exception:
                pass
        if already_uploaded:
            return True

        t0 = time.time()

        if use_zstd:
            # 流式管道：tarfile（只写有效行）→ zstd stdin → 本地 .tar.zst
            # 避免：① 中间 tar 文件膨胀到虚拟大小；② tarfile 不感知 sparse hole。
            zstd_proc = subprocess.Popen(
                ["zstd", "-3", "-T4", "-f", "-o", str(local_out)],
                stdin=subprocess.PIPE,
            )
            try:
                with tarfile.open(fileobj=zstd_proc.stdin, mode="w|") as tar:
                    for fpath, eff_size in pack_list:
                        self._add_shm_to_tar(tar, fpath, eff_size)
                zstd_proc.stdin.close()
                rc = zstd_proc.wait(timeout=1800)
                if rc != 0:
                    raise RuntimeError(f"zstd exited {rc}")
            except Exception as exc:
                logger.error("[shm-upload] tar|zstd failed: %s", exc)
                zstd_proc.kill()
                local_out.unlink(missing_ok=True)
                return False
        else:
            # 无 zstd：fallback 用系统 gzip 管道（C 实现，比 Python tarfile w|gz 快
            # 3-5x）。compresslevel=1 优先速度（ratio 略差但 mmap 二进制已经很有规律）。
            logger.warning("[shm-upload] zstd not found, fallback to system gzip")
            gz_proc = subprocess.Popen(
                ["gzip", "-1", "-c"],
                stdin=subprocess.PIPE,
                stdout=open(str(local_out), "wb"),
            )
            try:
                with tarfile.open(fileobj=gz_proc.stdin, mode="w|") as tar:
                    for fpath, eff_size in pack_list:
                        self._add_shm_to_tar(tar, fpath, eff_size)
                gz_proc.stdin.close()
                gz_proc.stdout.close() if gz_proc.stdout else None
                rc = gz_proc.wait(timeout=3600)
                if rc != 0:
                    raise RuntimeError(f"gzip exited {rc}")
            except Exception as exc:
                logger.error("[shm-upload] tar|gzip failed: %s", exc)
                gz_proc.kill()
                local_out.unlink(missing_ok=True)
                return False

        compressed_size = local_out.stat().st_size
        logger.info("[shm-upload] compressed: %d MB in %.1fs (ratio %.1f%% vs effective)",
                    compressed_size // 1024 // 1024,
                    time.time() - t0,
                    compressed_size * 100 / total_effective if total_effective else 0)

        # 上传 OSS
        t2 = time.time()
        upload_ok = False
        try:
            if compressed_size > 100 * 1024 * 1024:
                # 大文件用断点续传
                import oss2
                oss2.resumable_upload(
                    bucket, oss_key, str(local_out),
                    store=oss2.ResumableStore(root=str(disk_dir / ".oss_resume")),
                    multipart_threshold=50 * 1024 * 1024,
                    part_size=20 * 1024 * 1024,
                    num_threads=4,
                )
            else:
                bucket.put_object_from_file(oss_key, str(local_out))
            logger.info("[shm-upload] uploaded %s in %.1fs (%d MB)",
                        oss_key, time.time() - t2, compressed_size // 1024 // 1024)
            upload_ok = True
        except Exception as exc:
            logger.error("[shm-upload] upload failed: %s", exc)

        # 清理本地压缩文件（磁盘空间有限）
        try:
            local_out.unlink()
        except OSError:
            pass

        logger.info("[shm-upload] total: %.1fs", time.time() - t0)
        return upload_ok

    def _add_shm_to_tar(self, tar, fpath: Path, eff_size: int) -> None:
        """把单个 mmap 文件的有效行（header + row_count 行）写入 tar 流。

        用自定义 TarInfo + fileobj，只读 eff_size 字节，跳过 capacity 空洞。
        tar 流式模式（w|）下不能用 tar.add（它会 seek），必须用 addfile +
        fileobj（addfile 精确读 ti.size 字节，正好是有效行大小）。
        """
        ti = tarfile.TarInfo(name=fpath.name)
        ti.size = eff_size
        ti.mtime = int(fpath.stat().st_mtime)
        ti.mode = 0o644
        # 只读 eff_size 字节（header + 有效行），不读 capacity 空洞。
        # tarfile.addfile 会从 fileobj 精确读 ti.size 字节，传入打开的文件句柄即可，
        # 无需把整文件 load 到内存（BytesIO 会占内存）。
        fobj = open(fpath, "rb")
        try:
            tar.addfile(ti, fobj)
        finally:
            fobj.close()

    def _archive_select_clause(self, kind: str) -> str:
        # Time/UpdateTime 编码对齐 Go converter（deeptrade opt_parquet_writer）：
        #   - Time = CST 转 UTC 的 Unix 微秒（epoch_us - 8h）
        #     Go 用 time.Local(CST) 构造后 UnixMicro()，本质就是 CST→UTC。
        #     DuckDB epoch_us 把 CST 时间字符串当 UTC，要减 28800 秒（8h）。
        #   - UpdateTime 保持 epoch_us（完整时间戳），暂不改成 Go 的偏移量格式，
        #     因为偏移量格式影响下游读取，且因子计算不依赖 UpdateTime。
        # 28800000000 = 28800 秒 × 1e6 微秒
        _TIME_UTC = "(epoch_us(x.Time) - 28800000000)"
        # 通联对"无价格限制"档位用 sentinel（999999999.0 等），×100 cast INT32 时
        # 溢出（10^11 > 2.1*10^9），导致整个 upload 失败。LEAST clip 到 INT32_MAX。
        # tick/order/deal 三类都可能有 sentinel，统一用 _PRICE_CLIP。
        _PRICE_CLIP = "LEAST(FLOOR(x.Price * 100 + 0.5), 2147483647)::INTEGER AS Price"
        if kind == "order":
            exprs = [
                "m.SECURITY_ID::INTEGER AS Code",
                f"{_TIME_UTC} AS Time",
                "epoch_us(x.UpdateTime) AS UpdateTime",
                "x.OrderID::INTEGER AS OrderID",
                "x.Side::TINYINT AS Side",
                _PRICE_CLIP,
                "x.Volume::BIGINT AS Volume",
                "x.OrderType::TINYINT AS OrderType",
                "x.SeqNum::INTEGER AS SeqNum",
            ]
        elif kind == "deal":
            exprs = [
                "m.SECURITY_ID::INTEGER AS Code",
                f"{_TIME_UTC} AS Time",
                "epoch_us(x.UpdateTime) AS UpdateTime",
                "x.SaleOrderID::BIGINT AS SaleOrderID",
                "x.BuyOrderID::BIGINT AS BuyOrderID",
                "x.Side::TINYINT AS Side",
                _PRICE_CLIP,
                "x.Volume::BIGINT AS Volume",
                "x.SeqNum::INTEGER AS SeqNum",
            ]
        elif kind == "tick":
            # 通联对"无涨跌停限制"代码(新股、停牌等)用 sentinel 填:
            #   HighLimitPrice = 999999999.9999, LowLimitPrice = 0.01
            # ×100 cast INT32 时溢出(10^11 > 2.1*10^9),导致整个 tick upload 失败。
            # LEAST(... , 2147483647) 把 sentinel clip 到 INT32_MAX,牺牲"无限制"语义
            # 但不丢这一行其他有效字段。
            _clip = "LEAST(FLOOR(x.{c} * 100 + 0.5), 2147483647)::INTEGER AS {c}"
            exprs = [
                "m.SECURITY_ID::INTEGER AS Code",
                f"{_TIME_UTC} AS Time",
                "epoch_us(x.UpdateTime) AS UpdateTime",
                _clip.format(c="CurrentPrice"),
                "x.TotalVolume::BIGINT AS TotalVolume",
            ]
            exprs += [_clip.format(c=c) for c in
                      ["PreClosePrice", "OpenPrice", "HighestPrice", "LowestPrice",
                       "HighLimitPrice", "LowLimitPrice", "IOPV"]]
            exprs += [
                "COALESCE(x.TradeNum, 0)::INTEGER AS TradeNum",
                "x.TotalBidVolume::BIGINT AS TotalBidVolume",
                "x.TotalAskVolume::BIGINT AS TotalAskVolume",
                _clip.format(c="AvgBidPrice"),
                _clip.format(c="AvgAskPrice"),
            ]
            exprs += [_clip.format(c=f"AskPrice{i}") for i in range(1, 11)]
            exprs += [f"COALESCE(x.AskVolume{i}, 0)::BIGINT AS AskVolume{i}" for i in range(1, 11)]
            exprs += [f"COALESCE(x.AskNum{i}, 0)::INTEGER AS AskNum{i}" for i in range(1, 11)]
            exprs += [_clip.format(c=f"BidPrice{i}") for i in range(1, 11)]
            exprs += [f"COALESCE(x.BidVolume{i}, 0)::BIGINT AS BidVolume{i}" for i in range(1, 11)]
            exprs += [f"COALESCE(x.BidNum{i}, 0)::INTEGER AS BidNum{i}" for i in range(1, 11)]
            exprs += ["x.SeqNum::INTEGER AS SeqNum"]
        else:
            raise ValueError(f"unsupported archive kind: {kind}")
        return ",\n                            ".join(exprs)

    def _log_archive_duplicate_stats(
        self,
        con,
        kind: str,
        chunk_dir: Path,
        map_tmp_path: Path,
        map_code_col: str,
    ) -> None:
        try:
            raw_rows, distinct_keys, dup_rows = con.execute(f"""
                WITH mapped AS (
                    SELECT
                        m.SECURITY_ID::INTEGER AS Code,
                        x.SeqNum::INTEGER AS SeqNum
                    FROM read_parquet('{chunk_dir}/*.parquet') x
                    JOIN read_parquet('{map_tmp_path}') m
                      ON regexp_extract(x.Code, '^\\d+') = m.{map_code_col}::VARCHAR
                      AND regexp_extract(x.Code, '\\.([A-Z]+)$', 1) = m.EXCHANGE_CD::VARCHAR
                ),
                grouped AS (
                    SELECT Code, SeqNum, COUNT(*) AS n
                    FROM mapped
                    GROUP BY Code, SeqNum
                )
                SELECT
                    COALESCE(SUM(n), 0)::BIGINT AS raw_rows,
                    COUNT(*)::BIGINT AS distinct_keys,
                    COALESCE(SUM(n - 1), 0)::BIGINT AS dup_rows
                FROM grouped
            """).fetchone()
            logger.info(
                "[native-archive] %s duplicate stats raw_rows=%d distinct_keys=%d dup_rows=%d",
                kind, int(raw_rows or 0), int(distinct_keys or 0), int(dup_rows or 0),
            )
        except Exception as exc:
            logger.warning("[native-archive] %s duplicate stats failed: %s", kind, exc)

    @staticmethod
    def _archive_output_columns(kind: str) -> list[str]:
        if kind == "order":
            return [
                "Code", "Time", "UpdateTime", "OrderID", "Side", "Price",
                "Volume", "OrderType", "SeqNum",
            ]
        if kind == "deal":
            return [
                "Code", "Time", "UpdateTime", "SaleOrderID", "BuyOrderID",
                "Side", "Price", "Volume", "SeqNum",
            ]
        if kind == "tick":
            cols = [
                "Code", "Time", "UpdateTime", "CurrentPrice", "TotalVolume",
                "PreClosePrice", "OpenPrice", "HighestPrice", "LowestPrice",
                "HighLimitPrice", "LowLimitPrice", "IOPV", "TradeNum",
                "TotalBidVolume", "TotalAskVolume", "AvgBidPrice",
                "AvgAskPrice",
            ]
            cols += [f"AskPrice{i}" for i in range(1, 11)]
            cols += [f"AskVolume{i}" for i in range(1, 11)]
            cols += [f"AskNum{i}" for i in range(1, 11)]
            cols += [f"BidPrice{i}" for i in range(1, 11)]
            cols += [f"BidVolume{i}" for i in range(1, 11)]
            cols += [f"BidNum{i}" for i in range(1, 11)]
            cols.append("SeqNum")
            return cols
        raise ValueError(f"unsupported archive kind: {kind}")

    def _validate_archive_times(
        self,
        con,
        kind: str,
        chunk_dir: Path,
        map_tmp_path: Path,
        map_code_col: str,
        tmp_file: Path,
    ) -> bool:
        """Validate merged archive Time/UpdateTime against source chunks."""
        rows_checked, time_bad, update_bad, dst_rows, src_rows = con.execute(f"""
            WITH src_raw AS (
                SELECT
                    m.SECURITY_ID::INTEGER AS Code,
                    x.SeqNum::INTEGER AS SeqNum,
                    (epoch_us(x.Time) - 28800000000) AS Time,
                    epoch_us(x.UpdateTime) AS UpdateTime
                FROM read_parquet('{chunk_dir}/*.parquet') x
                JOIN read_parquet('{map_tmp_path}') m
                  ON regexp_extract(x.Code, '^\\d+') = m.{map_code_col}::VARCHAR
                  AND regexp_extract(x.Code, '\\.([A-Z]+)$', 1) = m.EXCHANGE_CD::VARCHAR
            ),
            src AS (
                SELECT Code, SeqNum, Time, UpdateTime
                FROM (
                    SELECT
                        *,
                        ROW_NUMBER() OVER (
                            PARTITION BY Code, SeqNum
                            ORDER BY Time, UpdateTime
                        ) AS _rn
                    FROM src_raw
                )
                WHERE _rn = 1
            ),
            dst AS (
                SELECT Code, SeqNum, Time, UpdateTime
                FROM read_parquet('{tmp_file}')
            )
            SELECT
                COUNT(*) AS rows_checked,
                SUM(CASE WHEN dst.Time != src.Time THEN 1 ELSE 0 END) AS time_bad,
                SUM(CASE WHEN dst.UpdateTime != src.UpdateTime THEN 1 ELSE 0 END) AS update_bad,
                (SELECT COUNT(*) FROM dst) AS dst_rows,
                (SELECT COUNT(*) FROM src) AS src_rows
            FROM dst
            JOIN src USING (Code, SeqNum)
        """).fetchone()
        rows_checked = int(rows_checked or 0)
        time_bad = int(time_bad or 0)
        update_bad = int(update_bad or 0)
        dst_rows = int(dst_rows or 0)
        src_rows = int(src_rows or 0)
        if rows_checked == 0 or rows_checked != dst_rows or rows_checked != src_rows or time_bad or update_bad:
            logger.error(
                "[native-archive] %s time validation failed checked=%d dst_rows=%d src_rows=%d time_bad=%d update_bad=%d",
                kind, rows_checked, dst_rows, src_rows, time_bad, update_bad,
            )
            return False
        logger.info("[native-archive] %s time validation ok rows=%d", kind, rows_checked)
        return True

    def _archive_native_incremental(
        self,
        files_by_code: Dict[str, Dict[int, object]],
        kinds: Optional[Tuple[str, ...]] = None,
    ) -> bool:
        if not self._raw_archive_enabled:
            return True
        self._load_archive_offsets()
        archive_kinds = kinds or _DEFAULT_ARCHIVE_KINDS
        archive_ok = True
        max_rows_per_chunk = max(
            1,
            _env_int("ARCHIVE_SNAPSHOT_MAX_ROWS_PER_CHUNK", 100_000, minimum=1),
        )
        chunk_pause_sec = max(
            0.0,
            float(os.environ.get("ARCHIVE_SNAPSHOT_CHUNK_PAUSE_SEC", "0.2")),
        )
        for kind_name in archive_kinds:
            kind = _kind_by_name.get(kind_name)
            if kind is None:
                logger.warning("[native-archive] skip unsupported snapshot kind: %s", kind_name)
                continue
            frames = []
            frame_rows = 0
            pending_offsets: Dict[Tuple[str, int], int] = {}
            write_failed = False
            seen_path = False

            def flush_frames() -> bool:
                nonlocal frames, frame_rows, pending_offsets
                if not frames:
                    return True
                if not self._append_raw_to_disk(kind_name, pd.concat(frames, ignore_index=True)):
                    return False
                self._archive_offsets.update(pending_offsets)
                self._save_archive_offsets()
                frames = []
                frame_rows = 0
                pending_offsets = {}
                gc.collect()
                if chunk_pause_sec > 0:
                    time.sleep(chunk_pause_sec)
                return True

            for code, kinds in files_by_code.items():
                path = kinds.get(kind)
                if not path:
                    continue
                seen_path = True
                offset_key = (self._offset_path_key(path), kind)
                start = self._archive_offsets.get(offset_key, 0)
                try:
                    reader = NativeShmReader(path)
                    current = reader.refresh()
                    reader.close()
                    if current <= start:
                        continue
                    df = self._read_native_df(path, kind, code, start_row=start, end_row=current)
                    pending_offsets[offset_key] = current
                    if not df.empty:
                        frames.append(df)
                        frame_rows += len(df)
                        if frame_rows >= max_rows_per_chunk and not flush_frames():
                            logger.warning("[native-archive] stop snapshot kind=%s after chunk write failure", kind_name)
                            write_failed = True
                            break
                except Exception as exc:
                    write_failed = True
                    logger.warning("[native-archive] snapshot failed kind=%s code=%s: %s", kind_name, code, exc)
            if frames and not write_failed:
                if not flush_frames():
                    write_failed = True
            elif pending_offsets and not write_failed:
                self._archive_offsets.update(pending_offsets)
                self._save_archive_offsets()
            if not seen_path:
                logger.error("[native-archive] requested snapshot kind=%s but no SHM files found", kind_name)
                archive_ok = False
            if write_failed:
                logger.error("[native-archive] snapshot incomplete kind=%s", kind_name)
                archive_ok = False
        return archive_ok

    def _archive_loop(self) -> None:
        from datetime import timedelta
        from ..utils.notify import feishu_alert
        post_close_snapshot_kinds = self._parse_archive_kinds(
            os.environ.get("RAW_ARCHIVE_POST_CLOSE_SNAPSHOT_KINDS"),
            _DEFAULT_POST_CLOSE_ARCHIVE_KINDS,
        )
        post_close_upload_kinds = self._parse_archive_kinds(
            os.environ.get("RAW_ARCHIVE_POST_CLOSE_UPLOAD_KINDS"),
            post_close_snapshot_kinds,
        )
        post_close_upload_shm = _env_bool("RAW_ARCHIVE_POST_CLOSE_UPLOAD_SHM", False)
        post_close_snapshot_marker = "post_close_" + "_".join(post_close_snapshot_kinds) + "_snapshot"
        post_close_upload_marker = "post_close_" + "_".join(post_close_upload_kinds) + "_upload"
        logger.info("[native-archive] background archive loop started "
                    "(smart-sleep: 11:35/15:35 snapshot, upload after daily done, "
                    "post_close_snapshot_kinds=%s, post_close_upload_kinds=%s, post_close_upload_shm=%s)",
                    ",".join(post_close_snapshot_kinds),
                    ",".join(post_close_upload_kinds),
                    post_close_upload_shm)
        last_archive_date = ""
        archived_lunch = False
        archived_snapshot = False  # 15:35 SHM -> 本地 chunks
        archived_upload = False    # 15:35 snapshot + daily done -> OSS upload
        lunch_fail_alerted = False
        snapshot_fail_alerted = False
        while not self._stopped:
            try:
                today = date.today().isoformat()
                if today != last_archive_date:
                    last_archive_date = today
                    now_init = datetime.now()
                    archived_lunch = now_init.hour > 11 or (now_init.hour == 11 and now_init.minute >= 35)
                    archived_snapshot = self._archive_marker_done(post_close_snapshot_marker)
                    archived_upload = self._archive_marker_done(post_close_upload_marker)
                    self._uploaded_today = False
                    self._shm_uploaded_today = False
                    self._post_close_daily_done.clear()
                    lunch_fail_alerted = False
                    snapshot_fail_alerted = False

                now = datetime.now()
                h, m = now.hour, now.minute

                if h == 11 and m >= 35 and not archived_lunch:
                    files_by_code = self._scan_shm_files()
                    if files_by_code:
                        logger.info("[native-archive] lunch break snapshot starting...")
                        if self._archive_native_incremental(files_by_code):
                            archived_lunch = True
                            logger.info("[native-archive] lunch break snapshot done")
                            feishu_alert("[归档] 午间快照完成", f"{today}: kinds 快照落盘 OK")
                        elif not lunch_fail_alerted:
                            lunch_fail_alerted = True
                            logger.error("[native-archive] lunch break snapshot incomplete, will retry")
                            feishu_alert("[归档] 午间快照失败", f"{today}: 快照不完整, 将循环重试(每日仅告警一次)")
                        else:
                            logger.error("[native-archive] lunch break snapshot incomplete, will retry")

                # 15:35 post-close SHM snapshot freezes the raw archive input.
                # Tick files can keep growing after close, but post-15:00 rows
                # are not useful for factor/backtest parity.  15:35 在 15:10 daily
                # 计算之后，snapshot 完成后 daily_done 必为 True，可直接 upload。
                if h >= 15 and m >= 35 and not archived_snapshot:
                    files_by_code = self._scan_shm_files()
                    if files_by_code:
                        self._release_pool()
                        logger.info("[native-archive] post-close snapshot starting kinds=%s...",
                                    ",".join(post_close_snapshot_kinds))
                        if self._archive_native_incremental(files_by_code, kinds=post_close_snapshot_kinds):
                            archived_snapshot = True
                            self._mark_archive_done(post_close_snapshot_marker)
                            logger.info("[native-archive] post-close snapshot done")
                            feishu_alert("[盘后归档] 15:35 快照完成",
                                         f"{today}: kinds={','.join(post_close_snapshot_kinds)} 落盘 OK, 等日频完成后上传 OSS")
                        else:
                            logger.error("[native-archive] post-close snapshot incomplete, will retry")
                            if not snapshot_fail_alerted:
                                snapshot_fail_alerted = True
                                feishu_alert("[盘后归档] 15:35 快照失败", f"{today}: 快照不完整, 将循环重试(每日仅告警一次)")
                    else:
                        logger.warning("[native-archive] post-close snapshot pending: no SHM files found")

                daily_done = (
                    not self._raw_archive_wait_daily_done
                    or self._post_close_daily_done.is_set()
                )
                if archived_snapshot and not archived_upload and not daily_done:
                    logger.info("[native-archive] waiting for post-close daily calculation before OSS upload")

                # Upload as soon as the 15:35 snapshot chunks are written and
                # the 15:10 daily calculation has ended (daily_done).  Since
                # 15:35 > 15:10, daily_done is virtually always True here.
                #
                # Post-close order/deal archive is tracked with a durable marker,
                # so a pod restart after 15:35 can retry without depending on
                # in-memory _uploaded_today/_shm_uploaded_today flags.
                if (
                    archived_snapshot
                    and not archived_upload
                    and not self._archive_marker_done(post_close_upload_marker)
                    and daily_done
                ):
                    max_attempts = max(1, _env_int("ARCHIVE_UPLOAD_MAX_RETRIES", 3, minimum=1))
                    for attempt in range(1, max_attempts + 1):
                        if self._stopped:
                            break
                        if self._archive_marker_done(post_close_upload_marker):
                            break
                        logger.info("[native-archive] post-snapshot OSS upload attempt %d/%d starting... "
                                    "(parquet=%s, shm=%s, kinds=%s, include_shm=%s)",
                                    attempt, max_attempts,
                                    self._uploaded_today, self._shm_uploaded_today,
                                    ",".join(post_close_upload_kinds), post_close_upload_shm)
                        try:
                            if self._upload_raw_snapshot_now(
                                kinds=post_close_upload_kinds,
                                include_shm=post_close_upload_shm,
                            ):
                                self._mark_archive_done(post_close_upload_marker)
                        except Exception as exc:
                            logger.error("[native-archive] OSS upload attempt %d failed: %s",
                                         attempt, exc, exc_info=True)
                            feishu_alert("[盘后归档] OSS 上传异常",
                                         f"{today} 第{attempt}/{max_attempts}次: {exc!s}"[:200])
                        if self._archive_marker_done(post_close_upload_marker):
                            logger.info("[native-archive] post-snapshot OSS upload done (attempt %d)",
                                        attempt)
                            _pq = getattr(self, "_archive_parquet_note", "未知")
                            _sm = getattr(self, "_archive_shm_note",
                                          "shm=跳过" if not post_close_upload_shm else "未知")
                            feishu_alert("[盘后归档] OSS 上传完成",
                                         f"{today} 第{attempt}次成功 | parquet: {_pq} | {_sm}")
                            break
                        if attempt < max_attempts:
                            logger.warning("[native-archive] OSS upload attempt %d incomplete "
                                           "(parquet=%s, shm=%s), sleeping 300s before retry",
                                           attempt, self._uploaded_today, self._shm_uploaded_today)
                            for _ in range(300):
                                if self._stopped:
                                    break
                                time.sleep(1)
                    if not self._archive_marker_done(post_close_upload_marker):
                        logger.error("[native-archive] OSS upload gave up after %d attempts "
                                     "(parquet=%s, shm=%s)",
                                     max_attempts, self._uploaded_today, self._shm_uploaded_today)
                        feishu_alert("[盘后归档] OSS 上传放弃",
                                     f"{today} 重试{max_attempts}次未完成(parquet={self._uploaded_today}, "
                                     f"shm={self._shm_uploaded_today}), 明日不再自动重试, 需人工介入")
                        # 标记避免明天之前无限重试；日志已 ERROR 告警，人工介入。
                        archived_upload = True
                    else:
                        archived_upload = True

                # Snapshot/upload can run for minutes. Recompute before choosing
                # the next sleep target, otherwise a long lunch snapshot can
                # oversleep the 15:35 post-close trigger by its own duration.
                now = datetime.now()
                if not archived_lunch:
                    target = now.replace(hour=11, minute=35, second=0, microsecond=0)
                    if target <= now:
                        sleep_sec = 60.0
                    else:
                        sleep_sec = max(1, (target - now).total_seconds())
                elif not archived_snapshot:
                    target = now.replace(hour=15, minute=35, second=0, microsecond=0)
                    if target <= now:
                        sleep_sec = 60.0
                    else:
                        sleep_sec = max(1, (target - now).total_seconds())
                elif not archived_upload:
                    sleep_sec = 60.0
                else:
                    target = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
                    sleep_sec = max(1, (target - now).total_seconds())

                step = 60.0
                slept = 0.0
                while slept < sleep_sec and not self._stopped:
                    actual = min(step, sleep_sec - slept)
                    time.sleep(actual)
                    slept += actual
            except Exception as exc:
                logger.error("[native-archive] loop error: %s", exc, exc_info=True)
                time.sleep(60)

    def _mark_targets_consumed_locked(self) -> None:
        """Caller holds _open_position_cache_lock or accepts the race.
        Rename the disk cache to .consumed.csv (or unlink on rename failure)
        so subsequent pop() cannot replay the same targets.
        """
        if self.output_path is None or not self.trading_day:
            return
        p = self.output_path / f"{self.trading_day}_open_position_targets.csv"
        if not p.exists():
            return
        consumed = p.with_suffix(".consumed.csv")
        try:
            p.replace(consumed)
        except Exception as ren_exc:
            logger.warning("[open_position] rename-to-consumed failed %s: %s", p, ren_exc)
            try:
                p.unlink()
            except Exception:
                pass

    def _pop_open_position_targets(self) -> Optional[pd.DataFrame]:
        """One-shot consume of the current open_position targets.

        Returns the cached DataFrame and clears BOTH the in-memory slot and
        the on-disk cache file (rename to .consumed.csv). If memory is empty
        (e.g. pod restart mid-day), tries the on-disk cache; on successful
        read the disk file is also atomically renamed so a repeat pop() or
        a second schedule fire cannot replay the same targets and
        double-dispatch orders.

        Returns None when both caches are empty; the 9:30 caller fails closed.
        """
        with self._open_position_cache_lock:
            if self._open_position_cache is not None:
                cached = self._open_position_cache
                self._open_position_cache = None
                # 内存命中也要清盘，否则 pod 重启/重触发会再读一次
                self._mark_targets_consumed_locked()
                return cached
        # 内存没命中：尝试磁盘（pod 长跑后内存被清 / pod 重启场景）
        if self.output_path is not None and self.trading_day:
            p = self.output_path / f"{self.trading_day}_open_position_targets.csv"
            if p.exists():
                try:
                    # dtype=str 防止 "000338" 被 pandas 推断成 int → 丢失前导零 →
                    # positions_to_orders 匹配 broker 持仓失败、_order_symbol 路由失败
                    df = pd.read_csv(p, dtype={"code": str, "_code6": str})
                    # 原子标记已消费：rename 防止重复消费导致双单
                    self._mark_targets_consumed_locked()
                    logger.info("[open_position] loaded targets from disk cache: %s (%d rows)",
                                p, len(df))
                    return df
                except Exception as exc:
                    logger.warning("[open_position] disk cache read failed %s: %s", p, exc)
        return None

    def _pop_open_position_targets_memory(self) -> Optional[pd.DataFrame]:
        """Memory-only pop of precomputed open-position targets.

        9:30 消费路径: 只信本进程 open_precompute(9:1x)写入的内存缓存;
        磁盘缓存不消费(旧镜像/中断残留风险, 维持既有安全决策)。
        命中后同样把磁盘缓存 rename 成 consumed, 防任何路径重放。
        """
        with self._open_position_cache_lock:
            if self._open_position_cache is not None:
                cached = self._open_position_cache
                self._open_position_cache = None
                self._mark_targets_consumed_locked()
                return cached
        return None

    def _calculate_open_position_targets(self, end_time: str = "093000") -> None:
        """Run target inference and publish a one-shot memory/disk cache.

        Invoked synchronously by the 9:30 open-position schedule.

        设计要点：
        - Before Stage 1, use currently available opening ticks to remove
          confirmed unheld limit-up stocks without waiting for missing prices.
        - Stage 1 uses T-1 daily data/factors and the current broker holdings.
        - Stage 2 refreshes realtime ticks after target inference, then retries
          only target codes whose prices are still missing.
        - 任何失败都打告警日志后 fail closed；不再回退到旧的合并推理路径，
          避免绕过持仓校验和逐票行情重试。
        """
        t0 = time.time()
        # Capture the generation and verify it again before publishing so an
        # invalidated calculation cannot restore stale targets.
        with self._open_position_cache_lock:
            my_generation = self._open_position_cache_generation

        def _invalidated() -> bool:
            with self._open_position_cache_lock:
                return self._open_position_cache_generation != my_generation

        try:
            date_str = self.trading_day
            if not date_str:
                logger.warning("[open-position-targets] trading_day empty, skip")
                return

            # Ensure exact daily limits before target calculation. This runs on
            # the open-position lock, independently from minute factor compute.
            if not self._ensure_open_position_limit_prices():
                logger.warning(
                    "[open-position-targets] continuing target inference without complete "
                    "daily limits; only confirmed unheld limit-up buys will be filtered"
                )

            # 仅当 inference 模块暴露了拆分接口时才走快路径
            inference_module = os.environ.get(
                "INFERENCE_MODULE", "quant_platform.inference.tree_model_orders")
            try:
                import importlib
                tm = importlib.import_module(inference_module)
                targets_fn = getattr(tm, "inference_targets", None)
            except Exception as exc:
                logger.warning("[open-position-targets] cannot import %s: %s", inference_module, exc)
                targets_fn = None
            if targets_fn is None:
                logger.warning(
                    "[open-position-targets] %s has no inference_targets; split inference unavailable",
                    inference_module)
                return

            prev = self._prev_day_factors
            if prev is None or prev.empty:
                logger.warning("[open-position-targets] prev_day_factors empty, skip")
                return

            daily_basic_df = self._daily_basic_df
            tu_df = (self._trading_universe_df
                     if self._trading_universe_df is not None else None)

            # This live account snapshot is used by the optimizer.
            # Conversion fetches it again after inference for current delta sizing.
            portfolio_context = self._load_open_position_portfolio_context(
                date_str, end_time, "target inference")
            if portfolio_context is None:
                return
            tu_df = self._filter_open_position_limit_up_universe(
                tu_df, daily_basic_df, portfolio_context)

            # 计算 idx_comp（与 _write_results 行 1724-1727 等价）
            idx_comp_df = None
            try:
                universe_extra = {
                    "date": date_str,
                    "end_time": end_time,
                    "codes": _result_codes(prev) if hasattr(prev, "columns") else [],
                    "factor_result": prev,
                    "idx_cons_df": self._idx_cons_df,
                }
                idx_comp_df = compute_index_composition(
                    daily_basic_df, universe_extra,
                    trading_day=date_str,
                    idx_cons_cache=self._idx_cons_cache,
                )
            except Exception as exc:
                logger.warning("[open-position-targets] idx_comp failed (continue without): %s", exc)

            logger.info("[open-position-targets] starting tree_model inference for date=%s (gen=%d)",
                        date_str, my_generation)
            positions = targets_fn(
                date_str=date_str,
                end_time=end_time,
                prev_day_factors_df=prev,
                intraday_factors_df=prev,  # open_position 用 prev_day 当 intraday
                daily_basic_df=daily_basic_df,
                trading_universe_df=tu_df,
                index_composition_df=idx_comp_df,
                portfolio_context=portfolio_context,
            )

            if positions is None or positions.empty:
                logger.error(
                    "[open-position-targets] targets empty, fail closed (date=%s)", date_str)
                return

            # Heavy inference can take tens of seconds. Re-check generation so
            # invalidation during the run prevents stale target publication.
            if _invalidated():
                logger.warning(
                    "[open-position-targets] cache invalidated during inference (gen moved from %d), "
                    "dropping %d rows to avoid stale-cache replay",
                    my_generation, len(positions))
                return

            # 写盘是慢 I/O，不能放在 cache_lock 里（会阻塞 pop/invalidate）。
            # 先写 tmp 文件，然后拿锁一次性做：再次确认 generation → replace
            # 成正式 cache 名 → 写内存。任何中途失效都把 tmp 删掉，确保磁盘上
            # 不会残留 fallback 之后才落地的陈旧 target。
            cache_path: Optional[Path] = None
            tmp_path: Optional[Path] = None
            if self.output_path is not None:
                cache_path = self.output_path / f"{date_str}_open_position_targets.csv"
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                # 用 pid+threadid+ts 命名避免多个计算实例撞名
                tmp_path = cache_path.with_name(
                    f"{cache_path.name}.tmp.{os.getpid()}.{threading.get_ident()}.{int(time.time()*1000)}"
                )
            try:
                if tmp_path is not None:
                    positions.to_csv(tmp_path, index=False)
            except Exception as exc:
                logger.warning("[open-position-targets] tmp cache write failed: %s", exc)
                tmp_path = None  # 写盘失败仍允许写内存（pop 时由 mark-consumed 兜底）

            # 关键段：再次检查 generation → 原子 replace → 写内存。
            with self._open_position_cache_lock:
                if self._open_position_cache_generation != my_generation:
                    logger.warning(
                        "[open-position-targets] generation changed before publish (gen=%d → %d), "
                        "dropping disk and memory write",
                        my_generation, self._open_position_cache_generation)
                    if tmp_path is not None and tmp_path.exists():
                        try:
                            tmp_path.unlink()
                        except Exception:
                            pass
                    return
                # 原子 rename tmp → 正式 cache。rename 后才对消费端可见。
                if tmp_path is not None and tmp_path.exists():
                    try:
                        tmp_path.replace(cache_path)
                        logger.info("[open-position-targets] published disk cache: %s", cache_path)
                        # 上传目标持仓到 OSS（持久化：优化器解的完整 targets，
                        # 节点缩容后本地 csv 会丢，OSS 留档供事后重算行业 exposure）
                        try:
                            _upload_to_oss(positions, date_str, "open-position-targets",
                                           category="targets")
                        except Exception as oss_exc:
                            logger.warning("[open-position-targets] OSS upload failed: %s", oss_exc)
                    except Exception as exc:
                        logger.warning("[open-position-targets] rename tmp→cache failed: %s", exc)
                        try:
                            tmp_path.unlink()
                        except Exception:
                            pass
                self._open_position_cache = positions

            logger.info(
                "[open-position-targets] targets ready: %d rows in %.1fs",
                len(positions), time.time() - t0,
            )
        except Exception as exc:
            logger.error("[open-position-targets] failed: %s", exc, exc_info=True)

    def _load_open_position_portfolio_context(
        self,
        date_str: str,
        end_time: str,
        purpose: str,
        log_tag: str = "open_position",
        retries_override: Optional[int] = None,
        delay_override: Optional[float] = None,
        request_timeout: Optional[float] = None,
    ):
        """Fetch a verified live holdings snapshot, retrying before fail-closed."""
        retries = (retries_override if retries_override is not None else
                   _env_int("OPEN_POSITION_CONTEXT_RETRIES", 3, minimum=1))
        delay = (delay_override if delay_override is not None else
                 _env_float("OPEN_POSITION_CONTEXT_RETRY_DELAY", 1.0, minimum=0.0))
        if self.portfolio_context_fn is None:
            logger.error("[%s] portfolio_context_fn unavailable for %s", log_tag, purpose)
            return None

        for attempt in range(retries):
            try:
                supports_timeout = False
                if request_timeout is not None:
                    try:
                        supports_timeout = (
                            "request_timeout" in
                            inspect.signature(self.portfolio_context_fn).parameters
                        )
                    except (TypeError, ValueError):
                        pass
                if supports_timeout:
                    context = self.portfolio_context_fn(
                        date_str, end_time, request_timeout=request_timeout)
                else:
                    context = self.portfolio_context_fn(date_str, end_time)
            except Exception as exc:
                logger.error(
                    "[%s] holdings fetch failed for %s (%d/%d): %s",
                    log_tag, purpose, attempt + 1, retries, exc)
                context = None

            meta = getattr(context, "meta", None) if context is not None else None
            if isinstance(meta, dict) and meta.get("positions_usable") is True:
                return context

            if context is not None:
                logger.error(
                    "[%s] holdings unusable for %s (%d/%d): stale=%s source=%s",
                    log_tag, purpose, attempt + 1, retries,
                    (meta or {}).get("positions_stale"),
                    (meta or {}).get("source_kind", ""),
                )
            if attempt < retries - 1:
                time.sleep(delay)

        logger.error(
            "[%s] holdings unavailable after %d attempts for %s; "
            "fail closed without target calculation or orders",
            log_tag, retries, purpose)
        return None

    def _invalidate_open_position_targets(self) -> None:
        """Drop the in-memory/on-disk target cache and bump its generation.

        A generation counter prevents a stale calculation from publishing after
        invalidation and being consumed by a later trigger.

        Safe to call multiple times.
        """
        with self._open_position_cache_lock:
            self._open_position_cache = None
            self._open_position_cache_generation += 1
            gen = self._open_position_cache_generation
        if self.output_path is not None and self.trading_day:
            p = self.output_path / f"{self.trading_day}_open_position_targets.csv"
            if p.exists():
                try:
                    p.unlink()
                    logger.info("[open_position] removed stale target cache (gen=%d): %s",
                                gen, p)
                except Exception as exc:
                    logger.warning("[open_position] cache unlink failed %s: %s", p, exc)

    def _run_index_open_safe(self, slug: str) -> None:
        """{slug}_open schedule 入口: 9:30 实盘执行(预建包/预计算 targets → 产品账户),
        异常全吞 + 飞书告警, 不影响全指主链路。"""
        try:
            from ..utils.notify import feishu_alert
            td = self.trading_day
            if not td:
                logger.error("[%s_open] trading_day empty, skip", slug)
                return
            prod = self._index_product(slug)
            # 9:26 预建的订单包(剔除/重分配/差额/预检全过)直接推送 —
            # 9:30 只剩一个推送动作; 预建缺失/为空走现场路径兜底
            pre_orders = self._index_preflight_orders.get(slug)
            self._index_preflight_orders[slug] = None
            if pre_orders is not None and not pre_orders.empty:
                broker = prod.broker
                logger.info("[%s_open] pushing prebuilt orders: %d rows", slug, len(pre_orders))
                # 与全指 9:30 同口径的最后一道涨停闸: 9:26 预建后新封板
                # (9:26→9:30 间)的"未持有且涨停"买单在推送前剔除 — 全指的
                # 转换核(positions_to_orders)内置同款, 预建包路径必须对齐
                # (2026-11-06 实例: 603381/603657 封板买单推出去打不进,
                # VWAP 过期终态, 权重缺口留到 14:51)。已持有的票不剔 —
                # 卖出/加仓不受一字板影响。剔除后剩余买单不放大(权重缺口
                # 由尾盘调仓补), 与全指 9:30 行为一致。
                try:
                    held = set()
                    pos_df = getattr(broker.get_positions(td), "positions", None)
                    if pos_df is not None and not pos_df.empty and "code" in pos_df.columns:
                        held = {str(c).split(".")[0].zfill(6)
                                for c in pos_df["code"]}
                    latest2 = {
                        **(self._auction_prices or {}),
                        **(self._snapshot_latest_prices() or {}),
                    }
                    limits2 = dict(self._daily_limit_prices) if self._daily_limit_prices else {}
                    if latest2 and limits2:
                        pre_orders, dropped_buys = _drop_limit_up_buy_orders(
                            pre_orders, held, latest2, limits2)
                        if dropped_buys:
                            logger.warning("[%s_open] 推送前剔除 9:26 后新封板"
                                           "的未持有涨停买单 %d 只: %s",
                                           slug, len(dropped_buys), sorted(dropped_buys)[:10])
                            feishu_alert(f"{slug}-推送前剔涨停",
                                         f"{td}: 剔除 {len(dropped_buys)} 只 9:26 后"
                                         f"新封板的未持有买单: {sorted(dropped_buys)[:10]}")
                except Exception as exc:
                    logger.warning("[%s_open] 推送前涨停闸失败(继续推单): %s", slug, exc)
                if not broker.push_orders(pre_orders, td):
                    raise RuntimeError(f"{slug}_open: prebuilt order push rejected")
                try:
                    pre_orders.to_csv(prod.spec.out_dir / f"{slug}_open_orders_{td}.csv",
                                      index=False)
                except Exception:
                    pass
                orders = pre_orders
            else:
                # 预计算(9:1x)的 targets 一次性消费; 竞价价(auction_fetch 9:26
                # 已取)+涨跌停表传给执行链, 剔除"未持有且一字涨停"的买单;
                # 竞价价缺失时回退 SHM 实时价, 再缺则不过滤直接推(调仓优先)
                pre_targets = self._index_open_targets.get(slug)
                self._index_open_targets[slug] = None
                if pre_targets is not None:
                    logger.info("[%s_open] using precomputed targets: %d rows",
                                slug, len(pre_targets))
                # 定价优先级: 竞价价(9:26 第三方)逐票优先, SHM 盘口价补缺,
                # 再缺则订单链内部回退持仓实时价/收盘价 — 合并而非二选一,
                # 竞价取价部分缺失的票也能拿到 9:30 前最后一笔实时价。
                latest = {**self._snapshot_latest_prices(),
                          **(self._auction_prices or {})}
                limits = dict(self._daily_limit_prices) if self._daily_limit_prices else None
                orders = prod.run_open(
                    td,
                    targets_override=pre_targets,
                    latest_prices=latest or None,
                    limit_prices=limits or None,
                )
            n = 0 if orders is None else len(orders)
            logger.info("[%s_open] done trading_day=%s orders=%d", slug, td, n)
            feishu_alert(f"{slug}-开盘执行完成", f"{td}: 推单 {n} 笔")
        except Exception as exc:
            logger.error("[%s_open] failed: %s", slug, exc, exc_info=True)
            try:
                from ..utils.notify import feishu_alert
                feishu_alert(f"{slug}-开盘执行失败", f"{self.trading_day}: {exc}")
            except Exception:
                pass

    def _run_index_signal_safe(self, slug: str) -> None:
        """{slug}_signal schedule 入口: 产出产品独立信号, 异常全吞。

        与全指信号共用引擎进程, 但基准经参数传递(spec.benchmark_code),
        不写进程 env — 全指主链路完全不受影响。等待当天 daily 因子
        上传 OSS(最多 10 分钟)后运行; 任何失败只记 ERROR 日志。
        """
        try:
            from ..inference.index_product import daily_factors_ready
            td = self.trading_day
            if not td:
                logger.error("[%s_signal] trading_day empty, skip", slug)
                return
            for _ in range(20):
                if daily_factors_ready(td):
                    break
                time.sleep(30)
            else:
                logger.error("[%s_signal] 等待 daily 因子超时(10min), skip", slug)
                return
            # push=False: 15:12 是盘后信号(产出 targets), 实盘执行在次日
            # 9:30 {slug}_open 现场推理 — 盘后推真单只会收获拒绝或被客户端
            # 排队到次日开盘(与 9:30 现场单双倍成交, 20261104 发现的隐患)。
            self._index_product(slug).run_signal(td, push=False)
            logger.info("[%s_signal] done trading_day=%s", slug, td)
        except Exception as exc:
            logger.error("[%s_signal] failed: %s", slug, exc, exc_info=True)

    def _run_index_position_safe(self, slug: str) -> None:
        """{slug}_position schedule 入口: 14:5x 实盘调仓(当天现算因子 → 产品账户),
        异常全吞 + 飞书告警, 不影响全指主链路。

        内部优先用引擎内存直传的 14:50 因子(全产品共享同一份全市场因子);
        缺失则等待 {td}_145000_daily.csv(最多 10 分钟) —
        全指 14:50 因子没出来时本产品同步不交易(fail 一致), 超时飞书告警。
        """
        try:
            td = self.trading_day
            if not td:
                logger.error("[%s_position] trading_day empty, skip", slug)
                return
            orders = self._index_product(slug).run_position(
                td, latest_prices=self._snapshot_latest_prices(),
                factor_df=getattr(self, "_daily_position_factors", None))
            n = 0 if orders is None else len(orders)
            logger.info("[%s_position] done trading_day=%s orders=%d", slug, td, n)
            from ..utils.notify import feishu_alert
            feishu_alert(f"{slug}-14:50调仓完成", f"{td}: 推单 {n} 笔")
        except Exception as exc:
            logger.error("[%s_position] failed: %s", slug, exc, exc_info=True)
            try:
                from ..utils.notify import feishu_alert
                feishu_alert(f"{slug}-14:50调仓失败", f"{self.trading_day}: {exc}")
            except Exception:
                pass

    # ── 9:30 前预计算(容错窗口) ─────────────────────────────────────
    def _run_open_precompute_safe(self) -> None:
        """open_precompute schedule 入口: 9:30 前预计算两产品建仓 targets。

        提早算的核心价值是容错: 计算失败在 9:1x 即刻飞书告警, 留出人工
        补救窗口(重跑/手动处置), 而不是 9:30 当场 fail closed 零余量。
        9:30 open_position / 9:31 csi2000_open 优先消费本进程内存缓存;
        预计算失败或缺失时它们回退当场重算(与未预计算时完全一致)。
        """
        from ..utils.notify import feishu_alert
        td = self.trading_day
        if not td:
            logger.error("[open_precompute] trading_day empty, skip")
            return

        # ── 全指: 与 9:30 完全同一条 targets 计算, 提前到 9:1x ──
        self._open_position_running.set()
        try:
            with self._compute_lock:
                self._invalidate_open_position_targets()
                self._calculate_open_position_targets()
            with self._open_position_cache_lock:
                n_qz = 0 if self._open_position_cache is None else len(self._open_position_cache)
            feishu_alert("全指-建仓预计算完成", f"{td}: {n_qz} 只 targets(9:30 直接推单)")
        except Exception as exc:
            logger.error("[open_precompute] 全指预计算失败: %s", exc, exc_info=True)
            feishu_alert("全指-建仓预计算失败(9:30 回退当场计算)",
                         f"{td}: {exc}")
        finally:
            self._open_position_running.clear()

        # ── 各外挂产品: T-1 因子现场推理 targets, 内存缓存供 9:3x 消费 ──
        from ..inference.index_product import resolve_recent_factor_date
        for slug in self._index_specs:
            try:
                factor_date = resolve_recent_factor_date(td)
                targets = self._index_product(slug).run_signal(
                    td, factor_date=factor_date, push=False)
                self._index_open_targets[slug] = targets
                feishu_alert(f"{slug}-建仓预计算完成",
                             f"{td}: {len(targets)} 只 targets(因子={factor_date}, 9:3x 直接推单)")
            except Exception as exc:
                self._index_open_targets[slug] = None
                logger.error("[open_precompute] %s 预计算失败: %s", slug, exc, exc_info=True)
                feishu_alert(f"{slug}-建仓预计算失败(9:3x 回退当场计算)",
                             f"{td}: {exc}")

    # ── 10 分钟交易方案·推理测试挂钩(仅测试 Pod, env 默认关) ──────────
    @staticmethod
    def _minute_trade_test_points() -> frozenset:
        """10 分钟推理测试的固定触发时间点(HH, MM)。

        默认盘中 22 个点: 9:40→11:20 与 13:10→14:40 每 10 分钟一个 —
        避开 9:30 开盘建仓(留 10 分钟稳定期)与 14:50 尾盘调仓(留 10 分钟
        缓冲), 午休 11:30-13:00 无行情不触发。
        env MINUTE_TRADE_TEST_TIMES="HH:MM,HH:MM,..." 可覆盖。
        """
        raw = os.environ.get("MINUTE_TRADE_TEST_TIMES", "")
        if raw.strip():
            points = set()
            for item in raw.split(","):
                item = item.strip()
                parts = item.split(":")
                try:
                    h, m = int(parts[0]), int(parts[1])
                except (ValueError, IndexError):
                    logger.warning("[minute-trade-test] 忽略无效时间点: %r", item)
                    continue
                if 0 <= h < 24 and 0 <= m < 60:
                    points.add((h, m))
            return frozenset(points)
        return frozenset(
            [(9, m) for m in (40, 50)]
            + [(10, m) for m in (0, 10, 20, 30, 40, 50)]
            + [(11, m) for m in (0, 10, 20)]
            + [(13, m) for m in (10, 20, 30, 40, 50)]
            + [(14, m) for m in (0, 10, 20, 30, 40)]
        )

    def _drop_and_renormalize_targets(self, targets: Optional[pd.DataFrame],
                                      portfolio_context,
                                      price_source: Optional[dict] = None) -> Optional[pd.DataFrame]:
        """剔除"未持有且已涨停"的目标票, 释放权重按比例重分配给剩余票。

        price_source 优先用竞价价(auction_fetch 9:26), 为空回退 SHM 实时价;
        拿不到价格的票默认未涨停(不剔除不重分配, 调仓优先)。等比放大回
        原权重和 — 剔除涨停不降低资金利用率(用户要求最大资金利用率)。
        """
        if targets is None or targets.empty or not price_source:
            return targets
        limits = self._daily_limit_prices or {}
        if not limits:
            return targets
        pos = getattr(portfolio_context, "positions", None)
        held: set = set()
        if pos is not None and not getattr(pos, "empty", True) and "code" in pos.columns:
            held = {str(c).split(".")[0].zfill(6) for c in pos["code"]}
        col = "_code6" if "_code6" in targets.columns else "code"
        rows, dropped = [], []
        for _, r in targets.iterrows():
            code6 = str(r[col]).split(".")[0].zfill(6)
            lim = limits.get(code6)
            px = float(price_source.get(code6, 0) or 0)
            if (code6 not in held and lim is not None and px > 0
                    and float(lim[0]) > 0 and px >= float(lim[0])):
                dropped.append(code6)
                continue
            rows.append(r)
        if not dropped:
            return targets
        pre_sum = float(pd.to_numeric(targets["position"], errors="coerce").fillna(0).sum())
        out = pd.DataFrame(rows).reset_index(drop=True)
        post_sum = float(pd.to_numeric(out["position"], errors="coerce").fillna(0).sum())
        if post_sum > 0:
            out["position"] = (pd.to_numeric(out["position"], errors="coerce").fillna(0)
                               * (pre_sum / post_sum))
        logger.warning("[open_position] 竞价剔除未持有涨停 %d 只: %s; "
                       "释放权重 %.2f%% 已按比例重分配给剩余票",
                       len(dropped), dropped[:10], (pre_sum - post_sum) * 100)
        return out

    def _run_auction_fetch_safe(self) -> None:
        """auction_fetch schedule 入口: 9:26 取集合竞价价并判定一字涨停。

        竞价 9:25 撮合发布开盘价 → 9:26 第三方行情已刷新今日时间戳。
        对两产品预计算 targets 的全部票取竞价价, 与涨跌停表比对标记
        "未持有且一字涨停"的票, 存 self._auction_prices 供 9:30 推单过滤。
        尽力而为: 任何失败只飞书告警降级(9:30 不过滤直接推), 绝不阻断调仓。
        """
        from ..utils.notify import feishu_alert
        td = self.trading_day
        if not td:
            logger.error("[auction_fetch] trading_day empty, skip")
            return
        try:
            codes: set = set()
            # 全部产品预计算 targets 的票(peek 不消费)
            with self._open_position_cache_lock:
                qz = self._open_position_cache
            if qz is not None and not qz.empty:
                col = "_code6" if "_code6" in qz.columns else "code"
                codes |= {str(c).split(".")[0].zfill(6) for c in qz[col]}
            for slug, targets in self._index_open_targets.items():
                if targets is not None and not targets.empty:
                    col = "_code6" if "_code6" in targets.columns else "code"
                    codes |= {str(c).split(".")[0].zfill(6) for c in targets[col]}
            if not codes:
                feishu_alert("竞价取价-无预计算targets", f"{td}: 9:10 预计算缺失, "
                             "9:30 按原逻辑当场计算, 本步跳过")
                return
            prices = self._snapshot_target_prices_from_external(codes) or {}
            self._auction_prices = {str(k).split(".")[0].zfill(6): float(v)
                                    for k, v in prices.items() if float(v or 0) > 0}
            limit_hits = sorted(
                c for c, px in self._auction_prices.items()
                if c in self._daily_limit_prices
                and float(self._daily_limit_prices[c][0]) > 0
                and px >= float(self._daily_limit_prices[c][0]))
            if len(self._auction_prices) < len(codes):
                feishu_alert("竞价取价-部分缺失", (
                    f"{td}: 取到 {len(self._auction_prices)}/{len(codes)} 只"
                    f"(缺失部分 9:30 不过滤直接推)"))
            if limit_hits:
                feishu_alert("竞价一字涨停", f"{td}: {len(limit_hits)} 只开盘涨停将剔除买单: "
                             f"{limit_hits[:15]}")
            logger.info("[auction_fetch] 竞价价 %d/%d 只, 一字涨停 %d 只",
                        len(self._auction_prices), len(codes), len(limit_hits))

            # ── 全指: 剔除+重分配提前到 9:26(新代码的风险前移; 9:30 幂等
            #    重跑作兜底) ──
            try:
                with self._open_position_cache_lock:
                    qz = self._open_position_cache
                if qz is not None and not qz.empty:
                    pctx = self._load_open_position_portfolio_context(
                        td, "093000", "auction-preflight")
                    if pctx is not None:
                        filtered = self._drop_and_renormalize_targets(
                            qz, pctx, price_source=self._auction_prices)
                        with self._open_position_cache_lock:
                            self._open_position_cache = filtered
                        feishu_alert("全指-竞价预检完成",
                                     f"{td}: targets {len(filtered)} 只已剔除涨停并重分配, "
                                     "9:30 直接转单")
            except Exception as exc:
                logger.warning("[auction_fetch] 全指预检失败(9:30 兜底重跑): %s", exc)

            # ── 各外挂产品: 剔除+重分配+差额+资金预检全跑, 预建订单包 ──
            for slug in self._index_specs:
                try:
                    if self._index_open_targets.get(slug) is not None:
                        prod = self._index_product(slug)
                        self._index_open_targets[slug] = self._drop_and_renormalize_targets(
                            self._index_open_targets[slug], prod.broker.get_positions(td),
                            price_source=self._auction_prices)
                        orders = prod.run_open(
                            td,
                            targets_override=self._index_open_targets[slug],
                            latest_prices=self._auction_prices or None,
                            limit_prices=dict(self._daily_limit_prices) or None,
                            push=False)
                        self._index_preflight_orders[slug] = orders
                        n = 0 if orders is None else len(orders)
                        buys = 0 if orders is None else int((orders["side"] == "buy").sum())
                        amt = 0.0 if orders is None else float(
                            (orders["volume"] * orders["price"]).sum()) / 1e4
                        feishu_alert(f"{slug}-订单包预建完成",
                                     f"{td}: {n} 笔(买{buys}), 总额 {amt:.0f}万 — 9:30 直接推")
                except Exception as exc:
                    self._index_preflight_orders[slug] = None
                    logger.error("[auction_fetch] %s 预建失败(9:30 走现场路径): %s",
                                 slug, exc, exc_info=True)
                    feishu_alert(f"{slug}-订单包预建失败(9:30 现场算)", f"{td}: {exc}")
        except Exception as exc:
            self._auction_prices = {}
            logger.error("[auction_fetch] failed: %s", exc, exc_info=True)
            feishu_alert("竞价取价失败-降级不过滤", f"{td}: {exc} (9:30 直接推单)")

    def _run_minagg_clock_tick_safe(self) -> None:
        """minagg 盘中时钟 tick 包装: 每分钟被调度一次, 只在 MINAGG_CLOCKS
        命中的分钟执行; 任何异常只告警, 不影响其他调度。"""
        from .minagg_clock import run_minagg_clock_tick
        try:
            run_minagg_clock_tick(self)
        except Exception as exc:
            logger.error("[minagg] clock tick failed: %s", exc, exc_info=True)

    def _run_minagg_daily_safe(self) -> None:
        """minagg 收盘全天档包装(15:02, 次日推理的 v2 前日输入)。"""
        from .minagg_clock import run_minagg_daily
        try:
            run_minagg_daily(self)
        except Exception as exc:
            logger.error("[minagg-daily] failed: %s", exc, exc_info=True)

    def _run_minagg_live_upload_safe(self) -> None:
        """实盘 V2 窗口 → OSS 持久化包装(盘中周期执行, 幂等)。失败飞书
        告警 —— 当天不上传, 次日早档就少一级实盘来源。"""
        from ..inference.eileen_shadow import upload_live_windows_oss
        try:
            n = upload_live_windows_oss(self)
            logger.info("[minagg-live-upload] done: %d files", n)
        except Exception as exc:
            logger.error("[minagg-live-upload] failed: %s", exc, exc_info=True)
            try:
                from ..utils.notify import feishu_alert
                feishu_alert("[minagg-live-upload] 窗口上传失败",
                             f"{self.trading_day}: {type(exc).__name__}: {str(exc)[:200]}")
            except Exception:
                logger.warning("[minagg-live-upload] 飞书告警失败", exc_info=True)

    def _run_eileen_shadow_tick_safe(self) -> None:
        """eileen 双产品影子推理 tick 包装(六档出仓位不推单,
        EILEEN_SHADOW_ENABLED 未开启时零影响)。"""
        from ..inference.eileen_shadow import run_eileen_shadow_tick
        try:
            run_eileen_shadow_tick(self)
        except Exception as exc:
            logger.error("[eileen-shadow] tick failed: %s", exc, exc_info=True)

    def _compute_minute_daily(self, schedule) -> None:
        """minute_daily 计算包装: 因子算完后, 在固定时间点(默认盘中每 10
        分钟一个, 见 _minute_trade_test_points)用最新滚动因子追加双产品推理。

        MINUTE_TRADE_TEST 未开启时与 _compute_and_output 完全等价(生产
        COMPUTE_SCHEDULES 不含 minute_daily, 双保险零影响)。推理只出
        targets(全指 inference + 2000 run_csi2000_signal 虚盘), 不构建
        订单、不触碰任何网关 — 验证"分钟滚动因子 → 10min 双推理"链路的
        正确性与耗时, 为 10 分钟交易版供数据。
        """
        self._compute_and_output(schedule)
        if os.environ.get("MINUTE_TRADE_TEST", "").lower() not in {"1", "true", "yes", "y", "on"}:
            return
        now = datetime.now()
        if (now.hour, now.minute) not in self._minute_trade_test_points():
            return
        try:
            self._minute_trade_test_infer()
        except Exception as exc:
            logger.error("[minute-trade-test] 推理失败: %s", exc, exc_info=True)

    def _minute_trade_test_infer(self) -> None:
        """读最新 daily-rolling 滚动因子, 全指与各外挂产品分别推理并落 targets CSV。

        产物: {FACTOR_OUTPUT_PATH}/minute-trade-test/{td}_{HHMMSS}_{quanzhi|{slug}}_targets.csv
        """
        import time as _time
        from ..inference.index_product import VirtualBrokerAdapter
        from ..inference.tree_model_inference import inference as _inference

        td = self.trading_day
        if not td or not self.output_path:
            return
        rolling_dir = Path(str(self.output_path)) / "daily-rolling"
        # 取最新滚动因子文件(计算线程刚写完; 解析失败=半文件 → 短重试)
        fpath, fdf = None, None
        for _ in range(3):
            files = sorted(rolling_dir.glob(f"{td}_*.csv")) if rolling_dir.is_dir() else []
            if files:
                cand = files[-1]
                try:
                    df = pd.read_csv(cand)
                    if len(df) > 100:
                        fpath, fdf = cand, df
                        break
                except Exception:
                    pass
            time.sleep(1)
        if fdf is None:
            logger.warning("[minute-trade-test] 无可用滚动因子(daily-rolling/), 跳过本轮")
            return
        tag = fpath.stem.split("_")[-1]           # HHMMSS
        out_dir = rolling_dir.parent / "minute-trade-test"
        out_dir.mkdir(parents=True, exist_ok=True)
        # inference() 强制要求 portfolio_context(空仓也要可验证); 测试 Pod
        # 无网关, 用虚盘空持仓 ctx(市值 0, 总资产 1000万虚拟)
        vctx = VirtualBrokerAdapter(
            next(iter(self._index_specs.values()))).get_positions(td)
        t0 = _time.time()
        tz = _inference(
            td, "150000",
            prev_day_factors_df=fdf, intraday_factors_df=fdf,
            daily_basic_df=self._daily_basic_df,
            trading_universe_df=self._trading_universe_df,
            index_composition_df=self._idx_cons_df,
            portfolio_context=vctx,
        )
        if tz is None or tz.empty:
            raise RuntimeError("全指推理未产出 targets")
        tz.to_csv(out_dir / f"{td}_{tag}_quanzhi_targets.csv", index=False)
        logger.info("[minute-trade-test] 全指: %d 只 targets, %.1fs (因子=%s)",
                    len(tz), _time.time() - t0, fpath.name)
        for slug in self._index_specs:
            t1 = _time.time()
            tp = self._index_product(slug).run_signal(td, factor_df=fdf, push=False)
            if tp is None or tp.empty:
                raise RuntimeError(f"{slug} 推理未产出 targets")
            tp.to_csv(out_dir / f"{td}_{tag}_{slug}_targets.csv", index=False)
            logger.info("[minute-trade-test] %s: %d 只 targets, %.1fs",
                        slug, len(tp), _time.time() - t1)

    def _refresh_daily_basic_upload(self) -> None:
        """盘后 15:30 trigger: 重新生成并上传 T-0 和 T-1 daily_basic + composition 到 OSS。

        MySQL mkt_equd 在 15:07 左右写入当日行情，pod 启动 8:50 拉时 T-0 还空。
        此 trigger 在收盘后补刷 T-0 和 T-1，让次日 pod 启动 OSS path 能直接命中
        完整 market_count 天数据（无需 MySQL fallback / T-1 latest_date 降级）。

        T-1 也要刷：开盘前查 T-1 时通联可能还没补全（5283 行），收盘后补全到
        5607 行。次日推理 fallback 用 T-1 时需要完整版。
        """
        td = self.trading_day
        if not td:
            logger.warning("[daily_basic_refresh] trading_day empty, skip")
            return
        t0 = time.time()
        try:
            from quant_platform.data.data_refresh import refresh_daily_data
            from quant_platform.data.mysql_loader import MySQLLoader
            from quant_platform.data.datayes_client import DatayesClient

            oss = OSSDataLoader()
            mysql = MySQLLoader()
            mysql.connect()
            datayes = None
            token = os.environ.get("DATAYES_TOKEN", "").strip()
            if token:
                try:
                    datayes = DatayesClient(token=token)
                except Exception as exc:
                    logger.warning("[daily_basic_refresh] DatayesClient init failed: %s", exc)
            try:
                # 刷新 T-0（当天）
                ok_today = refresh_daily_data(td, oss, mysql, datayes, force=True)
                logger.info("[daily_basic_refresh] T-0 %s ok=%s", td, ok_today)

                # 刷新 T-1（前一交易日）——开盘前查 T-1 时可能不完整，收盘后补全
                try:
                    mysql._ensure_connection()
                    with mysql._conn.cursor() as cur:
                        cur.execute(
                            "SELECT MAX(TRADE_DATE) FROM mkt_equd WHERE TRADE_DATE < %s",
                            (td.replace("-", ""),),
                        )
                        row = cur.fetchone()
                    prev_td = str(row[0]).replace("-", "") if row and row[0] else None
                    if prev_td:
                        ok_prev = refresh_daily_data(prev_td, oss, mysql, datayes, force=True)
                        logger.info("[daily_basic_refresh] T-1 %s ok=%s", prev_td, ok_prev)
                except Exception as exc:
                    logger.warning("[daily_basic_refresh] T-1 refresh failed: %s", exc)

                try:
                    from quant_platform.inference.tree_model_inference import clear_daily_basic_cache
                    clear_daily_basic_cache()
                    logger.info("[daily_basic_refresh] tree_model daily_basic cache cleared")
                except Exception:
                    pass
                logger.info("[daily_basic_refresh] trading_day=%s elapsed=%.1fs",
                            td, time.time() - t0)
            finally:
                try:
                    mysql.close()
                except Exception:
                    pass
        except Exception as exc:
            logger.error("[daily_basic_refresh] trading_day=%s failed: %s",
                         td, exc, exc_info=True)

    def _compute_and_output(self, schedule: Optional[ComputationSchedule] = None) -> None:
        is_open_position = schedule is not None and schedule.name == "open_position"
        if is_open_position:
            # Set before waiting for a possibly still-running 9:29 minute job.
            # The scheduler will not enqueue 9:31 (or later) minute work until
            # the complete target calculation and order conversion have ended.
            self._open_position_running.set()
        try:
            with self._compute_lock:
                self._compute_and_output_locked(schedule)
        except Exception as exc:
            logger.error("[combined] background compute failed: %s", exc, exc_info=True)
        finally:
            if is_open_position:
                self._open_position_running.clear()
            if schedule is not None and schedule.name == "daily":
                self._post_close_daily_done.set()
                logger.info("[native-archive] post-close daily calculation marked done")
            # Only the minute schedule sets _compute_running; reset it only for
            # minute (or unscheduled) runs so a concurrent daily_position run
            # cannot clear minute's guard while minute is still in flight.
            if schedule is None or schedule.name == "minute":
                self._compute_running = False

    def _minute_compute_blocked(self) -> bool:
        """Return whether minute work would overlap another factor calculation."""
        return self._compute_running or self._open_position_running.is_set()

    def _compute_and_output_locked(self, schedule: Optional[ComputationSchedule] = None) -> None:
        is_daily = schedule is not None and schedule.is_daily_result
        use_daily_module = is_daily or (
            schedule is not None and getattr(schedule, 'use_daily_factor_module', False))
        is_daily_worker = use_daily_module  # worker call signature: daily=single-code, minute=batch

        # open_position: skip factor compute entirely, use prev_day_factors directly
        if schedule is not None and getattr(schedule, 'skip_factor_compute', False):
            date_str = self.trading_day
            end_time_label = schedule.result_label or "093000"

            # 预计算优先: open_precompute(9:1x)已算好则直接消费本进程内存
            # 缓存 — 9:30 只剩竞价价过滤+转单, 秒级, 且预计算失败在 9:1x
            # 就已告警留出补救窗口。内存无缓存(预计算失败/未跑/pod 重启)
            # → 当场重算(与原行为完全一致); 磁盘缓存始终不信任(防旧镜像/
            # 中断残留, 原安全决策保留)。
            cached_targets = self._pop_open_position_targets_memory()
            if cached_targets is not None and not cached_targets.empty:
                logger.info("[open_position] using precomputed targets: %d rows "
                            "(computed at 9:1x by open_precompute)", len(cached_targets))
            else:
                self._invalidate_open_position_targets()
                logger.info(
                    "[open_position] no precomputed targets; calculating from 9:30 market data at %s",
                    end_time_label)
                self._calculate_open_position_targets(end_time_label)
                cached_targets = self._pop_open_position_targets()
            if cached_targets is None or cached_targets.empty:
                logger.error(
                    "[open_position] 9:30 target calculation produced no targets; fail closed")

            if cached_targets is not None and not cached_targets.empty:
                logger.info(
                    "[open_position] %s using cached targets: %d rows",
                    schedule.name,
                    len(cached_targets),
                )
                positions_df = None

                portfolio_context = self._load_open_position_portfolio_context(
                    date_str, end_time_label, "order conversion")
                if portfolio_context is None:
                    return

                # 9:30 剔除+权重等比重分配(尽力而为): 优先用 SHM 实时价
                # (能抓 9:26→9:30 间新封板的票并重分配), 竞价价兜底;
                # 拿不到价格默认未涨停, 不剔除不重分配, 直接进转单。
                # 转单内部的涨停兜底(interface.py)仍保留, 只剔不重分配 —
                # 两层语义: 本层=主力(剔+重分配), 转单层=最后保险(只剔)。
                try:
                    cached_targets = self._drop_and_renormalize_targets(
                        cached_targets, portfolio_context,
                        price_source={
                            **(self._auction_prices or {}),
                            **(self._snapshot_latest_prices() or {}),
                        })
                except Exception as exc:
                    logger.warning("[open_position] 竞价涨停剔除失败(跳过, 直接转单): %s", exc)

                # At 9:30:00 the collector creates SHM files lazily, so some
                # target codes have no price yet. positions_to_orders reports
                # the exact missing-price set; do not infer it from output rows
                # because valid zero-delta/zero-lot targets produce no order.
                max_retries = _env_int("OPEN_POSITION_PRICE_RETRIES", 5, minimum=1)
                retry_delay = _env_float(
                    "OPEN_POSITION_PRICE_RETRY_DELAY", 2.0, minimum=0.0)
                target_code_set = {
                    str(code).split(".")[0].zfill(6)
                    for code in cached_targets["code"].astype(str)
                }
                conversion_succeeded = False
                external_quote_attempted = False
                external_quote_prices: dict = {}
                for attempt in range(max_retries):
                    try:
                        lp = self._snapshot_latest_prices()
                        resolved_codes = {
                            str(code).split(".")[0].zfill(6) for code in lp
                        }
                        unresolved_codes = target_code_set - resolved_codes
                        late_limit_prices: dict = {}
                        if unresolved_codes:
                            lp.update(self._snapshot_target_prices_from_shm(
                                unresolved_codes, late_limit_prices))
                            resolved_after_shm = {
                                str(code).split(".")[0].zfill(6) for code in lp
                            }
                            external_codes = unresolved_codes - resolved_after_shm
                            if external_codes and not external_quote_attempted:
                                external_quote_attempted = True
                                external_quote_prices = self._snapshot_target_prices_from_external(
                                    external_codes)
                        # Preserve the single external snapshot across retries.
                        # Each iteration rebuilds lp from current state/SHM.
                        for code, price in external_quote_prices.items():
                            lp.setdefault(code, price)
                        if lp:
                            portfolio_context.meta["latest_prices"] = lp
                            lp2 = self._snapshot_limit_prices()
                            for code, (high_limit, low_limit) in late_limit_prices.items():
                                old_hl, old_ll = lp2.get(code, (0.0, 0.0))
                                lp2[code] = (
                                    old_hl if old_hl > 0 else high_limit,
                                    old_ll if old_ll > 0 else low_limit,
                                )
                            if lp2:
                                portfolio_context.meta["limit_prices"] = lp2
                        import importlib as _il
                        tm = _il.import_module(
                            os.environ.get("INFERENCE_MODULE",
                                           "quant_platform.inference.tree_model_orders"))
                        targets_to_orders = getattr(tm, "targets_to_orders", None)
                        if targets_to_orders is None:
                            # 老版本 inference 模块没有拆分接口 → 用 inference_fn 全跑
                            logger.warning(
                                "[open_position] inference module lacks targets_to_orders, "
                                "target conversion unavailable; falling back")
                            break

                        diagnostics: dict = {}
                        positions_df = targets_to_orders(
                            cached_targets, date_str, end_time_label,
                            daily_basic_df=self._daily_basic_df,
                            portfolio_context=portfolio_context,
                            diagnostics=diagnostics,
                        )
                        conversion_succeeded = True
                    except Exception as exc:
                        logger.error("[open_position] targets_to_orders failed: %s",
                                     exc, exc_info=True)
                        positions_df = None
                        break

                    missing_price_codes = set(
                        diagnostics.get("missing_price_codes", [])
                    )
                    if not missing_price_codes:
                        if attempt > 0:
                            logger.info(
                                "[open_position] price retry %d/%d succeeded: "
                                "all target prices resolved",
                                attempt + 1, max_retries)
                        break

                    if attempt < max_retries - 1:
                        logger.warning(
                            "[open_position] price retry %d/%d: %d target codes "
                            "still lack tick price (e.g. %s), waiting %.0fs",
                            attempt + 1, max_retries, len(missing_price_codes),
                            ",".join(sorted(missing_price_codes)[:5]), retry_delay)
                        time.sleep(retry_delay)
                    else:
                        logger.warning(
                            "[open_position] price retries exhausted after %d attempts: "
                            "%d target codes still missing tick price",
                            max_retries, len(missing_price_codes))

                if positions_df is not None and not positions_df.empty:
                    # 写一份 _positions.csv 保持兼容（监控/对账依赖）
                    try:
                        if self.output_path is not None:
                            pos_file = self.output_path / f"{date_str}_{end_time_label}_positions.csv"
                            _compact_output_copy(positions_df).to_csv(pos_file, index=False)
                            logger.info("[open_position] wrote %s", pos_file)
                        # 上传持仓到 OSS（持久化，方便回溯对账）
                        _upload_to_oss(_compact_output_copy(positions_df),
                                       date_str, end_time_label, category="positions")
                    except Exception as exc:
                        logger.warning("[open_position] positions upload failed: %s", exc)
                    if self._order_queue is not None:
                        try:
                            self._order_queue.put_nowait(
                                (positions_df, date_str, end_time_label))
                            logger.info("[order-gateway] enqueued %d rows date=%s end_time=%s",
                                        len(positions_df), date_str, end_time_label)
                        except queue.Full:
                            logger.error("[order-gateway] queue full, drop %d rows",
                                         len(positions_df))
                    else:
                        _push_to_order_gateway(positions_df, date_str, end_time_label)
                    return
                if conversion_succeeded:
                    # Empty can be a valid zero-delta/zero-lot result. Re-running
                    # heavy inference cannot create missing market prices.
                    logger.warning(
                        "[open_position] target conversion produced no orders; "
                        "skip heavy inference fallback")
                    return
                logger.error(
                    "[open_position] target conversion failed; fail closed without legacy fallback")
                return

            logger.error(
                "[open_position] 9:30 target calculation produced no usable targets; "
                "fail closed without legacy fallback")
            return

        # daily_result and daily_position are triggered by time_trigger (precise
        # time point) so skip trading-hours check; only minute needs the guard.
        if not is_daily and not use_daily_module and not _is_trading_hours():
            return
        pipe_log = get_streaming_logger()
        now_dt = datetime.now()
        date_str = self.trading_day
        # Honor END_TIMES / strategy.end_times for daily schedules, mirroring
        # backtest worker_entrypoint.py. END_TIMES takes precedence so live can
        # force the same historical schema even when a protected strategy bundle
        # does not expose `end_times` (e.g. F_<hash>_150000).
        if use_daily_module:
            env_end_times = os.environ.get("END_TIMES", "").strip()
            ets = ([x.strip() for x in env_end_times.split(",") if x.strip()]
                   if env_end_times else (self._daily_end_times or self._factor_end_times))
            end_time = ets[0] if ets else ""
        else:
            end_time = _minute_end_time(now_dt)
        self._round_count += 1

        files_by_code = self._scan_shm_files()
        if not files_by_code:
            return

        # 每日首次 cycle: 记录 SHM 原始字段值, 用于事后与历史 parquet 比对定位单位 bug
        try:
            self._log_shm_sanity(files_by_code)
        except Exception as _e:
            logger.debug("[shm-sanity] skipped: %s", _e)

        snap_t0 = time.perf_counter()
        wall_secs = now_dt.hour * 3600 + now_dt.minute * 60 + now_dt.second
        if use_daily_module and not is_daily:
            # daily_position: skip _sync_states to avoid _state_offsets racing
            # with the minute schedule running in parallel under another lock;
            # full-market compute does not need dirty tracking. Take a read-only
            # snapshot of the current StockState objects (GIL-protected).
            dirty_codes = set()
            states_snapshot = dict(self._states)
            snap_ms = 0.0
        else:
            dirty_codes, states_snapshot = self._sync_states(files_by_code, wall_secs)
            snap_ms = (time.perf_counter() - snap_t0) * 1000

        # Daily / daily_position: compute ALL stocks (no dirty tracking)
        if use_daily_module:
            all_codes = sorted(files_by_code.keys())
        elif not dirty_codes:
            return
        else:
            all_codes = sorted(dirty_codes)

        # 过滤 ST/*ST/退市股票：不参与因子计算
        all_codes = self._filter_st_codes(all_codes)

        logger.info("[combined] computing: date=%s end_time=%s dirty=%d total=%d schedule=%s",
                    date_str, end_time, len(all_codes), len(files_by_code),
                    schedule.name if schedule else "minute")

        t0 = time.time()

        factor_module_path = self.daily_factor_module if (use_daily_module and self.daily_factor_module) else self.factor_module
        active_factor_info = self._daily_factor_info if (use_daily_module and self._daily_factor_info) else self.factor_info
        global _market_df, _daily_basic_df, _base_ns
        _market_df = self._market_df
        _daily_basic_df = self._daily_basic_df
        _base_ns = pd.Timestamp(date_str).value

        tick_paths = {code: files_by_code[code].get(KIND_TICK, "") for code in all_codes}
        deal_paths = {code: files_by_code[code].get(KIND_DEAL, "") for code in all_codes}
        order_paths = {code: files_by_code[code].get(KIND_ORDER, "") for code in all_codes}

        # ── 预热 SHM 到 page cache ──────────────────────────────────
        # 44 workers 同时 mmap 读 SHM 会触发 page fault 风暴 + mmap_sem 锁竞争，
        # 导致 pool 等待时间从理论 ~300ms 膨胀到 13s。主进程提前用 posix_fadvise
        # (WILLNEED) 预读有效行区域，worker 的 view_rows 变成 cache hit。
        # 注意：SHM 是 sparse 文件，虚拟大小 TB 级但有效数据只有 ~23GB，
        # 必须用 _shm_effective_size 限制预读范围，否则 fadvise 整个文件会卡死。
        if os.environ.get("FACTOR_SHM_PREHEAT", "1") == "1" and all_codes:
            preheat_t0 = time.perf_counter()
            preheat_count = 0
            _has_fadvise = hasattr(os, "posix_fadvise")
            for paths in (tick_paths, deal_paths, order_paths):
                for code in all_codes:
                    p = paths.get(code, "")
                    if p and os.path.exists(p):
                        try:
                            eff_size = self._shm_effective_size(Path(p))
                            if eff_size <= 0:
                                continue
                            fd = os.open(p, os.O_RDONLY)
                            try:
                                if _has_fadvise:
                                    os.posix_fadvise(fd, 0, eff_size, os.POSIX_FADV_WILLNEED)
                                else:
                                    os.read(fd, min(eff_size, 4096))
                                preheat_count += 1
                            finally:
                                os.close(fd)
                        except OSError:
                            pass
            preheat_ms = (time.perf_counter() - preheat_t0) * 1000
            if preheat_ms > 50:
                logger.info("[combined] SHM preheat: %d files fadvise, %.0fms",
                            preheat_count, preheat_ms)

        results = []
        errors = 0
        pool_t0 = time.perf_counter()

        batch_size = _env_int("LIVE_FACTOR_BATCH_SIZE", 128, minimum=1)

        # 按 deal 行数均衡分配 batch（而不是按 code 顺序均匀切）。
        # SHM deal 行数分布极不均匀（最活跃票 100万行 vs 不活跃票几百行），
        # 顺序切分会导致活跃票集中在一个 batch，最慢 worker 拖垮整个 pool。
        # 策略：按 deal row_count 降序排列，贪心装箱到负载最小的 batch，
        # 同时保证每个 batch 不超过 batch_size 只股票。
        if len(all_codes) > batch_size:
            # 读各 code 的 deal row_count（只需读 header，开销很小）
            _deal_rc = {}
            for code in all_codes:
                rc = 0
                # deal_paths[code] 可能是 str、list、tuple、或 "|" 分隔字符串
                raw = deal_paths.get(code, "")
                if isinstance(raw, (list, tuple)):
                    paths = raw
                elif isinstance(raw, str):
                    paths = [p.strip() for p in raw.split("|") if p.strip()]
                else:
                    paths = []
                for p in paths:
                    if p and os.path.exists(p):
                        try:
                            with open(p, "rb") as fh:
                                hdr = fh.read(SHM_HEADER_SIZE)
                            if len(hdr) >= SHM_HEADER_SIZE:
                                _m, _v, _k, _c, _n, r, _t, _g = \
                                    struct.unpack_from("<QQQQQQQQ", hdr, 0)
                                # 只计 deal kind=3 的行数，避免读错文件
                                if _m == SHM_MAGIC and _k == KIND_DEAL and r > 0:
                                    rc += r  # 多 part 累加
                        except OSError:
                            pass
                _deal_rc[code] = rc

            # 贪心装箱：先固定 batch 数量，再按 row_count 降序放入负载最小且未满的 batch。
            # 注意不能“满一个再开下一个”，否则最活跃的股票会集中在第一个 batch。
            sorted_codes = sorted(all_codes, key=lambda c: -_deal_rc.get(c, 0))
            batch_count = (len(sorted_codes) + batch_size - 1) // batch_size
            batches: list = [[] for _ in range(batch_count)]
            batch_loads: list = [0 for _ in range(batch_count)]
            for code in sorted_codes:
                rc = _deal_rc.get(code, 0)
                # 找负载最小且未满（len < batch_size）的 batch
                best_idx = min(
                    (i for i in range(batch_count) if len(batches[i]) < batch_size),
                    key=lambda i: batch_loads[i],
                )
                batches[best_idx].append(code)
                batch_loads[best_idx] += rc
            code_batches = [batch for batch in batches if batch]
        else:
            code_batches = [all_codes]
        tasks = [
            (batch, date_str, end_time, wall_secs,
             {code: states_snapshot.get(code) for code in batch},
             {code: tick_paths.get(code, "") for code in batch},
             {code: deal_paths.get(code, "") for code in batch},
             {code: order_paths.get(code, "") for code in batch},
             date_str, factor_module_path, active_factor_info, is_daily_worker)
            for batch in code_batches
        ]

        build_ms_total = 0.0
        factor_ms_total = 0.0
        if self._pool is not None:
            try:
                for batch_results, batch_errors, build_ms, factor_ms, err in self._pool.imap_unordered(
                    _compute_code_batch_shm, tasks, chunksize=1,
                ):
                    build_ms_total += build_ms
                    factor_ms_total += factor_ms
                    if err:
                        logger.warning("[combined] batch compute failed: %s", err)
                    errors += batch_errors
                    results.extend(batch_results)
            except Exception as exc:
                logger.error("[combined] persistent batch pool failed: %s", exc, exc_info=True)
                self._pool = None

        if self._pool is None:
            for task in tasks:
                batch_results, batch_errors, build_ms, factor_ms, err = _compute_code_batch_shm(task)
                build_ms_total += build_ms
                factor_ms_total += factor_ms
                if err:
                    logger.warning("[combined] inline batch compute failed: %s", err)
                errors += batch_errors
                results.extend(batch_results)

        pool_ms = (time.perf_counter() - pool_t0) * 1000
        elapsed_ms = (time.time() - t0) * 1000
        pool_type = "persistent+shm" if self._pool is not None else "inline"
        n_stocks = len(all_codes)
        wall_ms_per_stock = pool_ms / max(n_stocks, 1)
        worker_sum_ms_per_stock = (build_ms_total + factor_ms_total) / max(n_stocks, 1)
        logger.info(
            "[combined] done (%s): %d results (errors=%d) | "
            "snap=%.0fms pool=%.0fms build(sum)=%.0fms factor(sum)=%.0fms total=%.0fms | "
            "%d stocks/%d batches × %dw | wall=%.1fms/stock worker_sum=%.1fms/stock",
            pool_type, len(results), errors,
            snap_ms, pool_ms, build_ms_total, factor_ms_total, elapsed_ms,
            n_stocks, len(code_batches), self.n_workers,
            wall_ms_per_stock, worker_sum_ms_per_stock,
        )

        if states_snapshot:
            compute_now = datetime.now()
            compute_wall_secs = compute_now.hour * 3600 + compute_now.minute * 60 + compute_now.second
            latency_parts = []
            for sc in list(states_snapshot.keys())[:3]:
                st = states_snapshot.get(sc)
                if st and st.last_market_time:
                    mkt_secs = _time_to_seconds(st.last_market_time)
                    if mkt_secs > 0:
                        latency_parts.append(
                            f"{sc}: 行情={st.last_market_time} "
                            f"因子计算延迟={round((compute_wall_secs - mkt_secs) * 1000, 1)}ms"
                        )
            if latency_parts:
                logger.info("[latency-factor] %s", " | ".join(latency_parts))

        if not results:
            return

        # Store daily result for next day's prev_day (before fork, in main process)
        if is_daily:
            self._prev_day_factors = pd.DataFrame(results)
            logger.info("[daily] stored daily result (%d rows) as prev_day_factors",
                        len(self._prev_day_factors))

        self._write_results(results, date_str, end_time, schedule=schedule)
        pipe_log.log("factor_compute", date=date_str, end_time=end_time,
                     stocks=len(all_codes), results=len(results),
                     compute_ms=round(elapsed_ms, 1))

        # 因子有效率自检
        self._check_factor_valid_rate(results)

    def _check_factor_valid_rate(self, results: list) -> None:
        """因子有效率自检：有效率骤降时告警。"""
        if not results:
            return
        import math
        total_cells = 0
        nan_cells = 0
        for r in results:
            if not r or not isinstance(r, dict):
                continue
            for k, v in r.items():
                if not str(k).startswith("F_"):
                    continue
                total_cells += 1
                if isinstance(v, float) and math.isnan(v):
                    nan_cells += 1
        if total_cells == 0:
            return
        valid_rate = 1.0 - (nan_cells / total_cells)
        logger.info("[combined] factor valid rate: %.1f%% (%d/%d cells)",
                    valid_rate * 100, total_cells - nan_cells, total_cells)
        if (valid_rate < 0.5
                and self._prev_valid_rate is not None
                and self._prev_valid_rate > 0.8):
            logger.error(
                "[ALERT] factor valid rate dropped from %.1f%% to %.1f%%!",
                self._prev_valid_rate * 100, valid_rate * 100)
        self._prev_valid_rate = valid_rate

    def _write_results(self, results: list, date_str: str, end_time: str,
                        schedule: Optional[ComputationSchedule] = None) -> None:
        """Write factor results to CSV and upload to OSS."""
        if not results:
            return
        is_daily = schedule is not None and schedule.is_daily_result
        run_inference = True if schedule is None else schedule.run_inference
        # Storage label: daily -> "daily", daily_position -> result_label,
        # minute -> actual end_time. Keeps files/oss keys from colliding.
        if is_daily:
            label = "daily"
        elif schedule is not None and getattr(schedule, 'result_label', ''):
            label = schedule.result_label
        else:
            label = end_time
        # minute_daily: 因子函数契约的 end_time 固定 150000(决定 F_*_150000
        # 列名), 但存储 label 用实际分钟 — 每分钟独立文件滚动留档, 不互相
        # 覆盖(此前固定 150000 每分钟覆盖, 无法事后核对历史分钟值)。
        if schedule is not None and schedule.name == "minute_daily":
            label = _minute_end_time(datetime.now())
        # Runtime end_time for downstream (inference, portfolio context, order
        # queue, latency query): daily_position passes "" to the factor function
        # but uses label here so _query_deal_latency / file lookups resolve.
        rt_end_time = label if (
            schedule is not None and getattr(schedule, 'result_label', '')) else end_time
        output_path = self.output_path
        # minute_daily(v2 滚动): 独立子目录, 避免与 minute 的 HHMMSS.csv 同名互踩
        if schedule is not None and schedule.name == "minute_daily" and output_path:
            output_path = Path(str(output_path)) / "daily-rolling"
        outfun = self.outfun
        inference_fn = self.inference_fn
        portfolio_context_fn = self.portfolio_context_fn
        daily_basic_df = self._daily_basic_df
        prev_day_factors = self._prev_day_factors
        idx_cons_df = self._idx_cons_df
        trading_universe_df = self._trading_universe_df
        # Snapshot latest_prices BEFORE fork so the child inherits a fresh view.
        # Originally this ran inside the forked child, but tick sync happens in a
        # sibling thread of the PARENT (not copied into the child after fork).
        # When pod init finished late (e.g. 09:33 today but _states only got
        # populated at 09:35), the child snapshotted an empty dict and kept it
        # forever → positions_to_orders dropped everything for "no realtime price".
        # For open_position we additionally wait briefly until _states is non-empty.
        is_open_position = (schedule is not None
                            and getattr(schedule, 'skip_factor_compute', False))
        pre_fork_latest_prices = self._snapshot_latest_prices()
        if is_open_position and not pre_fork_latest_prices:
            deadline_lp = time.time() + 60
            while time.time() < deadline_lp:
                pre_fork_latest_prices = self._snapshot_latest_prices()
                if pre_fork_latest_prices:
                    logger.info("[open_position] latest_prices populated after "
                                "%.0fs wait (%d codes)",
                                time.time() - (deadline_lp - 60),
                                len(pre_fork_latest_prices))
                    break
                time.sleep(2)
            if not pre_fork_latest_prices:
                logger.warning("[open_position] latest_prices still empty after "
                               "60s wait; positions_to_orders may drop all rows")

        # ── inline 推理（所有 schedule 统一走线程） ───────────────────
        # 历史曾用 os.fork() 隔离推理/输出，但在多线程进程中 fork 会让
        # XGBoost (OpenMP) 加载时静默崩溃（child os._exit(0) 正常退出，
        # 但 positions_df 是 None → 订单没推 → 实盘上极难发现的 silent
        # failure）。daily_position 已先行验证 inline 可行，现统一所有
        # schedule 走 inline，彻底删除 fork 路径。
        # 注：因子计算的 multiprocessing.Pool（40 workers）不受影响，那才是
        # 真正吃 CPU 的部分；此处只动"因子算完后的输出+推理+下单"。
        try:
            positions_df = self._write_factor_output_and_infer(
                results=results,
                date_str=date_str,
                label=label,
                rt_end_time=rt_end_time,
                is_daily=is_daily,
                run_inference=run_inference,
                output_path=output_path,
                outfun=outfun,
                inference_fn=inference_fn,
                portfolio_context_fn=portfolio_context_fn,
                daily_basic_df=daily_basic_df,
                # call_inference 第 4 参（模型 daily_feature_czhou1 输入）。
                # daily_position 用当天 14:50 刚算出的因子（result_df），不是 T-1 因子。
                # 传 None → _write_factor_output_and_infer 内部用 result_df。
                # minute/daily 用 T-1 因子（prev_day_factors）。
                inference_factor_input=(None if (schedule is not None and schedule.name == "daily_position")
                                        else prev_day_factors),
                idx_cons_df=idx_cons_df,
                trading_universe_df=trading_universe_df,
                pre_fork_latest_prices=pre_fork_latest_prices,
                upload_category=("minutes_daily" if (schedule is not None and schedule.name == "minute_daily") else ""),
                filter_unheld_limit_up_before_inference=(
                    schedule is not None and schedule.name == "daily_position"),
                # daily_position 算全市场，内存压力大，推理前 gc 释放因子计算阶段内存
                # （改前 _write_daily_position_inline 有 gc.collect，此处恢复）
                gc_before_inference=(schedule is not None and schedule.name == "daily_position"),
                log_tag=schedule.name if schedule is not None else "minute",
            )
        except Exception as exc:
            logger.error("[%s] inline write+inference failed: %s",
                         schedule.name if schedule else "minute", exc, exc_info=True)
            return

        # 下单：positions_df 为空就跳过（推理关闭/无信号都会走到这里）
        if positions_df is None or positions_df.empty:
            return

        if self._order_queue is not None:
            try:
                self._order_queue.put_nowait(
                    (positions_df, date_str, rt_end_time))
                logger.info("[%s] enqueued %d rows date=%s end_time=%s",
                            schedule.name if schedule else "minute",
                            len(positions_df), date_str, rt_end_time)
            except queue.Full:
                logger.error("[%s] order queue full, drop %d rows",
                             schedule.name if schedule else "minute",
                             len(positions_df))
        else:
            _push_to_order_gateway(positions_df, date_str, rt_end_time)

    def _write_factor_output_and_infer(
        self,
        *,
        results: list,
        date_str: str,
        label: str,
        rt_end_time: str,
        is_daily: bool,
        run_inference: bool,
        output_path: Optional[Path],
        outfun: Optional[Callable],
        inference_fn: Optional[Callable],
        portfolio_context_fn: Optional[Callable],
        daily_basic_df,
        inference_factor_input: Optional[pd.DataFrame],
        idx_cons_df,
        trading_universe_df,
        pre_fork_latest_prices: dict,
        filter_unheld_limit_up_before_inference: bool,
        gc_before_inference: bool,
        log_tag: str,
        upload_category: str = "",
    ) -> Optional[pd.DataFrame]:
        """Shared factor-output + inference pipeline called inline (in a
        thread) by _write_results for every schedule.

        History: this previously existed as two near-identical copies — a
        forked child for minute/daily, and an inline version for
        daily_position. The fork version silently dropped orders when
        XGBoost/OpenMP crashed on load inside the forked child (child exited
        cleanly but positions_df was None). Both are now unified here as
        inline. The factor-computation Pool (40 workers) is unrelated and
        untouched.

        Both original copies passed prev_day_factors as the call_inference
        4th argument (model daily_feature_czhou1 input); this is preserved
        via inference_factor_input=prev_day_factors.

        Note: an older comment claimed daily_position "uses same-day factors"
        — that described intended behavior but the original code actually
        passed prev_day_factors. That discrepancy is preserved here (not
        "fixed" in a refactor); resolve it separately if needed.

        Steps:
          1. write factor CSV + upload OSS
          2. (optional) gc.collect before inference to cut peak memory
          3. build portfolio_context, enrich with realtime prices
          4. compute trading universe + index composition
          5. call inference, write positions CSV
          6. call outfun

        Returns the positions DataFrame (for order dispatch) or None.
        Caller is responsible for order push/enqueue — this method does NOT
        push orders, so it works identically inside a fork child (which must
        hand the payload back via pipe) and in an inline thread.
        """
        result_df = pd.DataFrame(results)
        if result_df.empty:
            return None

        # 1. 写因子 CSV + 上传 OSS
        compact_df = _compact_output_copy(result_df)
        if log_tag == "daily_position":
            # 14:50 日频因子内存直传(见 __init__ 注释): 14:51 csi2000_position
            # 优先取本成员, 落盘文件只是引擎重启时的兜底。
            self._daily_position_factors = compact_df
        if output_path:
            output_path.mkdir(parents=True, exist_ok=True)
            out_file = output_path / f"{date_str}_{label}.csv"
            if (os.environ.get("MINAGG_STREAM_ENABLED") == "1" and
                    str(label) in ("094500", "103000", "113000", "133000", "145000")):
                import tempfile
                with tempfile.NamedTemporaryFile(dir=output_path, delete=False) as tmp:
                    temp = Path(tmp.name)
                try:
                    compact_df.to_csv(temp, index=False)
                    os.replace(temp, out_file)
                    # A missing marker must block the shadow reader only.
                    try:
                        with out_file.open("rb") as src:
                            digest = hashlib.file_digest(src, "sha256").hexdigest()
                        temp.write_text(json.dumps({"sha256":digest, "rows":len(compact_df)}))
                        os.replace(temp, out_file.with_suffix(".csv.ready"))
                    except Exception:
                        logger.exception("minagg: cannot publish CSV completion marker %s", out_file)
                finally:
                    temp.unlink(missing_ok=True)
            else:
                compact_df.to_csv(out_file, index=False)
            logger.info("[%s] wrote %s", log_tag, out_file)
        _upload_to_oss(
            compact_df, date_str, label,
            category=upload_category or ("daily" if is_daily else "minutes"),
        )

        # 2. 推理
        if not (run_inference and inference_fn is not None):
            # 3. outfun (still called when inference is skipped)
            if outfun is not None:
                try:
                    outfun(date_str, rt_end_time, result_df)
                except Exception as exc:
                    logger.error("[%s] outfun failed: %s", log_tag, exc)
            return None

        # 释放因子计算阶段的临时内存（result_df 副本、compact_df 等），
        # 降低 XGBoost 加载时的峰值内存，避免 OOMKilled。
        # fork child 不做：fork 已隔离内存，且 child 不再 return 给父进程
        # 大对象，gc 反而增加 child 启动延迟。
        if gc_before_inference:
            gc.collect()

        positions_df = None
        try:
            portfolio_context = None
            if filter_unheld_limit_up_before_inference:
                portfolio_context = self._load_open_position_portfolio_context(
                    date_str, rt_end_time, "target inference",
                    log_tag=log_tag,
                    retries_override=2,
                    delay_override=0.0,
                    request_timeout=_env_float(
                        "DAILY_POSITION_CONTEXT_TIMEOUT", 2.0, minimum=0.1),
                )
                if portfolio_context is None:
                    return None
            elif portfolio_context_fn is not None:
                portfolio_context = portfolio_context_fn(date_str, rt_end_time)
            # Augment with engine realtime tick prices (latest_price from shm
            # sync). Used by open_position at 9:30 to size orders off live tick
            # instead of daily_basic.close). Snapshot is taken in the parent
            # before fork so we don't race against the parent's tick thread from
            # inside the child.
            if portfolio_context is not None and pre_fork_latest_prices:
                portfolio_context.meta["latest_prices"] = pre_fork_latest_prices
                pre_fork_limit_prices = self._snapshot_limit_prices()
                if pre_fork_limit_prices:
                    portfolio_context.meta["limit_prices"] = pre_fork_limit_prices
                # Intraday ATX DBF lacks market_value/last_price (only populated
                # after EOD settlement). Backfill from SHM latest_prices so
                # inference paths that need current weights don't crash or
                # produce NaN weights.
                try:
                    from quant_platform.broker.order_context import (
                        enrich_portfolio_context_with_latest_prices,
                    )
                    enrich_portfolio_context_with_latest_prices(
                        portfolio_context, pre_fork_latest_prices)
                except Exception as exc_enrich:
                    logger.warning(
                        "[%s] enrich_portfolio_context failed: %s",
                        log_tag, exc_enrich)

            universe_extra = {
                "date": date_str,
                "end_time": rt_end_time,
                "codes": _result_codes(result_df),
                "factor_result": result_df,
                "idx_cons_df": idx_cons_df,
            }
            # Use pre-computed trading_universe from startup if available
            if trading_universe_df is not None and not trading_universe_df.empty:
                tu_df = trading_universe_df
            else:
                tu_df = compute_trading_universe(daily_basic_df, universe_extra)
            if filter_unheld_limit_up_before_inference and portfolio_context is not None:
                tu_df = self._filter_open_position_limit_up_universe(
                    tu_df, daily_basic_df, portfolio_context,
                    log_tag=f"{log_tag}-targets")
            idx_comp_df = compute_index_composition(
                daily_basic_df, universe_extra,
                trading_day=date_str,
                idx_cons_cache=self._idx_cons_cache)

            # Resolve the model's daily_feature_czhou1 input (call_inference
            # param 4). None means "use the just-computed same-day result_df"
            # (reserved for future use if daily_position is confirmed to need
            # same-day features); both current callers pass prev_day_factors.
            model_factor_input = result_df if inference_factor_input is None else inference_factor_input
            positions_df = call_inference(
                inference_fn,
                date_str,
                rt_end_time,
                model_factor_input,
                result_df,
                daily_basic_df,
                tu_df,
                idx_comp_df,
                portfolio_context,
            )
            if positions_df is not None and not positions_df.empty:
                if output_path:
                    pos_file = output_path / f"{date_str}_{label}_positions.csv"
                    _compact_output_copy(positions_df).to_csv(pos_file, index=False)
                    logger.info("[%s] wrote %d positions to %s",
                                log_tag, len(positions_df), pos_file)
                # 上传持仓到 OSS（持久化，方便回溯对账）
                try:
                    _upload_to_oss(_compact_output_copy(positions_df),
                                   date_str, label, category="positions")
                except Exception as exc:
                    logger.warning("[%s] positions upload failed: %s", log_tag, exc)
        except Exception as exc:
            logger.error("[%s] inference failed: %s", log_tag, exc, exc_info=True)
            positions_df = None

        # 3. outfun
        if outfun is not None:
            try:
                outfun(date_str, rt_end_time, result_df)
            except Exception as exc:
                logger.error("[%s] outfun failed: %s", log_tag, exc)

        return positions_df

    def run(self) -> None:
        """Main loop."""
        # Set trading day
        today = date.today()
        self.trading_day = today.strftime("%Y%m%d")
        logger.info("[native] starting with trading_day=%s, shm_dir=%s",
                     self.trading_day, self.shm_dir)

        # Pod startup data refresh: proactively generate T-1 and T-0 daily_basic +
        # composition parquet and upload to OSS (matches deeptrade Go pipeline).
        # Failures here must not block startup — MySQL fallback covers _load_*.
        try:
            from quant_platform.data.data_refresh import refresh_pod_startup
            refresh_pod_startup(self.trading_day)
        except Exception as exc:
            logger.error(
                "[native] pod startup data refresh failed (continue with fallback): %s",
                exc, exc_info=True,
            )

        # Load daily basic
        self._load_daily_basic()

        # Load authoritative daily high/low limits. Tick supplies the current
        # price; its limit fields are only a fallback for missing daily rows.
        self._load_daily_limit_prices()

        # Load index constituents
        self._load_idx_cons()

        # Set globals for workers
        global _factor_fn, _factor_info, _market_df, _daily_basic_df
        _market_df = self._market_df
        _daily_basic_df = self._daily_basic_df

        # Load factor module
        if self.factor_module:
            mod = import_strategy_module(self.factor_module)
            _factor_fn = mod.factor_calculation
            self.factor_info = getattr(mod, "FACTOR_INFO", getattr(mod, "factor_info", {})) or {}
            _factor_info = self.factor_info
            self._factor_end_times = list(getattr(mod, "end_times", []) or [])
            self.factor_calculation = mod.factor_calculation
            self.outfun = getattr(mod, "outfun", None)
            logger.info("[native] loaded factor: %s factor_info=%s", self.factor_module, self.factor_info)
        else:
            logger.error("[native] FACTOR_MODULE not set!")
            return

        # Load daily factor module (optional, for different strategy at daily schedule)
        if self.daily_factor_module:
            try:
                dmod = import_strategy_module(self.daily_factor_module)
                self._daily_factor_fn = dmod.factor_calculation
                self._daily_factor_info = getattr(dmod, "FACTOR_INFO", getattr(dmod, "factor_info", {})) or {}
                self._daily_end_times = list(getattr(dmod, "end_times", []) or [])
                logger.info("[native] loaded daily factor: %s factor_info=%s end_times=%s",
                            self.daily_factor_module, self._daily_factor_info, self._daily_end_times)
            except Exception as exc:
                logger.error("[native] failed to load daily factor module %s: %s",
                             self.daily_factor_module, exc)

        # Load inference module (optional)
        inference_module = os.environ.get("INFERENCE_MODULE", "")
        if inference_module:
            try:
                imod = importlib.import_module(inference_module)
                self.inference_fn = getattr(imod, "inference", None)
                if self.inference_fn:
                    logger.info("[native] loaded inference: %s", inference_module)
                else:
                    logger.warning("[native] inference module %s has no 'inference' function", inference_module)
            except Exception as exc:
                logger.error("[native] failed to load inference module %s: %s", inference_module, exc)

        # Load portfolio context provider (optional). The provider owns broker
        # file access and should expose get_portfolio_context(date_str, end_time).
        portfolio_context_module = os.environ.get("PORTFOLIO_CONTEXT_MODULE", "")
        if portfolio_context_module:
            try:
                pmod = importlib.import_module(portfolio_context_module)
                self.portfolio_context_fn = getattr(pmod, "get_portfolio_context", None)
                if self.portfolio_context_fn:
                    logger.info("[native] loaded portfolio context: %s", portfolio_context_module)
                else:
                    logger.warning("[native] portfolio context module %s has no "
                                   "'get_portfolio_context' function",
                                   portfolio_context_module)
            except Exception as exc:
                logger.error("[native] failed to load portfolio context module %s: %s",
                             portfolio_context_module, exc)

        # Load trading universe module (optional, but must succeed if configured).
        # Traders implement trading_universe(daily_basic_df, idx_cons_df) -> list[str]
        # Called once at startup, result cached and passed to inference.
        trading_universe_module = os.environ.get("TRADING_UNIVERSE_MODULE", "")
        if trading_universe_module:
            try:
                tmod = importlib.import_module(trading_universe_module)
                self.trading_universe_fn = getattr(tmod, "trading_universe", None)
                if not self.trading_universe_fn:
                    logger.error("[native] trading universe module %s has no "
                                 "'trading_universe' function", trading_universe_module)
                    return
                logger.info("[native] loaded trading_universe: %s", trading_universe_module)
            except Exception as exc:
                logger.error("[native] failed to load trading universe module %s: %s",
                             trading_universe_module, exc)
                return

            # Call trading_universe at startup
            try:
                universe_codes = self.trading_universe_fn(
                    self._daily_basic_df, self._idx_cons_df,
                )
                if universe_codes is not None:
                    self._trading_universe_df = build_trading_universe_df(
                        universe_codes, self._daily_basic_df,
                    )
                    logger.info("[native] trading_universe returned %d codes", len(self._trading_universe_df))
                else:
                    logger.info("[native] trading_universe() returned None; using default universe")
            except Exception as exc:
                logger.error("[native] trading_universe() call failed: %s", exc)
                return

        # Init pool
        self._init_pool()
        self._init_order_worker()

        # Load previous day factors (for inference)
        if self.inference_fn is not None:
            self._load_prev_day_factors()

        # Build computation schedules from config
        self._schedules = build_schedules_from_env(self.factor_info)
        self._raw_archive_wait_daily_done = any(s.name == "daily" for s in self._schedules)
        if not self._raw_archive_wait_daily_done:
            self._post_close_daily_done.set()
        logger.info("[native] schedules: %s", [s.name for s in self._schedules])

        logger.info(
            "[native] open_position targets are calculated synchronously at 9:30 "
            "before realtime order conversion")

        # One-shot flatten at startup (sim reset; guarded by env + date flag)
        self._one_time_close_on_startup()

        if self._raw_archive_enabled:
            self._archive_thread = threading.Thread(
                target=self._archive_loop,
                name="native-raw-archive",
                daemon=True,
            )
            self._archive_thread.start()

        logger.info("[native] entering main loop")

        while True:
            try:
                now = time.time()
                now_dt = datetime.now()
                for schedule in self._schedules:
                    if schedule.should_run(now, now_dt, self.trading_day):
                        if schedule.name == "minute" and self._minute_compute_blocked():
                            continue
                        if schedule.name == "minute":
                            self._compute_running = True
                        schedule.mark_run(now, self.trading_day)
                        logger.info("[native] dispatching schedule=%s", schedule.name)
                        # 外挂产品调度名解析: "{slug}_{signal|open|position}"
                        # (保留字 slug 在注册表被拒, 不会劫持 daily_position 等内建名)
                        from ..inference.product_registry import parse_schedule_slug
                        parsed_index_schedule = parse_schedule_slug(
                            schedule.name, self._index_specs)
                        # daily_basic_refresh 不走 factor 计算，独立线程上传 T-0 OSS
                        if schedule.name == "daily_basic_refresh":
                            t = threading.Thread(
                                target=self._refresh_daily_basic_upload,
                                daemon=True,
                            )
                        # 9:26 取集合竞价价+判定一字涨停(尽力而为, 失败降级
                        # 不过滤), 独立线程 + 飞书告警
                        elif schedule.name == "auction_fetch":
                            t = threading.Thread(
                                target=self._run_auction_fetch_safe,
                                daemon=True,
                            )
                        # 9:30 前预计算两产品建仓 targets(提早发现计算问题留
                        # 补救窗口), 独立线程 + 成功/失败均飞书告警
                        elif schedule.name == "open_precompute":
                            t = threading.Thread(
                                target=self._run_open_precompute_safe,
                                daemon=True,
                            )
                        # minute_daily: 算完因子后按 10min 节拍挂多产品推理测试
                        # (MINUTE_TRADE_TEST 开关, 默认关 = 与直接计算完全等价)
                        elif schedule.name == "minute_daily":
                            t = threading.Thread(
                                target=self._compute_minute_daily,
                                args=(schedule,),
                                daemon=True,
                            )
                        # minagg: eileen 分钟因子盘中时钟(只算因子, 分片子
                        # 进程, 不推理不下单; tick 内自行做时钟命中/去重)
                        elif schedule.name == "minagg":
                            t = threading.Thread(
                                target=self._run_minagg_clock_tick_safe,
                                daemon=True,
                            )
                        # minagg_daily: 收盘全天档(次日推理的 v2 前日输入)
                        elif schedule.name == "minagg_daily":
                            t = threading.Thread(
                                target=self._run_minagg_daily_safe,
                                daemon=True,
                            )
                        # minagg_live_upload: 实盘 V2 窗口 → OSS 持久化
                        # (盘中每 10 分钟幂等上传; pod 缩容后次日从 OSS 读)
                        elif schedule.name == "minagg_live_upload":
                            t = threading.Thread(
                                target=self._run_minagg_live_upload_safe,
                                daemon=True,
                            )
                        # eileen_shadow: 双产品影子推理(只出仓位不推单)
                        elif schedule.name == "eileen_shadow":
                            t = threading.Thread(
                                target=self._run_eileen_shadow_tick_safe,
                                daemon=True,
                            )
                        elif parsed_index_schedule:
                            _idx_slug, _idx_action = parsed_index_schedule
                            handler = {
                                "signal": self._run_index_signal_safe,
                                "open": self._run_index_open_safe,
                                "position": self._run_index_position_safe,
                            }[_idx_action]
                            t = threading.Thread(
                                target=handler,
                                args=(_idx_slug,),
                                daemon=True,
                            )
                        else:
                            t = threading.Thread(
                                target=self._compute_and_output,
                                args=(schedule,),
                                daemon=True,
                            )
                        try:
                            t.start()
                        except Exception:
                            # Thread start failed: roll back the mark_run so the
                            # schedule can fire again next tick (otherwise daily
                            # would be permanently marked as run for the day),
                            # and release the minute guard.
                            schedule.unmark_run()
                            if schedule.name == "minute":
                                self._compute_running = False
                            logger.error("[native] failed to start thread for schedule=%s",
                                         schedule.name, exc_info=True)
                time.sleep(1)
            except KeyboardInterrupt:
                logger.info("[native] interrupted")
                break
            except Exception as e:
                logger.error("[native] error in main loop: %s", e, exc_info=True)
                time.sleep(5)

        # Cleanup
        self._stopped = True
        if self._archive_thread is not None:
            self._archive_thread.join(timeout=30)
        try:
            files_by_code = self._scan_shm_files()
            if files_by_code:
                fallback_kinds = self._parse_archive_kinds(
                    os.environ.get("RAW_ARCHIVE_EXIT_SNAPSHOT_KINDS"),
                    _DEFAULT_POST_CLOSE_ARCHIVE_KINDS,
                )
                if self._archive_native_incremental(files_by_code, kinds=fallback_kinds):
                    self._check_raw_upload_time(files_by_code)
                else:
                    logger.warning("[native] final archive snapshot incomplete, skip upload")
        except Exception as exc:
            logger.warning("[native] final archive/upload failed: %s", exc)
        self._release_pool()
        self._stop_order_worker()


def _query_deal_latency(orders_df: pd.DataFrame, push_sec: float, date_str: str, end_time: str) -> None:
    """Query DealOrder DBF and log market-data→deal total latency.

    Computes total delay from the exchange timestamp of the market data
    tick that triggered the order to the exchange timestamp of the trade fill.
    """
    try:
        import json
        import os
        import urllib.request
        import pandas as pd
        gw = os.environ.get("ORDER_GATEWAY_URL", "")
        token = os.environ.get("ORDER_GATEWAY_TOKEN", "")
        if not gw:
            return
        headers = {"Authorization": f"Bearer {token}"} if token else {}

        # Load factor result CSV for this cycle to get data_latency_ms
        factor_path = f"/data/factors/{date_str}_{end_time}.csv"
        data_latency = {}
        if os.path.exists(factor_path):
            try:
                fdf = pd.read_csv(factor_path)
                if "data_latency_ms" in fdf.columns and "ID_QI" in fdf.columns:
                    for _, r in fdf.iterrows():
                        lat = r["data_latency_ms"]
                        if pd.notna(lat) and 100 < lat < 60000:
                            data_latency[str(r["ID_QI"]).split(".")[0].zfill(6)] = int(lat)
            except Exception:
                pass

        # Query DealOrder DBF
        req = urllib.request.Request(f"{gw.rstrip('/')}/v1/atx/report?file=DealOrder_{date_str}.dbf", headers=headers)
        try:
            resp = urllib.request.urlopen(req, timeout=5)
            all_deals = json.loads(resp.read()).get("rows", [])
        except Exception:
            all_deals = []

        if not all_deals:
            return

        # Get pushed stock codes
        pushed_codes = set()
        for col in ("code", "symbol"):
            if col in orders_df.columns:
                pushed_codes.update(orders_df[col].astype(str).str.split(".").str[0].str.zfill(6).tolist())

        # For pushed orders, estimate market exchange time = push_sec - 6s(compute+fork) - data_latency_ms
        # Then compute total: deal_exchange_time - market_exchange_time
        deal_latencies = {}
        for d in all_deals:
            sym = str(d.get("Symbol", ""))
            dt_raw = str(d.get("DealTime", ""))
            if not dt_raw or len(dt_raw) < 17:
                continue
            code6 = sym[:6].zfill(6)
            if code6 not in pushed_codes:
                continue
            h = int(dt_raw[8:10])
            m = int(dt_raw[10:12])
            s = int(dt_raw[12:14])
            ms = int(dt_raw[14:17])
            deal_sec = h * 3600 + m * 60 + s + ms / 1000

            # Estimate market data exchange timestamp
            # push_sec - 6s = cycle snap time, minus data_latency_ms = exchange tick time
            lat_ms = data_latency.get(code6, 1000)  # default 1s if no data
            market_exchange_sec = push_sec - 6.0 - (lat_ms / 1000)
            total_lat = deal_sec - market_exchange_sec
            if 0 < total_lat < 180:
                deal_latencies[sym] = (market_exchange_sec, deal_sec, total_lat)

        if deal_latencies:
            total_lats = [v[2] for v in deal_latencies.values()]
            avg_lat = sum(total_lats) / len(total_lats)
            max_lat = max(total_lats)
            codes_str = " ".join(sorted(deal_latencies.keys()))
            # Show one detailed example
            ex = next(iter(deal_latencies.items()))
            ex_sym, (ex_mkt, ex_deal, ex_lat) = ex
            def _s2h(s):
                hh = int(s // 3600); mm = int((s % 3600) // 60); ss = s % 60
                return f"{hh:02d}:{mm:02d}:{ss:05.2f}"
            logger.info(
                "[deal-latency] end_time=%s deals=%d avg=%.1fs max=%.1fs "
                "eg=%s market=%s deal=%s total=%.1fs",
                end_time, len(deal_latencies), avg_lat, max_lat,
                ex_sym, _s2h(ex_mkt), _s2h(ex_deal), ex_lat,
            )
        else:
            logger.info("[deal-latency] end_time=%s deals=0 (pending)", end_time)
    except Exception as exc:
        logger.warning("[deal-latency] query failed: %s", exc)


def _order_worker_loop(order_queue) -> None:
    """Persistent order gateway worker."""
    logger.info("[order-gateway] worker loop started")
    try:
        while True:
            item = order_queue.get()
            if item is None:
                break
            try:
                orders_df, date_str, end_time = item
                _push_to_order_gateway(orders_df, date_str, end_time)
                # Log push-to-deal latency
                from datetime import datetime as _dt
                _now = _dt.now()
                push_sec = _now.hour * 3600 + _now.minute * 60 + _now.second + _now.microsecond / 1_000_000
                _query_deal_latency(orders_df, push_sec, date_str, end_time)
            except Exception as exc:
                logger.error("[order-gateway] worker task failed: %s", exc, exc_info=True)
    finally:
        logger.info("[order-gateway] worker loop stopped")


def _write_close_flag(path: str) -> None:
    """Write the one-time-close completion flag (date-stamped)."""
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(f"done at {datetime.now().isoformat()}\n")
    except Exception as exc:
        logger.warning("[one-time-close] flag write failed: %s", exc)


def _push_to_order_gateway(orders_df: pd.DataFrame, date_str: str, end_time: str) -> None:
    """Push orders through order-gateway.

    Env vars:
        ORDER_GATEWAY_URL: HTTP gateway base URL, e.g. http://172.16.0.47:18080
        ORDER_GATEWAY_TOKEN: HTTP bearer token
        ORDER_GATEWAY_TIMEOUT: HTTP timeout seconds
        BROKER_ACCOUNT_ID: optional account id
        ORDER_DEFAULT_STRATEGY: default strategy name in rows
    """
    gateway_url = os.environ.get("ORDER_GATEWAY_URL", "")
    if not gateway_url:
        logger.warning("[order-gateway] ORDER_GATEWAY_URL not configured, skip order push")
        return
    _push_to_order_gateway_http(orders_df, date_str, end_time, gateway_url)


def _order_push_configured() -> bool:
    return bool(os.environ.get("ORDER_GATEWAY_URL", ""))


def _push_to_order_gateway_http(orders_df: pd.DataFrame, date_str: str, end_time: str, gateway_url: str) -> None:
    account_id = os.environ.get("BROKER_ACCOUNT_ID", "")
    orders = _build_order_gateway_orders(orders_df, date_str, end_time)
    if not orders:
        logger.warning("[order-gateway] no valid order rows; required columns include code, side, volume")
        return

    payload = {
        "account_id": account_id,
        "orders": orders,
    }
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    token = os.environ.get("ORDER_GATEWAY_TOKEN", "")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    timeout = float(os.environ.get("ORDER_GATEWAY_TIMEOUT", "10"))
    url = f"{gateway_url.rstrip('/')}/v1/orders"

    try:
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            response_text = resp.read().decode("utf-8", errors="replace")
        try:
            response = json.loads(response_text)
        except Exception:
            response = {}
        if response and not response.get("ok", False):
            logger.error("[order-gateway] push rejected: %s", response)
            return
        # 网关接受了请求，但内部可能因资金不足/字段非法跳过了部分订单。
        # 网关返回 rows（实际写 DBF 行数）、skipped（跳过原因）、record_failed
        # （RecordOrder 失败明细）。这里完整记录，避免"看似全推成功"的假象。
        dbf_rows = response.get("rows", len(orders)) if response else len(orders)
        skipped = response.get("skipped", []) if response else []
        record_failed = response.get("record_failed", []) if response else []
        logger.info("[order-gateway] pushed %d rows (sent=%d, dbf=%d) to %s file=%s",
                    len(orders), len(orders), dbf_rows, url,
                    response.get("order_file", "") if response else "")
        if skipped:
            logger.warning("[order-gateway] %d orders skipped by gateway: %s",
                           len(skipped), skipped)
        if record_failed:
            logger.error("[order-gateway] %d orders failed RecordOrder: %s",
                         len(record_failed), record_failed)
        if skipped or record_failed:
            sent = dbf_rows
            dropped = len(orders) - sent
            logger.error("[order-gateway] %d/%d orders NOT written to DBF "
                         "(check cash validation / position availability)",
                         dropped, len(orders))
    except urllib.error.HTTPError as exc:
        body_text = exc.read().decode("utf-8", errors="replace")
        logger.error("[order-gateway] HTTP %s: %s", exc.code, body_text[:500])
    except Exception as exc:
        logger.error("[order-gateway] push failed: %s", exc)


def _build_order_gateway_orders(orders_df: pd.DataFrame, date_str: str, end_time: str) -> List[dict]:
    # The engine owns execution routing. Model rows, environment variables and
    # the retired split flag cannot change the selected algorithm.
    algo_strategy = ORDER_EXECUTION_ALGO
    orders = []
    for _, row in orders_df.iterrows():
        code = _order_symbol(row.get("symbol", row.get("code", "")))
        volume = _order_volume(row)
        side = _order_side(row)
        if not code or volume <= 0 or not side:
            continue
        # Realtime price metadata remains in orders_df for sizing and limit-up
        # checks, but it is not part of the gateway request. VWAP receives only
        # quantity and algorithm parameters, matching the ATX protocol.
        strategy = str(row.get("strategy", "") or os.environ.get("ORDER_DEFAULT_STRATEGY", "quant_platform"))
        note = str(row.get("note", "") or row.get("remark", "") or
                   f"{strategy}_{date_str}{end_time}_{code}_{side}")

        algo_param = row.get("algo_param", row.get("atx_algo_param", ""))
        if algo_param not in {"", None} and not pd.isna(algo_param):
            raw_algo_param = str(algo_param).strip()
            fields = [part.strip() for part in re.split(r"[:;,&|]", raw_algo_param)]
            safe_fields = [
                part for part in fields
                if part and not (
                    "=" in part
                    and part.split("=", 1)[0].strip().lower() == "price"
                )
            ]
            if len(safe_fields) != len([part for part in fields if part]):
                logger.warning(
                    "[order-gateway] stripped execution price from algo_param: code=%s",
                    code)
                algo_param = ":".join(safe_fields)
        explicit_id = str(row.get("order_id", "") or "")
        if explicit_id:
            order_id = explicit_id
        else:
            # Stable idempotent id derived from order content. The same logical
            # order yields the same id across retries/re-runs so the gateway can
            # deduplicate. Includes strategy/algo so orders assigned to different
            # execution strategies are not collapsed by gateway idempotency.
            # Execution price is intentionally absent and therefore excluded
            # from the idempotency key as well.
            content = "|".join([
                date_str, end_time, code, side, str(int(volume)),
                ORDER_ID_EXECUTION_MODE, strategy, algo_strategy,
                str(algo_param or ""),
            ])
            order_id = f"{strategy}_" + hashlib.md5(content.encode("utf-8")).hexdigest()[:12]
        order = {
            "order_id": order_id,
            "symbol": code,
            "side": side,
            "volume": int(volume),
            "strategy": strategy,
            "note": note,
        }
        if algo_param not in {"", None} and not pd.isna(algo_param):
            order["algo_param"] = str(algo_param)
        if algo_strategy:
            order["algo_strategy"] = algo_strategy
        # 执行算法参数（gateway 侧按 vwap/twap 解释支持的字段）
        for field in ("max_percent", "up_limit", "down_limit"):
            val = row.get(field)
            if val not in {"", None, 0} and not pd.isna(val):
                order[field] = float(val)
        orders.append(order)
    logger.info(
        "[order-gateway] engine execution algo=%s: total=%d",
        algo_strategy, len(orders))
    return orders


def _order_symbol(code: object) -> str:
    raw = str(code or "").strip().upper()
    if not raw:
        return ""
    if raw.endswith(".SH"):
        return raw[:6] + ".SH"
    if raw.endswith(".SZ"):
        return raw[:6] + ".SZ"
    if len(raw) == 8 and raw.startswith("SH"):
        return raw[2:] + ".SH"
    if len(raw) == 8 and raw.startswith("SZ"):
        return raw[2:] + ".SZ"
    if len(raw) == 6 and raw[0] == "6":
        return raw + ".SH"
    if len(raw) == 6 and raw[0] in {"0", "3"}:
        return raw + ".SZ"
    return raw


def _order_volume(row: pd.Series) -> int:
    for col in ("order_volume", "volume", "qty", "quantity"):
        if col in row and pd.notna(row[col]):
            try:
                return int(float(row[col]))
            except Exception:
                return 0
    return 0


def _order_side(row: pd.Series) -> str:
    side = str(row.get("side", row.get("action", "")) or "").strip().lower()
    if side in {"buy", "b", "long", "1", "23", "买", "买入"}:
        return "buy"
    if side in {"sell", "s", "short", "2", "24", "卖", "卖出"}:
        return "sell"
    return ""


def _result_codes(result_df: pd.DataFrame) -> List[str]:
    """Extract code values from a factor result DataFrame."""
    for col in ("code", "Code", "stock_code"):
        if col in result_df.columns:
            return result_df[col].dropna().astype(str).tolist()
    return []


def _worker_init(factor_module: str, daily_basic_df: pd.DataFrame,
                 market_df: pd.DataFrame, factor_info: Dict[str, Any]) -> None:
    """Initialize worker process."""
    global _factor_fn, _factor_info, _market_df, _daily_basic_df, _strategy_cache
    _market_df = market_df
    _daily_basic_df = daily_basic_df
    _factor_info = factor_info or {}
    if factor_module:
        _factor_fn, cached_info = _get_worker_strategy(factor_module, _factor_info)
        _factor_info = cached_info or _factor_info


def main() -> None:
    """Entry point."""
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    engine = NativeEngine()
    engine.run()


if __name__ == "__main__":
    main()
