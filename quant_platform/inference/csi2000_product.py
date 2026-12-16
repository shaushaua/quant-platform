# -*- coding: utf-8 -*-
"""中证2000 产品 —— 兼容层(2026-11 泛化重构)。

实现已全部迁入 index_product.IndexProduct(ProductSpec 驱动的通用指数增强
产品框架), 本模块只保留旧函数名/常量的稳定入口:
  - 引擎(native_engine)与新调度已走 IndexProduct;
  - scripts/csi2000_signal.py CLI、旧测试与手动运维命令仍用本模块名。

旧签名原样保留(broker 参数仍可注入); 内部每次调用现场构建 csi2000 的
ProductSpec(读当前 env 与本模块常量), 行为与泛化前一致。
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

import pandas as pd

from .index_product import (  # noqa: F401  (re-export 兼容)
    BrokerAdapter,
    VirtualBrokerAdapter,
    YinHeBrokerAdapter,
    _ensure_position_prices,
    _load_close_prices,
    _resolve_order_prices,
    daily_factors_ready,
    load_daily_factors,
    resolve_recent_factor_date,
)
from .product_registry import ProductSpec
from .index_product import IndexProduct, get_broker as _get_broker

BENCHMARK = "932000"
VIRTUAL_CAPITAL = 10_000_000.0
OUT_DIR = Path(os.environ.get("CSI2000_OUT_DIR", "/data/factors/csi2000"))


def _spec() -> ProductSpec:
    """现场构建 csi2000 规格(读本模块常量与旧 env, 保持旧语义)。"""
    return ProductSpec(
        slug="csi2000",
        benchmark_code=BENCHMARK,
        index_suffix=os.environ.get("CSI2000_INDEX_SUFFIX", "ZICN"),
        broker=os.environ.get("CSI2000_BROKER", "virtual"),
        gateway_url=(os.environ.get("CSI2000_GATEWAY_URL")
                     or os.environ.get("ORDER_GATEWAY_URL", "")),
        account_id=os.environ.get("CSI2000_ACCOUNT_ID", "201500101750"),
        out_dir=OUT_DIR,
        virtual_capital=VIRTUAL_CAPITAL,
        order_id_prefix="csi2k",
    )


def _product(broker: Optional[BrokerAdapter] = None) -> IndexProduct:
    return IndexProduct(_spec(), broker=broker)


def get_broker(name: str) -> BrokerAdapter:
    """兼容旧调用方: 按旧环境变量名构建 csi2000 broker。"""
    spec = _spec()
    spec = ProductSpec(
        slug=spec.slug, benchmark_code=spec.benchmark_code,
        index_suffix=spec.index_suffix, broker=name,
        gateway_url=spec.gateway_url, account_id=spec.account_id,
        out_dir=spec.out_dir, virtual_capital=spec.virtual_capital,
        order_id_prefix=spec.order_id_prefix,
        signal_time=spec.signal_time, open_time=spec.open_time,
        open_deadline=spec.open_deadline, position_time=spec.position_time,
        position_deadline=spec.position_deadline,
    )
    return _get_broker(spec)


def load_composition_csi2000(trading_day: str) -> pd.DataFrame:
    return _product().load_composition(trading_day)


def run_csi2000_signal(trading_day: str,
                       broker: Optional[BrokerAdapter] = None,
                       factor_date: Optional[str] = None,
                       push: bool = True,
                       factor_df: Optional[pd.DataFrame] = None) -> Optional[pd.DataFrame]:
    return _product(broker).run_signal(
        trading_day, factor_date=factor_date, push=push, factor_df=factor_df)


def run_csi2000_open(trading_day: str,
                     broker: Optional[BrokerAdapter] = None,
                     targets_override: Optional[pd.DataFrame] = None,
                     latest_prices: Optional[dict] = None,
                     limit_prices: Optional[dict] = None,
                     push: bool = True) -> Optional[pd.DataFrame]:
    return _product(broker).run_open(
        trading_day, targets_override=targets_override,
        latest_prices=latest_prices, limit_prices=limit_prices, push=push)


def run_csi2000_position(trading_day: str,
                         broker: Optional[BrokerAdapter] = None,
                         factor_file: Optional[str] = None,
                         wait_seconds: int = 600,
                         latest_prices: Optional[dict] = None,
                         factor_df: Optional[pd.DataFrame] = None) -> Optional[pd.DataFrame]:
    return _product(broker).run_position(
        trading_day, factor_file=factor_file, wait_seconds=wait_seconds,
        latest_prices=latest_prices, factor_df=factor_df)
