# -*- coding: utf-8 -*-
"""指数增强外挂产品的注册表: ProductSpec + 环境装载。

把"一个外挂产品"的全部身份收敛为一份 ProductSpec(基准/资金/目录/
broker 接线/调度时间/编号前缀), 引擎与调度层按注册表循环, 上新产品
(如中证1000)零代码改动 —— 只加 env。

env 约定(以 slug=csi1000 为例, 全部可选):
    INDEX_PRODUCTS            注册的产品列表, 逗号分隔(缺省 "csi2000")
    CSI1000_BENCHMARK         基准指数代码(必填, 如 000852)
    CSI1000_INDEX_SUFFIX      MySQL get_index_weight 的指数后缀
                              (缺省按 benchmark 查表: 932000→ZICN, 其余→XSHG)
    CSI1000_BROKER            适配器名(缺省 virtual)
    CSI1000_GATEWAY_URL       实盘网关地址(缺省回退 ORDER_GATEWAY_URL)
    CSI1000_ACCOUNT_ID        资金账号(实盘第三道锁)
    CSI1000_OUT_DIR           输出目录(缺省 /data/factors/{slug})
    CSI1000_VIRTUAL_CAPITAL   虚盘资金(缺省 1000 万)
    CSI1000_ORDER_ID_PREFIX   外部编号前缀(缺省按 slug 派生, 总长 ≤30 预算)
    CSI1000_SIGNAL_TRIGGER_TIME / _OPEN_TRIGGER_TIME / _OPEN_DEADLINE
    CSI1000_POSITION_TRIGGER_TIME / _POSITION_DEADLINE

csi2000 兼容: 未配 INDEX_PRODUCTS 时注册表只含 csi2000, 且其缺省值
逐项等于现有 CSI2000_* env 的语义 —— 不配任何新 env, 行为与重构前
完全一致。
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

# 网关 atxExternalIDMaxLen=30; 编号形如 {prefix}_{td}_{code6}_{batch4},
# 固定部分 1+8+1+6+1+4=21 字符 → 前缀预算 9, 保守取 5。
_ORDER_ID_PREFIX_BUDGET = 5

# MySQL get_index_weight 的指数后缀(银河数据源的代码体系)。
# 932000(中证2000) 在 ZICN 体系; 沪深指数常规代码走 XSHG。
_INDEX_SUFFIX_MAP = {"932000": "ZICN"}


@dataclass(frozen=True)
class ProductSpec:
    """一个指数增强外挂产品的全部身份配置。"""

    slug: str                       # 产品短名: 文件前缀/日志/飞书/调度名
    benchmark_code: str             # 基准指数(传 inference benchmark_code)
    index_suffix: str               # MySQL 指数后缀, 如 ZICN/XSHG
    broker: str = "virtual"         # 适配器名: virtual / yinhe / ...
    gateway_url: str = ""           # 实盘网关(空=virtual 或回退全局)
    account_id: str = ""            # 资金账号(实盘接线第三道锁)
    out_dir: Path = Path("/data/factors")
    virtual_capital: float = 10_000_000.0
    order_id_prefix: str = ""       # 缺省按 slug 派生
    signal_time: str = "15:12"
    open_time: str = "09:30"
    open_deadline: str = "09:45"
    position_time: str = "14:51"
    position_deadline: str = "15:00"

    @property
    def order_prefix(self) -> str:
        return self.order_id_prefix or self.slug[:_ORDER_ID_PREFIX_BUDGET]


def _env(suffix: str, default: str = "") -> str:
    return os.environ.get(suffix, default).strip()


def _slug_default_prefix(slug: str) -> str:
    """csi2000 历史前缀是 csi2k(非 slug 直切), 保持字节不变。"""
    return {"csi2000": "csi2k"}.get(slug) or slug[:_ORDER_ID_PREFIX_BUDGET]


def _load_one(slug: str) -> ProductSpec:
    """读一个产品的 env(带 csi2000 旧 env 兼容)。"""
    s = slug.upper()
    # csi2000 旧 env 优先级低于新 {SLUG}_*, 但作为缺省值继续生效
    if slug == "csi2000":
        benchmark = _env(f"{s}_BENCHMARK", "932000")
        broker = _env(f"{s}_BROKER", _env("CSI2000_BROKER", "virtual"))
        gateway = _env(f"{s}_GATEWAY_URL", _env("CSI2000_GATEWAY_URL"))
        account = _env(f"{s}_ACCOUNT_ID", _env("CSI2000_ACCOUNT_ID", "201500101750"))
        out_dir = _env(f"{s}_OUT_DIR", _env("CSI2000_OUT_DIR", "/data/factors/csi2000"))
        capital = float(_env(f"{s}_VIRTUAL_CAPITAL", "10000000"))
        prefix = _env(f"{s}_ORDER_ID_PREFIX", _slug_default_prefix(slug))
        signal = _env(f"{s}_SIGNAL_TRIGGER_TIME", _env("CSI2000_SIGNAL_TRIGGER_TIME", "15:12"))
        open_t = _env(f"{s}_OPEN_TRIGGER_TIME", _env("CSI2000_OPEN_TRIGGER_TIME", "09:30"))
        open_d = _env(f"{s}_OPEN_DEADLINE", _env("CSI2000_OPEN_DEADLINE", "09:45"))
        pos_t = _env(f"{s}_POSITION_TRIGGER_TIME", _env("CSI2000_POSITION_TRIGGER_TIME", "14:51"))
        pos_d = _env(f"{s}_POSITION_DEADLINE", _env("CSI2000_POSITION_DEADLINE", "15:00"))
    else:
        benchmark = _env(f"{s}_BENCHMARK")
        if not benchmark:
            raise RuntimeError(
                f"INDEX_PRODUCTS 含 {slug!r} 但未配 {s}_BENCHMARK(基准指数代码)")
        broker = _env(f"{s}_BROKER", "virtual")
        gateway = _env(f"{s}_GATEWAY_URL")
        account = _env(f"{s}_ACCOUNT_ID")
        out_dir = _env(f"{s}_OUT_DIR", f"/data/factors/{slug}")
        capital = float(_env(f"{s}_VIRTUAL_CAPITAL", "10000000"))
        prefix = _env(f"{s}_ORDER_ID_PREFIX", _slug_default_prefix(slug))
        signal = _env(f"{s}_SIGNAL_TRIGGER_TIME", "15:12")
        open_t = _env(f"{s}_OPEN_TRIGGER_TIME", "09:30")
        open_d = _env(f"{s}_OPEN_DEADLINE", "09:45")
        pos_t = _env(f"{s}_POSITION_TRIGGER_TIME", "14:51")
        pos_d = _env(f"{s}_POSITION_DEADLINE", "15:00")

    suffix = _env(f"{s}_INDEX_SUFFIX", _INDEX_SUFFIX_MAP.get(benchmark, "XSHG"))
    if not gateway:
        gateway = _env("ORDER_GATEWAY_URL")  # 单网关多 broker 部署的回退
    return ProductSpec(
        slug=slug, benchmark_code=benchmark, index_suffix=suffix,
        broker=broker, gateway_url=gateway.rstrip("/"), account_id=account,
        out_dir=Path(out_dir), virtual_capital=capital, order_id_prefix=prefix,
        signal_time=signal, open_time=open_t, open_deadline=open_d,
        position_time=pos_t, position_deadline=pos_d,
    )


def load_products_from_env() -> Dict[str, ProductSpec]:
    """按 INDEX_PRODUCTS 装载全部产品规格(顺序保持注册顺序)。"""
    raw = _env("INDEX_PRODUCTS", "csi2000")
    slugs: List[str] = []
    for item in raw.split(","):
        slug = item.strip().lower()
        if slug and slug not in slugs:
            slugs.append(slug)
    if not slugs:
        raise RuntimeError("INDEX_PRODUCTS 解析为空")
    # 保留字: 这些前缀是引擎内建调度名(daily_position/open_position/...),
    # 注册成产品 slug 会劫持 dispatch 解析, 直接拒绝。
    reserved = {"daily", "open", "minute"}
    clash = reserved & set(slugs)
    if clash:
        raise RuntimeError(f"产品 slug 不可用保留字: {sorted(clash)}")
    products = {slug: _load_one(slug) for slug in slugs}
    # 编号前缀跨产品必须不同(券商按编号去重)
    prefixes: Dict[str, str] = {}
    for spec in products.values():
        if spec.order_prefix in prefixes:
            raise RuntimeError(
                f"产品编号前缀冲突: {spec.slug} 与 {prefixes[spec.order_prefix]} "
                f"都是 {spec.order_prefix!r} — 配 {spec.slug.upper()}_ORDER_ID_PREFIX 区分")
        prefixes[spec.order_prefix] = spec.slug
    return products


def parse_schedule_slug(schedule_name: str,
                        products: Optional[Dict[str, ProductSpec]] = None) -> Optional[tuple]:
    """'{slug}_{action}' 调度名 → (slug, action); 不在注册表返回 None。

    action ∈ {signal, open, position}。slug 本身不含下划线(注册时校验)。
    """
    products = products if products is not None else load_products_from_env()
    for action in ("signal", "open", "position"):
        if schedule_name.endswith(f"_{action}"):
            slug = schedule_name[: -(len(action) + 1)]
            if slug in products:
                return slug, action
    return None
