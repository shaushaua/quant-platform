# -*- coding: utf-8 -*-
"""指数增强外挂产品的通用实现(由 ProductSpec 驱动, 2026-11 自 csi2000 泛化)。

一个 IndexProduct 实例 = 一个产品(中证2000 / 中证1000 / ...)。
与实盘全指信号并列、互不影响:
  - 同一套因子(protected_eillen 全市场计算) + 同一个模型(models_*.pkl)
  - 池 = 指数成分(universe 限定, 纯池内选股)
  - 基准 = spec.benchmark_code — 通过 inference(benchmark_code=...) 参数
    传入, 不写 os.environ, 同一引擎进程内各产品互不污染
  - 资金/持仓/委托 完全独立 —— BrokerAdapter 按产品注入:
      * virtual: CSV 模拟持仓(虚盘资金 spec.virtual_capital)
      * yinhe:   银河启明 iTrade(order-gateway 路由, 账户锁)
      * 新券商:  实现 get_positions/push_orders 两方法即可

触发方式(引擎内, schedule 名 = f"{spec.slug}_{action}"):
  {slug}_signal   15:12 盘后信号(daily 因子产出后)
  {slug}_open     09:30 实盘执行(T-1 因子, 预计算/预建包)
  {slug}_position 14:5x 盘中调仓(引擎 daily_position 现算因子内存直传)

输出: {out_dir}/{slug}_targets_{td}.csv    目标持仓(信号)
       {out_dir}/{slug}_orders_{td}.csv    委托差额(虚盘落盘)
       {out_dir}/{slug}_positions_{td}.csv 模拟持仓(次日 current)
"""
from __future__ import annotations

import io
import logging
import os
import time
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Optional

import pandas as pd

from .product_registry import ProductSpec

logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════
# 券商适配器: 产品的仓位/下单通道(按产品实例化)
# 接新券商 API 时实现本接口即可, 优化器与信号链路零改动。
# ══════════════════════════════════════════════════════════════════

class BrokerAdapter(ABC):
    """产品与券商 API 的边界接口。

    约定:
      get_positions 返回 PortfolioContext(positions/account)。
        positions 列: code(6位) / qty(float) / last_price(float)
        account 列: total_asset / available_cash / market_value
      push_orders 接收订单 DataFrame(code/side/volume/price), 由适配器
        翻译成券商 API 调用。虚盘实现只落盘。
    """

    name: str = "base"

    @abstractmethod
    def get_positions(self, trading_day: str) -> "PortfolioContext":
        """拉取产品当前持仓(实盘=券商查仓 API)。"""

    @abstractmethod
    def push_orders(self, orders: pd.DataFrame, trading_day: str) -> bool:
        """推送委托(实盘=券商下单 API)。返回是否成功。"""


class VirtualBrokerAdapter(BrokerAdapter):
    """虚拟适配器(默认): CSV 模拟持仓 + 订单落盘, 不打真实委托。"""

    name = "virtual"

    def __init__(self, spec: ProductSpec):
        self.spec = spec

    def _latest_holdings(self, trading_day: str) -> pd.DataFrame:
        prev = sorted(self.spec.out_dir.glob(f"{self.spec.slug}_positions_*.csv"))
        prev = [p for p in prev if p.stem != f"{self.spec.slug}_positions_{trading_day}"]
        if not prev:
            return pd.DataFrame()
        h = pd.read_csv(prev[-1])
        return h if not h.empty else pd.DataFrame()

    def get_positions(self, trading_day: str) -> "PortfolioContext":
        from quant_platform.inference.interface import PortfolioContext

        holdings = self._latest_holdings(trading_day)
        capital = self.spec.virtual_capital
        if holdings.empty:
            account = pd.DataFrame([{
                "total_asset": capital,
                "available_cash": capital,
                "market_value": 0.0,
            }])
            logger.info("[%s] 空仓起步(虚拟 %.0f万)", self.spec.slug, capital / 1e4)
        else:
            mv = float((holdings["qty"].astype(float) * holdings["last_price"].astype(float)).sum())
            account = pd.DataFrame([{
                "total_asset": capital,
                "available_cash": 0.0,
                "market_value": mv,
            }])
            logger.info("[%s] 模拟持仓 %d 只, 市值 %.0f万",
                        self.spec.slug, len(holdings), mv / 1e4)
        return PortfolioContext(
            account_id=f"{self.spec.slug}-virtual", broker=self.name,
            positions=holdings, account=account, meta={},
        )

    def push_orders(self, orders: pd.DataFrame, trading_day: str) -> bool:
        self.spec.out_dir.mkdir(parents=True, exist_ok=True)
        path = self.spec.out_dir / f"{self.spec.slug}_orders_{trading_day}.csv"
        orders.to_csv(path, index=False)
        logger.info("[%s] (虚拟)订单落盘: %s (%d 笔)", self.spec.slug, path, len(orders))
        return True


class YinHeBrokerAdapter(BrokerAdapter):
    """银河启明 iTrade 适配器(实盘)。

    下单: order-gateway 多 broker 路由 → POST /v1/orders {"broker":"yinhe"}
          → 写启明扫单目录的 OrderAlgo_YYYYMMDD.dbf(协议与 ATX 同源)。
          OrdType 由 gateway config 的 algo_codes 映射:
          皓兴VWAP=205 / 皓兴TWAP=204 / 跃然T0=601;请求带 algo_strategy。
    持仓/资金: gateway → 启明 ReportPosition/ReportBalance dbf
          (?broker=yinhe); 不可用时 fallback CSV 虚拟账本。
    多产品: 每产品一个实例(各自的网关地址/资金账号/编号前缀来自 spec)。
    """

    name = "yinhe"

    def __init__(self, spec: ProductSpec):
        self.spec = spec
        # 交易机是独立网关时必须单独配地址(nginx 8080 /yinhe/ 前缀),
        # 否则会把订单发到别的网关。spec 已在注册表回退 ORDER_GATEWAY_URL
        # (单网关同时挂多 broker 的部署形式仍可用)。
        self.gateway_url = spec.gateway_url.rstrip("/")
        self.token = os.environ.get("ORDER_GATEWAY_TOKEN", "")
        # 第三道锁: 网关回报的 account_id 必须等于本产品账户,
        # 任何接线/路由/机器身份错误在这里拦下, 拒绝交易。
        self.expected_account = spec.account_id.strip()
        # 虚拟回退默认关闭: 实盘模式下任何账户获取失败都必须中止,
        # 回退虚拟账本会导致"真实下单 + 虚拟持仓 sizing"的错单。
        # 仅调试时显式置 1。
        self.fallback_to_virtual = os.environ.get(
            "YINHE_FALLBACK_VIRTUAL_POSITIONS", "0") in ("1", "true", "yes")
        self._virtual = VirtualBrokerAdapter(spec)

    def get_positions(self, trading_day: str) -> "PortfolioContext":
        from quant_platform.inference.interface import PortfolioContext

        if self.gateway_url:
            try:
                ctx = self._fetch_gateway_context(trading_day)
                logger.info("[%s:yinhe] gateway 账户: 持仓 %d 只, 总资产 %.0f, 可用 %.0f",
                            self.spec.slug,
                            len(ctx.positions),
                            float(ctx.account["total_asset"].iloc[0]),
                            float(ctx.account["available_cash"].iloc[0]))
                return ctx
            except Exception as exc:
                if "ACCOUNT_MISMATCH" in str(exc):
                    raise  # 接线错误绝不回退虚拟账本(否则真实下单+假持仓=sizing 灾难)
                if not self.fallback_to_virtual:
                    raise
                logger.warning("[%s:yinhe] gateway 账户获取失败(%s), 回退虚拟账本",
                               self.spec.slug, exc)
        if self.fallback_to_virtual:
            return self._virtual.get_positions(trading_day)
        raise RuntimeError("yinhe 账户不可用且未开虚拟回退")

    def _fetch_gateway_context(self, trading_day: str = "") -> "PortfolioContext":
        import json as _json
        import urllib.request as _rq
        from quant_platform.inference.interface import PortfolioContext

        def _get(path):
            req = _rq.Request(
                f"{self.gateway_url}{path}",
                headers={"Authorization": f"Bearer {self.token}"})
            with _rq.urlopen(req, timeout=10) as resp:
                return _json.loads(resp.read())

        pos_payload = _get("/v1/positions?broker=yinhe")
        if not pos_payload.get("ok"):
            raise RuntimeError(f"positions: {pos_payload.get('error')}")
        # 账户名配置错(差一个字)的典型形态: ok=true 但 0 行匹配。
        # 网关会带 client_names_in_report 提示真实名单 —— 这里硬中止。
        if pos_payload.get("client_name_mismatch"):
            raise RuntimeError(
                "ACCOUNT_MISMATCH: gateway client_name 未匹配到任何回报行, "
                f"回报内实际账户名: {pos_payload.get('client_names_in_report')} — "
                "需修正网关配置中的 client_name 后重打包")
        got_acct = str(pos_payload.get("account_id") or "").strip()
        if got_acct != self.expected_account:
            raise RuntimeError(
                f"ACCOUNT_MISMATCH: 网关回报 account_id={got_acct!r} != 本产品账户 "
                f"{self.expected_account!r} — 接线错误, 拒绝交易 "
                f"(检查 {self.spec.slug.upper()}_GATEWAY_URL / nginx 路由 / 网关机器身份)")
        bal_payload = _get("/v1/balance?broker=yinhe")
        if not bal_payload.get("ok"):
            raise RuntimeError(f"balance: {bal_payload.get('error')}")
        if pos_payload.get("stale"):
            logger.warning("[%s:yinhe] 持仓回报过期 %ss (%s)",
                           self.spec.slug,
                           int(pos_payload.get("stale_seconds", 0)),
                           pos_payload.get("source_file"))

        positions = pd.DataFrame(pos_payload.get("positions") or [])
        if not positions.empty:
            positions = positions.rename(columns={
                "symbol": "code", "volume": "qty", "available_volume": "available_qty"})
            for col in ("code",):
                if col in positions.columns:
                    positions[col] = positions[col].astype(str).str.split(".").str[0].str.zfill(6)
            positions = _ensure_position_prices(positions, trading_day)
        bal = bal_payload.get("balance") or {}
        account = pd.DataFrame([{
            "total_asset": float(bal.get("total_asset", 0) or 0),
            "available_cash": float(bal.get("available_cash", 0) or 0),
            "market_value": float(bal.get("market_value", 0) or 0),
        }])
        return PortfolioContext(
            account_id=f"{self.spec.slug}-yinhe", broker=self.name,
            positions=positions, account=account,
            meta={"source": "qiming_report"})

    def push_orders(self, orders: pd.DataFrame, trading_day: str) -> bool:
        import json as _json
        import urllib.request as _rq
        if not self.gateway_url:
            raise RuntimeError(
                f"{self.spec.slug.upper()}_GATEWAY_URL/ORDER_GATEWAY_URL 未配置, "
                "yinhe 适配器无法下单")
        payload = []
        prefix = self.spec.order_prefix
        for _, r in orders.iterrows():
            code6 = str(r["code"]).split(".")[0].zfill(6)
            exchange = "SH" if code6.startswith(("60", "68", "9")) else "SZ"
            # 外部编号必须每笔订单唯一: 银河客户端按编号唯一性去重, 同编号
            # 视为重复推送拒收(2026-11-09/11 各 25/26 笔 14:51 调仓单被拒,
            # 错误码 5200130)。原格式 {prefix}_{td}_{code} 同日同码两批(9:30
            # 建仓 + 14:51 调仓)编号相同必撞。加批次后缀(open/posi/sign)后:
            # 同批次同码重试编号不变(幂等去重安全), 跨批次编号唯一。
            # 长度 {1+len(prefix)}+1+8+1+6+1+4 ≤ 网关 atxExternalIDMaxLen=30。
            batch = str(r.get("batch_tag") or "").strip()[:4]
            order_id = f"{prefix}_{trading_day}_{code6}" + (f"_{batch}" if batch else "")
            payload.append({
                "symbol": f"{code6}.{exchange}",
                "side": r["side"],
                "volume": int(r["volume"]),
                "algo_strategy": "vwap",        # 皓兴VWAP(205); T0增强单用 "t0"(601)
                "strategy": self.spec.slug,
                "order_id": order_id,
            })
        req = _rq.Request(
            f"{self.gateway_url}/v1/orders",
            data=_json.dumps({"broker": "yinhe", "orders": payload}).encode(),
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {self.token}"},
            method="POST")
        with _rq.urlopen(req, timeout=30) as resp:
            result = _json.loads(resp.read())
        ok = bool(result.get("ok"))
        got_broker = str(result.get("broker") or "").strip()
        if ok and got_broker and got_broker != "yinhe":
            raise RuntimeError(
                f"ACCOUNT_MISMATCH: 下单被路由到 broker={got_broker!r}(应为 yinhe), "
                f"拒绝本次成交确认, 立即检查网关接线")
        if not ok:
            logger.error("[%s:yinhe] 下单失败: %s", self.spec.slug, result.get("error"))
        elif result.get("skipped"):
            logger.warning("[%s:yinhe] 部分跳过: %s",
                           self.spec.slug, result.get("skipped")[:3])
        return ok


def get_broker(spec: ProductSpec) -> BrokerAdapter:
    """适配器注册表(按产品 spec 选择)。实盘接入:
        {SLUG}_BROKER=yinhe → YinHeBrokerAdapter(银河启明 iTrade)
    """
    brokers: dict = {"virtual": VirtualBrokerAdapter, "yinhe": YinHeBrokerAdapter}
    if spec.broker not in brokers:
        raise RuntimeError(f"未知 {spec.slug.upper()}_BROKER={spec.broker!r}, "
                           f"可选: {list(brokers)}")
    return brokers[spec.broker](spec)


# ══════════════════════════════════════════════════════════════════
# 数据加载(全产品共享: 因子/收盘价与产品无关)
# ══════════════════════════════════════════════════════════════════

def _daily_factor_key(trading_day: str) -> str:
    return (f"live-factors/2026/2026{trading_day[4:6]}/{trading_day}"
            f"/daily-feature/daily.parquet")


def load_daily_factors(trading_day: str) -> pd.DataFrame:
    """加载当日正式 daily 因子(15:10 schedule 产出, OSS live-factors)。"""
    import oss2
    from quant_platform.data.oss_loader import OSSDataLoader

    oss = OSSDataLoader(base_path="2026")
    auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
    rb = oss2.Bucket(auth, os.environ["OSS_ENDPOINT"], "stock-mdl-data-result")
    df = pd.read_parquet(io.BytesIO(rb.get_object(_daily_factor_key(trading_day)).read()))
    logger.info("[index-product] 当日 daily 因子: %d 行, %d 列", len(df), len(df.columns))
    return df


def daily_factors_ready(trading_day: str) -> bool:
    """当天 daily 因子是否已上传 OSS(引擎 15:10 schedule 产出)。"""
    import oss2
    from quant_platform.data.oss_loader import OSSDataLoader

    oss = OSSDataLoader(base_path="2026")
    auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
    rb = oss2.Bucket(auth, os.environ["OSS_ENDPOINT"], "stock-mdl-data-result")
    try:
        rb.head_object(_daily_factor_key(trading_day))
        return True
    except Exception:
        return False


def resolve_recent_factor_date(trading_day: str) -> str:
    """找最近一份已上传的 daily 因子日期(当日 15:10 才产出, 盘前必回退 T-1)。

    供 9:31 实盘执行与 9:1x 预计算共用同一口径。
    """
    import oss2 as _oss2
    from quant_platform.data.oss_loader import OSSDataLoader
    from datetime import datetime as _dt, timedelta as _td

    auth = _oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
    rb = _oss2.Bucket(auth, os.environ["OSS_ENDPOINT"], "stock-mdl-data-result")
    factor_date = trading_day
    for _ in range(7):
        try:
            rb.head_object(_daily_factor_key(factor_date))
            break
        except Exception:
            d = _dt.strptime(factor_date, "%Y%m%d") - _td(days=1)
            factor_date = d.strftime("%Y%m%d")
    return factor_date


def _load_close_prices(trading_day: str) -> pd.Series:
    """当日收盘价; 15:30 daily_basic 刷新前 OSS 无当日文件 → 回退 T-1 收盘。

    折股/订单定价用 T-1 价近似(±10% 内), 次日 targets 会按新价重算 —
    只影响虚拟账本的股数取整, 不影响优化器权重(权重来自 targets 本身)。
    """
    from quant_platform.data.oss_loader import OSSDataLoader
    oss = OSSDataLoader(base_path="2026")

    def _try(date_str: str):
        if not date_str:
            return pd.Series(dtype=float)
        key = f"2026/2026{date_str[4:6]}/{date_str}/{date_str}_daily_basic_data.parquet"
        try:
            obj = oss._oss_bucket.get_object(key)
            db = pd.read_parquet(io.BytesIO(obj.read()))
            return db.set_index(db["ID_QI"].astype(str).str.zfill(6))["close"].astype(float)
        except Exception:
            return pd.Series(dtype=float)

    px = _try(trading_day)
    if not px.empty:
        return px

    # 回退: 逐日前找最多 7 天, 命中即用
    from datetime import datetime, timedelta
    d = datetime.strptime(trading_day, "%Y%m%d")
    for _ in range(7):
        d -= timedelta(days=1)
        ds = d.strftime("%Y%m%d")
        px_prev = _try(ds)
        if not px_prev.empty:
            logger.warning("[index-product] 当日(%s)收盘价未上传(15:30前), 折股用 %s 价近似",
                           trading_day, ds)
            return px_prev
    return pd.Series(dtype=float)


def _ensure_position_prices(positions: pd.DataFrame, trading_day: str) -> pd.DataFrame:
    """qiming ReportPosition dbf 没有任何价格列(只有数量/可用/代码), 网关
    last_price 带 omitempty 直接省略; 而 .so 的 extract_current_position_weights
    算当前权重需要 last_price — 非空持仓缺列时直接 AttributeError。用收盘价
    回填(T-1 近似; 权重归一化只吃相对比例, 9:26 后竞价价/实时价另行覆盖)。
    """
    if positions is None or positions.empty:
        return positions
    lp = positions["last_price"] if "last_price" in positions.columns else None
    if lp is not None and not pd.to_numeric(lp, errors="coerce").fillna(0).eq(0).all():
        return positions
    px = _load_close_prices(trading_day)
    positions = positions.copy()
    positions["last_price"] = (
        positions["code"].astype(str).str.zfill(6).map(px).fillna(0.0))
    logger.info("[yinhe] 网关持仓无最新价(qiming dbf 无价格列), "
                "收盘价回填 last_price: %d/%d 只",
                int((positions["last_price"] > 0).sum()), len(positions))
    return positions


def _resolve_order_prices(pos, trading_day: str,
                          latest_prices: Optional[dict] = None) -> dict:
    """订单定价三级优先级: 实时快照 > 持仓实时价 > 收盘价。

    盘中调仓(14:5x)与未来的 10min 交易必须用实时价折股 — T-1 收盘在
    ±10% 涨跌幅内引入同级误差, 高频路径不可接受。收盘价只是行情断流时
    的保命兜底(单据仍要生成, VWAP 执行端会用市场价)。
      1) latest_prices: 引擎传入的竞价价(9:26)/SHM 实时快照, 覆盖全部目标票
      2) 持仓 last_price: 网关行情富化的实时价(卖出/减仓单)
      3) _load_close_prices: 最近可得收盘价
    """
    price_map: dict = {}
    for k, v in _load_close_prices(trading_day).items():
        price_map[str(k).split(".")[0].zfill(6)] = float(v)
    if not pos.empty and "last_price" in pos.columns:
        live = pd.to_numeric(pos["last_price"], errors="coerce")
        for c, p in zip(pos["code"], live):
            if pd.notna(p) and float(p) > 0:
                price_map[str(c).split(".")[0].zfill(6)] = float(p)
    for k, v in (latest_prices or {}).items():
        if float(v or 0) > 0:
            price_map[str(k).split(".")[0].zfill(6)] = float(v)
    return price_map


# ══════════════════════════════════════════════════════════════════
# IndexProduct: 一个产品实例的信号与实盘链
# ══════════════════════════════════════════════════════════════════

class IndexProduct:
    """由 ProductSpec 驱动的指数增强产品(信号/建仓/调仓共用一套链)。"""

    def __init__(self, spec: ProductSpec,
                 broker: Optional[BrokerAdapter] = None):
        self.spec = spec
        self.broker = broker if broker is not None else get_broker(spec)

    # ── 成分加载 ──────────────────────────────────────────────────

    def load_composition(self, trading_day: str) -> pd.DataFrame:
        """优先 OSS composition, fallback MySQL 直查(基准=spec.benchmark_code)。"""
        from quant_platform.data.oss_loader import OSSDataLoader

        oss = OSSDataLoader(base_path="2026")
        key = f"2026/2026{trading_day[4:6]}/{trading_day}/{trading_day}_composition.parquet"
        try:
            obj = oss._oss_bucket.get_object(key)
            comp = pd.read_parquet(io.BytesIO(obj.read()))
            sub = comp[comp["INDEX_CODE"].astype(str) == self.spec.benchmark_code]
            if not sub.empty:
                sub = sub.copy()
                if "trade_date" not in sub.columns:
                    if "date" in sub.columns:
                        sub["trade_date"] = sub["date"]
                    elif "TS" in sub.columns:
                        sub["trade_date"] = (
                            pd.to_datetime(sub["TS"], errors="coerce")
                            .dt.strftime("%Y%m%d")
                        )
                    else:
                        sub["trade_date"] = trading_day
                sub["trade_date"] = (
                    pd.to_datetime(sub["trade_date"], errors="coerce")
                    .dt.strftime("%Y%m%d")
                    .fillna(trading_day)
                )
                sub["ID_QI"] = sub["ID_QI"].astype(str).str.zfill(6)
                logger.info("[%s] composition OSS 命中: %d 只成分",
                            self.spec.slug, len(sub))
                return sub
            logger.info("[%s] OSS composition 无 %s(旧数据), fallback MySQL",
                        self.spec.slug, self.spec.benchmark_code)
        except Exception as exc:
            logger.info("[%s] OSS composition 读取失败(%s), fallback MySQL",
                        self.spec.slug, exc)

        from quant_platform.data.mysql_loader import MySQLLoader
        mysql = MySQLLoader()
        mysql.connect()
        df = mysql.get_index_weight(
            [f"{self.spec.benchmark_code}.{self.spec.index_suffix}"], trading_day)
        if df.empty:
            return df
        # get_index_weight 无日期列; 补成与 OSS composition 同构(TS/trade_date),
        # 否则 inference 的 long 分支无法按日筛选、.so 缺 trade_date 列会失败。
        df = df.copy()
        td_dash = f"{trading_day[:4]}-{trading_day[4:6]}-{trading_day[6:8]}"
        df["TS"] = td_dash
        df["trade_date"] = td_dash
        logger.info("[%s] MySQL fallback composition: %d 只(trade_date=%s)",
                    self.spec.slug, len(df), td_dash)
        return df

    # ── 信号主流程 ────────────────────────────────────────────────

    def run_signal(self, trading_day: str,
                   factor_date: Optional[str] = None,
                   push: bool = True,
                   factor_df: Optional[pd.DataFrame] = None) -> Optional[pd.DataFrame]:
        """产出本产品 targets。供引擎 schedule 与手动 CLI 共用。

        factor_date: 因子所用日期。默认=trading_day(15:12 盘后信号用当日
        daily 因子); 9:30 实盘执行传 T-1(与全指 open_position 同口径:
        T-1 因子 + 当前账户现场推理, 不是读缓存)。
        factor_df: 直接传入因子(如 14:50 调仓用引擎现算的 {td}_145000.csv),
        提供时不再走 OSS 加载, factor_date 被忽略。

        返回 targets DataFrame; 失败抛异常(引擎侧 catch 并记日志,不影响其他 schedule)。
        """
        broker = self.broker
        slug = self.spec.slug

        comp = self.load_composition(trading_day)
        if comp.empty:
            raise RuntimeError(
                f"{slug}成分获取失败(基准 {self.spec.benchmark_code}, "
                "检查 composition 上传/MySQL fallback)")
        universe_codes = sorted(comp["ID_QI"].astype(str).str.zfill(6).unique())
        universe_df = pd.DataFrame({"code": universe_codes})
        logger.info("[%s] universe: %d 只(纯池)", slug, len(universe_codes))

        if factor_df is not None:
            factors = factor_df
            logger.info("[%s] 使用传入因子: %d 行, %d 列",
                        slug, len(factors), len(factors.columns))
        else:
            factors = load_daily_factors(factor_date or trading_day)
        ctx = broker.get_positions(trading_day)

        from quant_platform.inference.tree_model_inference import inference
        targets = inference(
            date_str=trading_day,
            end_time="150000",
            prev_day_factors_df=factors,
            intraday_factors_df=factors,
            daily_basic_df=None,           # 内部 load_production_daily_basic 处理
            trading_universe_df=universe_df,
            index_composition_df=comp,     # long 格式, inference 内按 benchmark 过滤
            portfolio_context=ctx,
            benchmark_code=self.spec.benchmark_code,  # 参数传递,不污染进程 env(全指仍是 000985)
        )
        if targets is None or targets.empty:
            raise RuntimeError("inference 未产出目标持仓")

        self.spec.out_dir.mkdir(parents=True, exist_ok=True)
        tgt_path = self.spec.out_dir / f"{slug}_targets_{trading_day}.csv"
        targets.to_csv(tgt_path, index=False)
        logger.info("[%s] targets %d 只 → %s", slug, len(targets), tgt_path)

        # 订单 = targets vs 持仓 的差额(方向/数量), 走 broker 通道(虚盘落盘/实盘API)。
        # push=False 供 run_open 复用推理但自行推送(资金预检/截断后再推,
        # 否则会先推一版未经预检的订单 + open 再推一版 = 双重下单)。
        orders = self._targets_to_orders(targets, ctx, trading_day)
        if push and not orders.empty:
            orders["batch_tag"] = "signal"
            if not broker.push_orders(orders, trading_day):
                raise RuntimeError(f"{slug}-signal: order push rejected")

        # 虚盘: 更新模拟持仓文件(次日 get_positions 用)
        if broker.name == "virtual":
            self._write_virtual_positions(trading_day, targets,
                                          getattr(ctx, "positions", pd.DataFrame()))
        return targets

    def run_open(self, trading_day: str,
                 targets_override: Optional[pd.DataFrame] = None,
                 latest_prices: Optional[dict] = None,
                 limit_prices: Optional[dict] = None,
                 push: bool = True) -> Optional[pd.DataFrame]:
        """9:30/9:31 实盘执行入口: 与全指 open_position 同口径 — 现场推理, 不读缓存。

        targets_override: 预计算(open_precompute)已算好的 targets 直接传入,
        跳过因子加载与推理(9:31 只剩过滤+差额+推单, 秒级); None 则现场算。
        latest_prices/limit_prices: 可选的实时价/涨跌停表(code6 → (high, low)),
        提供时在推单前剔除"未持有且已涨停"的买单(竞价价判断, 防资金冻结)。
        push=False: 9:26 预检模式 — 剔除/重分配/差额/资金预检全跑, 只不推单
        不落盘, 返回订单包供 9:30 直接推送(风险全部前移到 9:26 发现)。

        流程(对称全指):
          T-1 daily 因子 + 池/基准 → inference 现场算 targets →
          gateway 真实持仓/资金 → 真实 total_asset sizing →
          差额订单(含清仓) → 可用资金预检 → VWAP 下单。

        定价用最近可得收盘价(9:30 时当日 daily_basic 未上传 → 自动 T-1),
        VWAP 算法执行端会用市场实时价, 折股误差在 ±10% 涨跌幅内。
        """
        slug = self.spec.slug

        if targets_override is not None:
            targets = targets_override
            logger.info("[%s-open] 使用预计算 targets: %d 只(9:1x 已算, 跳过现场推理)",
                        slug, len(targets))
        else:
            # 1) 找 T-1(最近一份已上传的 daily 因子, 当日 15:10 才有)
            factor_date = resolve_recent_factor_date(trading_day)
            logger.info("[%s-open] 现场推理: 因子=%s 执行日=%s", slug, factor_date, trading_day)
            # 2) 现场算 targets(真实账户 ctx 供优化器 invested_frac/sizing)
            targets = self.run_signal(trading_day, factor_date=factor_date, push=False)
        if targets is None or targets.empty:
            raise RuntimeError(f"{slug}-open: inference 未产出 targets")

        # 3~6) 实盘差额订单 → 资金预检 → 推单(与 14:5x 调仓共用同一执行链)
        return self._push_targets_live(targets, trading_day, tag="open",
                                       latest_prices=latest_prices,
                                       limit_prices=limit_prices, push=push)

    def run_position(self, trading_day: str,
                     factor_file: Optional[str] = None,
                     wait_seconds: int = 600,
                     latest_prices: Optional[dict] = None,
                     factor_df: Optional[pd.DataFrame] = None) -> Optional[pd.DataFrame]:
        """14:5x 盘中调仓: 与全指 daily_position 同频同口径, 推实盘。

        因子来源 = 引擎 daily_position 14:50 现算的因子: 优先 factor_df 内存直传
        (引擎成员 _daily_position_factors, 不落盘; 多产品共享同一份 — 因子是
        全市场的, 各产品只是池不同); 缺失回退本地 {td}_145000_daily.csv
        (_daily 后缀独占命名 — minute 调度写 {td}_HHMMSS.csv, 2026-11-10 曾因同名
        互写的亚秒竞态让 14:51 调仓失败, 已根治)。
        (正式 daily 因子 15:10 才上传 OSS, 盘中拿不到; 这也是全指 14:50
        下单用的同一份因子)。等待文件出现且为当日产出, 超时飞书告警并放弃 —
        全指 14:50 没产出因子时本产品同步不交易(fail 一致)。
        执行与 run_open 完全同一实盘链(真实持仓/资金 sizing → 资金预检 → gateway)。
        latest_prices: 引擎 SHM 盘口最新价(code → price), 订单定价最高优先级 —
        盘中调仓必须按实时价折股, T-1 收盘只在行情断流时兜底。
        """
        from ..utils.notify import feishu_alert
        from datetime import datetime as _dt
        slug = self.spec.slug

        if factor_df is not None and not factor_df.empty:
            logger.info("[%s-position] 使用引擎内存直传因子: %d 行 %d 列"
                        "(daily_position 14:50 现算, 免落盘免等待)",
                        slug, len(factor_df), len(factor_df.columns))
            targets = self.run_signal(trading_day, factor_df=factor_df, push=False)
            if targets is None or targets.empty:
                raise RuntimeError(f"{slug}-position: inference 未产出 targets")
            return self._push_targets_live(targets, trading_day, tag="position",
                                           latest_prices=latest_prices)

        path = Path(factor_file) if factor_file else (
            Path(os.environ.get("FACTOR_OUTPUT_PATH", "/data/factors"))
            / f"{trading_day}_145000_daily.csv")
        # 新鲜度按"当日产出"判定(mtime ≥ 当日 00:00): 该文件只有 daily_position
        # 会写, 同日文件必为当天 14:50 计算, 不必卡到具体时分(跨时区/回补更稳)。
        cutoff = _dt.strptime(trading_day, "%Y%m%d").timestamp()
        deadline = time.time() + wait_seconds
        factor_df: Optional[pd.DataFrame] = None
        while time.time() < deadline:
            try:
                if path.is_file() and path.stat().st_mtime >= cutoff:
                    df = pd.read_csv(path)
                    if len(df) > 100 and any(c.startswith("F_") for c in df.columns):
                        factor_df = df
                        break
                    logger.warning("[%s-position] 因子文件未就绪(%d 行), 继续等待",
                                   slug, len(df))
            except Exception:
                pass  # 与 daily_position 写入并发读到半文件, 下一轮重试
            time.sleep(min(5, max(0.2, deadline - time.time())))
        if factor_df is None:
            msg = f"{trading_day}: 未等到 14:50 因子文件({path}), {slug} 调仓放弃"
            logger.error("[%s-position] %s", slug, msg)
            feishu_alert(f"{slug}-14:50因子超时", msg)
            raise RuntimeError(msg)
        logger.info("[%s-position] 使用盘中现算因子: %s (%d 行)", slug, path, len(factor_df))

        targets = self.run_signal(trading_day, factor_df=factor_df, push=False)
        if targets is None or targets.empty:
            raise RuntimeError(f"{slug}-position: inference 未产出 targets")
        return self._push_targets_live(targets, trading_day, tag="position",
                                       latest_prices=latest_prices)

    # ── 实盘执行共用链 ────────────────────────────────────────────

    def _push_targets_live(self, targets: pd.DataFrame,
                           trading_day: str, tag: str,
                           latest_prices: Optional[dict] = None,
                           limit_prices: Optional[dict] = None,
                           push: bool = True) -> pd.DataFrame:
        """实盘执行共用链(9:30 open 与 14:5x 调仓同一份代码): 差额订单 → 资金预检 → 推单。

        单一入口: 两处触发时序不同, 但预检/截断/落盘规则必须始终一致,
        分开维护会在实盘上漂移出两套行为。
        latest_prices/limit_prices 提供时, 先剔除"未持有且已涨停"的买单并
        把释放权重按比例重分配 —
        涨停买不进, VWAP 挂到过期只会冻结资金; 持仓内的票不剔(卖出/加仓
        不受一字板影响, 由资金预检与算法端兜底)。
        push=False: 预检模式 — 全流程跑到资金预检为止, 不推单不落盘,
        返回订单包(9:26 预建, 9:30 直接推)。
        """
        from ..utils.notify import feishu_alert
        broker = self.broker
        slug = self.spec.slug

        # 真实账户(与 run_signal 内部同一 ctx, 重取一次拿最新)
        ctx = broker.get_positions(trading_day)
        acct = getattr(ctx, "account", None)
        total_asset = (float(acct["total_asset"].iloc[0])
                       if acct is not None and len(acct) else self.spec.virtual_capital)
        avail = (float(acct["available_cash"].iloc[0])
                 if acct is not None and len(acct) else self.spec.virtual_capital)
        logger.info("[%s-%s] 账户: 总资产 %.0f, 可用 %.0f, 持仓 %d 只",
                    slug, tag, total_asset, avail,
                    len(getattr(ctx, "positions", pd.DataFrame())))

        # 未持有 + 已涨停(实时价 ≥ 涨停价)的买单剔除
        if latest_prices and limit_prices and targets is not None and not targets.empty:
            pos = getattr(ctx, "positions", pd.DataFrame())
            held = set()
            if not pos.empty and "code" in pos.columns:
                held = {str(c).split(".")[0].zfill(6) for c in pos["code"]}
            code_col = "_code6" if "_code6" in targets.columns else "code"
            drop_codes: list = []
            keep_rows: list = []
            for _, r in targets.iterrows():
                code6 = str(r[code_col]).split(".")[0].zfill(6)
                lim = limit_prices.get(code6)
                px = float(latest_prices.get(code6, 0) or 0)
                if (code6 not in held and lim is not None and px > 0
                        and float(lim[0]) > 0 and px >= float(lim[0])):
                    drop_codes.append(code6)
                    continue
                keep_rows.append(r)
            if drop_codes:
                # 释放权重按比例重分配给剩余票(保持原权重和, 最大资金利用率)
                pre_sum = float(pd.to_numeric(targets["position"], errors="coerce").fillna(0).sum())
                targets = pd.DataFrame(keep_rows).reset_index(drop=True)
                post_sum = float(pd.to_numeric(targets["position"], errors="coerce").fillna(0).sum())
                if post_sum > 0:
                    targets["position"] = (pd.to_numeric(targets["position"], errors="coerce").fillna(0)
                                           * (pre_sum / post_sum))
                logger.warning("[%s-%s] 剔除未持有涨停买单 %d 只: %s; "
                               "释放权重 %.2f%% 已按比例重分配给剩余票",
                               slug, tag, len(drop_codes), sorted(set(drop_codes))[:10],
                               (pre_sum - post_sum) * 100)

        # 差额订单(真实资金 sizing + 清仓; 定价: 竞价/实时快照 > 持仓实时价 > 收盘)
        orders = self._targets_to_orders(targets, ctx, trading_day,
                                         capital=total_asset,
                                         latest_prices=latest_prices)
        if orders.empty:
            logger.info("[%s-%s] 无差额订单(已到位)", slug, tag)
            return orders

        # 资金预检: 只告警, 不截断 — 全部订单交给算法端(VWAP 在窗口内均衡
        # 买卖, 卖出回笼自动供给买单), 客户端砍单反而造成目标权重缺口
        # (2026-11-06 14:51 实例: 预算 27 万截掉 28 万买单, 资金利用率受损)。
        buys = orders[orders["side"] == "buy"]
        sells = orders[orders["side"] == "sell"]
        buy_amt = float((buys["volume"] * buys["price"]).sum()) if len(buys) else 0.0
        sell_amt = float((sells["volume"] * sells["price"]).sum()) if len(sells) else 0.0
        budget = avail + sell_amt * 0.9
        if buy_amt > budget:
            feishu_alert(f"{slug}-资金预检超额(全推,算法端均衡)", (
                f"{trading_day}: 买单 {buy_amt/1e4:.0f}万 > 静态预算 {budget/1e4:.0f}万"
                f"(可用 {avail/1e4:.0f} + 卖出×0.9 {sell_amt*0.9/1e4:.0f}万), "
                f"超 {(buy_amt-budget)/1e4:.0f}万。全额推送, 由 VWAP 窗口内买卖均衡消化。"))
            logger.warning("[%s-%s] 买单超静态预算 %.0f万 → 不截断全推(算法端均衡)",
                           slug, tag, (buy_amt - budget) / 1e4)

        # 下单(虚盘落盘 / 实盘走 gateway → 算法母单);
        # push=False 预检模式到此为止, 订单包直接返回
        orders["batch_tag"] = tag  # 外部编号按批次区分(见 push_orders 注释)
        if not push:
            logger.info("[%s-%s] 预检完成(未推单): %d 笔订单就绪, 9:30 直接推",
                        slug, tag, len(orders))
            return orders
        if not broker.push_orders(orders, trading_day):
            raise RuntimeError(f"{slug}-{tag}: order push rejected")
        logger.info("[%s-%s] 已推 %d 笔(买 %d/卖 %d, 买额 %.0f万)",
                    slug, tag, len(orders), len(buys), len(sells), buy_amt / 1e4)
        od_path = self.spec.out_dir / f"{slug}_{tag}_orders_{trading_day}.csv"
        orders.to_csv(od_path, index=False)
        return orders

    def _targets_to_orders(self, targets: pd.DataFrame, ctx, trading_day: str,
                           capital: Optional[float] = None,
                           latest_prices: Optional[dict] = None) -> pd.DataFrame:
        """targets → 订单: 与全指同一转换核 interface.positions_to_orders。

        外挂产品都是真实产品, 不维护独立实现 — 两套"targets→订单"会在实盘上
        漂移出两套行为(2026-11-05 两处实锤: 银河持仓缺价崩溃 + 折股用 T-1
        收盘)。这里只做接线: 把三级价格(SHM盘口/竞价 > 持仓实时 > 收盘兜底)
        合并进 ctx.meta['latest_prices'], 转换逻辑全部复用全指核(差额模式、
        available_qty 清仓、科创板手数、涨跌停过滤)。
        """
        from .interface import positions_to_orders

        pos = getattr(ctx, "positions", pd.DataFrame())
        ctx.meta = dict(getattr(ctx, "meta", {}) or {})
        ctx.meta["latest_prices"] = _resolve_order_prices(pos, trading_day, latest_prices)

        tgt = targets if "code" in targets.columns \
            else targets.rename(columns={"_code6": "code"})
        diagnostics: dict = {}
        return positions_to_orders(
            tgt[["code", "position"]],
            ctx,
            None,
            price_type="latest",
            strategy=self.spec.slug,
            note=f"{self.spec.slug}_{trading_day}",
            total_capital_override=capital,
            delta_mode="delta",
            diagnostics=diagnostics,
        )

    def _write_virtual_positions(self, trading_day: str, targets: pd.DataFrame,
                                 prev_positions: pd.DataFrame) -> None:
        """按 targets 写模拟持仓; 无价格的遗留持仓原样保留(与订单一致)。

        保留条件: 旧持仓不在新目标 且 无收盘价(清仓单未生成) → 行原样搬运,
        避免出现"没有卖出记录但持仓消失"。
        """
        px = _load_close_prices(trading_day)
        rows = []
        target_codes = set()
        for _, r in targets.iterrows():
            code6 = str(r.get("_code6") or r.get("code")).split(".")[0].zfill(6)
            target_codes.add(code6)
            w = float(r["position"])
            price = float(px.get(code6, 0.0))
            qty = (int(w * self.spec.virtual_capital / price / 100) * 100
                   if price > 0 else 0)
            rows.append({"code": code6, "weight": w, "last_price": price, "qty": qty})
        if not prev_positions.empty and "code" in prev_positions.columns:
            for _, r in prev_positions.iterrows():
                code6 = str(r["code"]).split(".")[0].zfill(6)
                if code6 in target_codes:
                    continue
                price = float(px.get(code6, 0.0))
                if price <= 0 and float(r.get("qty", 0) or 0) >= 100:
                    rows.append({"code": code6, "weight": 0.0,
                                 "last_price": float(r.get("last_price", 0) or 0),
                                 "qty": int(float(r.get("qty", 0) or 0))})
        sim = pd.DataFrame(rows)
        path = self.spec.out_dir / f"{self.spec.slug}_positions_{trading_day}.csv"
        sim.to_csv(path, index=False)
        used = float((sim["qty"] * sim["last_price"]).sum()) if len(sim) else 0.0
        logger.info("[%s] 虚拟持仓 → %s (建仓 %.0f万 / %.0f万)",
                    self.spec.slug, path, used / 1e4, self.spec.virtual_capital / 1e4)
