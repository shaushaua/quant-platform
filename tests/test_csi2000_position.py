# -*- coding: utf-8 -*-
"""csi2000_position(14:50 盘中调仓)核心链路测试。

Mock 掉 OSS / inference / 收盘价 / 飞书, 只验证编排逻辑:
  1. 因子来自本地 {td}_145000.csv(不调 OSS load_daily_factors), 现场推理
     后恰好一次 push_orders(不双重推送)
  2. 资金预检: 买额超预算 → 按金额降序截断买单
  3. 因子文件未出现 → 超时告警放弃(全指 fail 则 2000 同步 fail)
  4. run_csi2000_open 抽出共用执行链后行为不变(同一实盘链推单/落盘)
"""
from __future__ import annotations

import os
import sys
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# ── Linux .so / 云依赖 stub(与 tests/test_risk_validation.py 同一套) ──
# calc_predict_tree_model.so 是 Linux 二进制, macOS 无法 dlopen;
# oss2 在单测里禁网。先种进 sys.modules 再 import 被测模块。
for _k in ("OSS_ACCESS_KEY_ID", "OSS_ACCESS_KEY_SECRET"):
    os.environ.setdefault(_k, "test-stub")
sys.modules["oss2"] = types.ModuleType("oss2")
_stub_oss2 = sys.modules["oss2"]


class _StubAuth:
    def __init__(self, *a, **k):
        pass


class _StubObject:
    def __init__(self, key):
        self.key = key

    def read(self):
        raise AssertionError("network disabled in tests")


class _StubBucket:
    def __init__(self, *a, **k):
        pass

    def get_object(self, key):
        return _StubObject(key)

    def head_object(self, key):
        raise AssertionError("network disabled in tests")


_stub_oss2.Auth = _StubAuth
_stub_oss2.Bucket = _StubBucket

if not (Path(__file__).resolve().parent / "turnover_budget.py").exists():
    _budget = types.ModuleType("turnover_budget")
    _budget.dynamic_optimizer_max_turnover = lambda *a, **k: 0.35
    sys.modules["turnover_budget"] = _budget

_calc = types.ModuleType("calc_predict_tree_model")
_calc.POSITION_COLUMNS = ["code", "position"]
for _name in ["build_optimizer_exposure_frame", "extract_current_position_weights",
              "normalize_daily_feature_czhou1_keys", "normalize_date_column",
              "normalize_universe_codes", "predict_tree_model", "resolve_signal_date"]:
    setattr(_calc, _name, lambda *a, **k: None)
_calc.normalize_benchmark_weights = lambda w: None
sys.modules["calc_predict_tree_model"] = _calc

from quant_platform.inference import csi2000_product as cp  # noqa: E402
from quant_platform.inference import tree_model_inference  # noqa: E402,F401  (patch 目标需先可寻址)
from quant_platform.utils import notify as _notify  # noqa: E402,F401  (同上)


class _Ctx:
    def __init__(self, account: pd.DataFrame, positions: pd.DataFrame):
        self.account = account
        self.positions = positions


class _CountingBroker:
    """记录 push 次数的实盘 broker 替身(name 非 virtual → 跳过虚盘写持仓)。"""

    name = "yinhe"

    def __init__(self, ctx: _Ctx):
        self.ctx = ctx
        self.pushed: list[pd.DataFrame] = []

    def get_positions(self, trading_day: str) -> _Ctx:
        return self.ctx

    def push_orders(self, orders: pd.DataFrame, trading_day: str) -> bool:
        self.pushed.append(orders.copy())
        return True


def _factor_file(tmp: Path, td: str, rows: int = 150) -> Path:
    df = pd.DataFrame({
        "code": [f"{600000 + i}" for i in range(rows)],
        "F_TEST_150000": [float(i) for i in range(rows)],
    })
    path = tmp / f"{td}_145000.csv"
    df.to_csv(path, index=False)
    return path


def _account(total: float, avail: float) -> pd.DataFrame:
    return pd.DataFrame({"total_asset": [total], "available_cash": [avail]})


def _positions(rows: dict) -> pd.DataFrame:
    return pd.DataFrame({"code": list(rows), "qty": list(rows.values())})


@mock.patch("quant_platform.utils.notify.feishu_alert")
@mock.patch("quant_platform.inference.tree_model_inference.inference")
@mock.patch("quant_platform.inference.index_product.load_daily_factors")
@mock.patch("quant_platform.inference.index_product.IndexProduct.load_composition")
@mock.patch("quant_platform.inference.index_product._load_close_prices")
class TestCsi2000Position(unittest.TestCase):

    def setUp(self):
        import tempfile
        self.tmp = Path(tempfile.mkdtemp())
        self.td = datetime.now().strftime("%Y%m%d")
        # 引擎侧环境变量(仅构造 OSS 对象所需, 网络访问全部被 mock)
        self._env = mock.patch.dict(os.environ, {
            "OSS_ACCESS_KEY_ID": "test", "OSS_ACCESS_KEY_SECRET": "test",
            "OSS_ENDPOINT": "oss-test", "CSI2000_BROKER": "yinhe",
        })
        self._env.start()
        self.addCleanup(self._env.stop)
        self._outdir = mock.patch.object(cp, "OUT_DIR", self.tmp)
        self._outdir.start()
        self.addCleanup(self._outdir.stop)

    def test_position_pushes_once_with_local_factor(self, m_px, m_comp, m_load, m_inf, m_feishu):
        m_px.return_value = {"000001": 10.0, "000002": 20.0,
                             "300003": 5.0, "600519": 100.0}
        m_comp.return_value = pd.DataFrame({"ID_QI": ["000001", "000002", "300003"]})
        targets = pd.DataFrame({
            "code": ["000001.XSHE", "000002.XSHE", "300003.XSHE"],
            "position": [0.10, 0.20, 0.05],
        })
        m_inf.return_value = targets

        fpath = _factor_file(self.tmp, self.td)
        broker = _CountingBroker(_Ctx(
            _account(10_000_000, 1_000_000),
            _positions({"000001": 50_000, "000002": 130_000, "600519": 2_000}),
        ))

        orders = cp.run_csi2000_position(self.td, broker=broker,
                                         factor_file=str(fpath), wait_seconds=5)

        # 推送恰好一次
        self.assertEqual(len(broker.pushed), 1)
        got = {(r.code, r.side, int(r.volume)) for r in broker.pushed[0].itertuples()}
        self.assertEqual(got, {
            ("000001", "buy", 50_000),
            ("300003", "buy", 100_000),
            ("000002", "sell", 30_000),
            ("600519", "sell", 2_000),
        })
        # 推的是同一份订单
        pd.testing.assert_frame_equal(orders, broker.pushed[0])
        # 因子来自本地文件: OSS 加载未被调用, 文件内容原样传给 inference
        m_load.assert_not_called()
        _, kwargs = m_inf.call_args
        self.assertEqual(len(kwargs["prev_day_factors_df"]), 150)
        self.assertEqual(kwargs["benchmark_code"], "932000")
        # 订单落盘
        self.assertTrue((self.tmp / f"csi2000_position_orders_{self.td}.csv").is_file())
        # 资金充足 → 无截断告警
        m_feishu.assert_not_called()

    def test_position_budget_short_pushes_all(self, m_px, m_comp, m_load, m_inf, m_feishu):
        """买额超静态预算 → 资金护栏等比缩量到 (现金+卖回款)×0.95。

        2026-12-25 实盘 51.5万 缺口根治(未资金支持的母单只会饿到收盘撤单),
        反转 2026-11-06 '不截断全推' 语义; 缩量明细进日志, 预检告警不再触发。"""
        m_px.return_value = {"000001": 10.0, "000002": 20.0}
        m_comp.return_value = pd.DataFrame({"ID_QI": ["000001", "000002"]})
        m_inf.return_value = pd.DataFrame({
            "code": ["000001.XSHE", "000002.XSHE"],
            "position": [0.50, 0.30],   # 买额 500万 + 300万, 预算 400万×0.95
        })

        fpath = _factor_file(self.tmp, self.td)
        broker = _CountingBroker(_Ctx(_account(10_000_000, 4_000_000),
                                      _positions({})))

        cp.run_csi2000_position(self.td, broker=broker,
                                factor_file=str(fpath), wait_seconds=5)

        self.assertEqual(len(broker.pushed), 1)
        orders = broker.pushed[0]
        buys = orders[orders["side"] == "buy"]
        # 两笔买单都在, 但总买额等比缩进预算
        self.assertEqual(len(buys), 2)
        total_buy = float((buys["volume"] * buys["price"]).sum())
        self.assertLessEqual(total_buy, 4_000_000 * 0.95 + 1e-6)
        self.assertGreater(total_buy, 0)
        m_feishu.assert_not_called()    # 预检超额不再发生(护栏上游已截)

    def test_position_aborts_when_factor_missing(self, m_px, m_comp, m_load, m_inf, m_feishu):
        missing = self.tmp / f"{self.td}_145000.csv"
        broker = _CountingBroker(_Ctx(_account(10_000_000, 1_000_000), _positions({})))

        with self.assertRaises(RuntimeError):
            cp.run_csi2000_position(self.td, broker=broker,
                                    factor_file=str(missing), wait_seconds=1)

        self.assertEqual(len(broker.pushed), 0)      # 未推任何单
        m_inf.assert_not_called()                     # 未做推理
        m_feishu.assert_called_once()                 # 超时告警发出

    def test_open_refactor_unchanged(self, m_px, m_comp, m_load, m_inf, m_feishu):
        """run_csi2000_open 抽出 _push_targets_live 后: T-1 因子 → 推一次 → 落盘 open 订单。"""
        m_px.return_value = {"000001": 10.0}
        m_comp.return_value = pd.DataFrame({"ID_QI": ["000001"]})
        m_inf.return_value = pd.DataFrame({"code": ["000001.XSHE"], "position": [0.10]})
        m_load.return_value = pd.DataFrame({"code": ["000001"], "F_TEST_150000": [1.0]})

        broker = _CountingBroker(_Ctx(_account(10_000_000, 1_000_000), _positions({})))

        # OSS T-1 探测: stub 桶 head_object 必抛 → factor_date 回退 7 天
        orders = cp.run_csi2000_open(self.td, broker=broker)

        self.assertEqual(len(broker.pushed), 1)
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders.iloc[0]["code"], "000001")
        self.assertEqual(orders.iloc[0]["side"], "buy")
        # T-1 因子确实经 load_daily_factors 加载(带回退后的日期)
        m_load.assert_called_once()
        self.assertTrue((self.tmp / f"csi2000_open_orders_{self.td}.csv").is_file())

    def test_open_override_skips_inference_and_drops_limitup(self, m_px, m_comp, m_load, m_inf, m_feishu):
        """预计算 targets 直传: 跳过现场推理; 未持有已涨停的买单被剔除。"""
        m_px.return_value = {"000001": 10.0, "000002": 9.5}
        override = pd.DataFrame({
            "code": ["000001.XSHE", "000002.XSHE"],
            "position": [0.50, 0.10],   # 000001 实时价 10.0 ≥ 涨停 10.0 → 剔除
        })
        broker = _CountingBroker(_Ctx(_account(10_000_000, 10_000_000), _positions({})))

        orders = cp.run_csi2000_open(
            self.td, broker=broker, targets_override=override,
            latest_prices={"000001": 10.0, "000002": 9.5},
            limit_prices={"000001": (10.0, 9.0), "000002": (10.5, 9.5)})

        m_inf.assert_not_called()       # 预计算已算, 未做现场推理
        m_load.assert_not_called()      # 未加载 OSS 因子
        self.assertEqual(len(broker.pushed), 1)
        got = {(r.code, r.side, int(r.volume)) for r in broker.pushed[0].itertuples()}
        # 000001(0.50权重)被剔 → 释放权重重分配: 000002 权重 0.10 → 0.60
        # want = int(0.6*1e7/9.5/100)*100 = 631500 股
        self.assertEqual(got, {("000002", "buy", 631_500)})
        # 预检模式(push=False): 全流程跑但不推单, 返回订单包
        pre = cp.run_csi2000_open(
            self.td, broker=broker, targets_override=override,
            latest_prices={"000001": 10.0, "000002": 9.5},
            limit_prices={"000001": (10.0, 9.0), "000002": (10.5, 9.5)},
            push=False)
        self.assertEqual(len(broker.pushed), 1)   # 没有新增推送
        self.assertEqual(len(pre), 1)             # 订单包就绪

    def test_resolve_factor_date_falls_back(self, *mocks):
        """OSS 全部 404 时回退 7 天(stub 桶 head 必抛)。"""
        from datetime import datetime as dt, timedelta
        fd = cp.resolve_recent_factor_date(self.td)
        expect = (dt.strptime(self.td, "%Y%m%d") - timedelta(days=7)).strftime("%Y%m%d")
        self.assertEqual(fd, expect)

    def test_schedule_registered(self, *mocks):
        """COMPUTE_SCHEDULES 含 csi2000_position 时按 14:50/15:00 注册。"""
        from quant_platform.live_engine.schedule import build_schedules_from_env
        with mock.patch.dict(os.environ, {
            "COMPUTE_SCHEDULES": "minute,csi2000_signal,csi2000_open,csi2000_position",
            "CSI2000_POSITION_TRIGGER_TIME": "14:50",
            "CSI2000_POSITION_DEADLINE": "15:00",
        }):
            scheds = [s for s in build_schedules_from_env()
                      if s.name == "csi2000_position"]
        self.assertEqual(len(scheds), 1)
        s = scheds[0]
        self.assertEqual(s.trigger_times, [(14, 50)])
        self.assertEqual(s.trigger_deadline, (15, 0))
        self.assertFalse(s.run_inference)


@mock.patch("quant_platform.utils.notify.feishu_alert")
@mock.patch("quant_platform.inference.tree_model_inference.inference")
@mock.patch("quant_platform.inference.index_product.load_daily_factors")
@mock.patch("quant_platform.inference.index_product.IndexProduct.load_composition")
@mock.patch("quant_platform.inference.index_product._load_close_prices")
class TestMultiProduct(unittest.TestCase):
    """泛化框架: csi1000(新基准/新目录)注册即用 + 双产品状态隔离。"""

    def setUp(self):
        import tempfile
        self.tmp = Path(tempfile.mkdtemp())
        self.td = datetime.now().strftime("%Y%m%d")
        self._env = mock.patch.dict(os.environ, {
            "OSS_ACCESS_KEY_ID": "test", "OSS_ACCESS_KEY_SECRET": "test",
            "OSS_ENDPOINT": "oss-test",
        })
        self._env.start()
        self.addCleanup(self._env.stop)

    def _spec(self, slug: str, benchmark: str):
        from quant_platform.inference.product_registry import ProductSpec
        return ProductSpec(slug=slug, benchmark_code=benchmark,
                           index_suffix="XSHG", broker="virtual",
                           out_dir=self.tmp / slug,
                           virtual_capital=10_000_000.0)

    def test_csi1000_position_chain(self, m_px, m_comp, m_load, m_inf, m_feishu):
        """csi1000(000852) 走同一条 position 链: 基准参数/文件前缀/飞书前缀正确。"""
        m_px.return_value = {"000001": 10.0, "000002": 20.0}
        m_comp.return_value = pd.DataFrame({"ID_QI": ["000001", "000002"]})
        m_inf.return_value = pd.DataFrame({
            "code": ["000001.XSHE", "000002.XSHE"], "position": [0.60, 0.40]})

        from quant_platform.inference.index_product import IndexProduct
        prod = IndexProduct(self._spec("csi1000", "000852"))
        fpath = _factor_file(self.tmp, self.td)
        orders = prod.run_position(self.td, factor_file=str(fpath), wait_seconds=5)

        self.assertTrue(len(orders) > 0)
        _, kwargs = m_inf.call_args
        self.assertEqual(kwargs["benchmark_code"], "000852")          # 新基准生效
        # 虚盘落盘文件用 csi1000 前缀(不与 csi2000 串)
        self.assertTrue((self.tmp / "csi1000" / f"csi1000_position_orders_{self.td}.csv").is_file())
        self.assertTrue((self.tmp / "csi1000" / f"csi1000_targets_{self.td}.csv").is_file())
        self.assertTrue((self.tmp / "csi1000" / f"csi1000_positions_{self.td}.csv").is_file())

    def test_dual_virtual_products_isolated(self, m_px, m_comp, m_load, m_inf, m_feishu):
        """两个 virtual 产品各自 OUT_DIR: 持仓文件互不串读(次日 get_positions 各读各的)。"""
        from quant_platform.inference.index_product import IndexProduct
        m_px.return_value = {"000001": 10.0}
        m_comp.side_effect = [
            pd.DataFrame({"ID_QI": ["000001"]}),
            pd.DataFrame({"ID_QI": ["000001"]}),
        ]
        m_inf.return_value = pd.DataFrame({"code": ["000001.XSHE"], "position": [1.0]})

        # csi2000 目录预置一份"昨日"持仓; csi1000 目录没有 —
        # 次日 _latest_holdings 各读各的前缀: 2000 读到, 1000 空仓起步
        d2 = self.tmp / "csi2000"; d2.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"code": ["000001"], "weight": [1.0],
                      "last_price": [10.0], "qty": [900_000]}
                     ).to_csv(d2 / "csi2000_positions_20260101.csv", index=False)

        fpath = _factor_file(self.tmp, self.td)
        p2k = IndexProduct(self._spec("csi2000", "932000"))
        p1k = IndexProduct(self._spec("csi1000", "000852"))
        p2k.run_position(self.td, factor_file=str(fpath), wait_seconds=5)
        p1k.run_position(self.td, factor_file=str(fpath), wait_seconds=5)

        # 当日各自写了持仓文件(文件名前缀区分)
        self.assertTrue((d2 / f"csi2000_positions_{self.td}.csv").is_file())
        self.assertTrue((self.tmp / "csi1000" / f"csi1000_positions_{self.td}.csv").is_file())
        # 隔离: 1000 的 holdings 只看 csi1000_positions_*(不含 2000 的昨日文件)
        h1 = p1k.broker._latest_holdings(self.td)
        self.assertTrue(h1.empty)

    def test_registry_env_and_prefix_conflict(self, *mocks):
        """INDEX_PRODUCTS 注册 + 编号前缀跨产品冲突拒绝。"""
        from quant_platform.inference.product_registry import (
            load_products_from_env, parse_schedule_slug)
        with mock.patch.dict(os.environ, {
            "INDEX_PRODUCTS": "csi2000,csi1000",
            "CSI1000_BENCHMARK": "000852",
            "CSI2000_BROKER": "virtual",
            "ORDER_GATEWAY_URL": "http://gw",
        }):
            products = load_products_from_env()
        self.assertEqual(set(products), {"csi2000", "csi1000"})
        self.assertEqual(products["csi1000"].benchmark_code, "000852")
        self.assertEqual(products["csi2000"].benchmark_code, "932000")
        self.assertEqual(products["csi2000"].order_prefix, "csi2k")   # 历史前缀不变
        self.assertEqual(products["csi1000"].order_prefix, "csi10")
        self.assertEqual(products["csi1000"].index_suffix, "XSHG")
        self.assertEqual(products["csi2000"].index_suffix, "ZICN")
        # 调度名解析
        with mock.patch.dict(os.environ, {"INDEX_PRODUCTS": "csi2000,csi1000",
                                          "CSI1000_BENCHMARK": "000852"}):
            self.assertEqual(parse_schedule_slug("csi1000_position", products), ("csi1000", "position"))
            self.assertEqual(parse_schedule_slug("csi2000_open", products), ("csi2000", "open"))
            self.assertIsNone(parse_schedule_slug("daily_position", products))  # 内建名不被劫持
        # 前缀冲突: 两个产品配同一个前缀 → 拒绝
        with mock.patch.dict(os.environ, {
            "INDEX_PRODUCTS": "csi2000,csi1000",
            "CSI1000_BENCHMARK": "000852",
            "CSI1000_ORDER_ID_PREFIX": "csi2k",
        }):
            with self.assertRaises(RuntimeError):
                load_products_from_env()

    def test_reserved_slug_rejected(self, *mocks):
        from quant_platform.inference.product_registry import load_products_from_env
        with mock.patch.dict(os.environ, {"INDEX_PRODUCTS": "daily"}):
            with self.assertRaises(RuntimeError):
                load_products_from_env()


if __name__ == "__main__":
    unittest.main()
