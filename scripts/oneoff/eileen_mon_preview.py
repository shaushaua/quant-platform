# -*- coding: utf-8 -*-
"""周一开盘档彩排: 真推理出仓位 + 竞价复核去涨停(模拟 9:27 步)。

与实盘差异(周日无行情, 全部用 T-1=12-25 收盘价近似):
  - 09:15 档定价: 实盘用盘前实时价 → 彩排用 12-25 收盘价
  - 09:27 去涨停: 实盘用竞价价 vs 当日涨跌停 → 彩排用 12-25 收盘价 vs 12-25 涨跌停
持仓/资金经代理网关读真实账户。产出 = 周一开盘档将推的仓位与订单。"""
import json
import os
import time
from pathlib import Path

os.environ.setdefault("EILEEN_LIVE_PUSH", "0")
os.environ.setdefault("EILEEN_SHADOW_DRY_RUN", "1")
os.environ.setdefault("EILEEN_SHADOW_REAL_HOLDINGS", "1")
os.environ.setdefault("EILEEN_SHADOW_WORK_DIR", "/tmp/preview")
os.environ.setdefault("FACTOR_OSS_UPLOAD_ENABLED", "false")
os.environ.setdefault("CSI2000_ACCOUNT_ID", "201500101750")

import oss2  # noqa: E402
import pandas as pd  # noqa: E402

from quant_platform.inference import eileen_shadow as es  # noqa: E402
from quant_platform.inference.examples import eileen_session as esess  # noqa: E402

es._alert = lambda *a, **k: print("[feishu-mute]", *a)

# ── 周一仿真: 会话时钟平移 +30h(1天+6小时) ──
# 会话日按北京时间"今天"定, 周日无法出仓位(非交易日进日历切片 → 包风险模块
# "risk coverage" 必挂)。平移后 会话日=周一20261228 且时钟落在 09:1x ——
# 日历/数据/预热状态与周一 09:15 完全一致, 跑的就是周一开盘档本身。
# 冻结在周一 09:20(预热完成后的真实时点): shift = 目标时刻 - 真实现在
_TARGET = pd.Timestamp(os.environ.get("EILEEN_SESSION_FREEZE", "2026-12-28 09:20:00"),
                       tz="Asia/Shanghai")
_SHIFT = _TARGET - pd.Timestamp.now(tz=esess.TZ)
esess.DailyEileen._now = lambda self: pd.Timestamp.now(tz=esess.TZ) + _SHIFT
print(f"[preview] 会话时钟冻结在 {_TARGET}")

# 二分开关: EILEEN_T1_OVERRIDE=YYYYMMDD → T-1 帧用指定日数据(定位 risk coverage 触发层)
if os.environ.get("EILEEN_T1_OVERRIDE"):
    _ov = os.environ["EILEEN_T1_OVERRIDE"]
    _orig_pf = esess.prior_frames

    _sub = os.environ.get("EILEEN_T1_SUBSTITUTE", "20261224")

    def _pf(source, day):
        out = _orig_pf(source, day)
        if os.environ.get("EILEEN_T1_OVERRIDE") and day == _ov:
            # 保留 12-25 自身 V1(历史完整性), V2 内容换成 12-24 已知正常数据
            # (TS 平移 +1 天对齐 12-25 的分钟轴), 测 score 是否挑 12-25 批的 V2
            src24 = _orig_pf(source, _sub)
            v2 = src_frames_fix(src24["v2"], day)
            out = dict(out)
            out["v2"] = v2
            print(f"[preview] T-1: V1 保留 {day} 原数据, V2 内容 ← {_sub}(TS+1天)")
        return out

    def src_frames_fix(v2, day):
        v2 = v2.copy()
        ts = pd.to_datetime(v2["TS"])
        v2["TS"] = ts + pd.Timedelta(days=1)
        return v2

    esess.prior_frames = _pf

OUT = Path("/tmp/preview-out")
OUT.mkdir(parents=True, exist_ok=True)


class Eng:
    output_path = "/tmp/preview-factors"
    # T-1 涨跌停表顶 T-0(周日无当日表; 生产周一由 MySQL 开盘加载当日表)
    _daily_limit_prices = es._fallback_limits("20261225")

    def __init__(self, px, td="20261228"):
        self._px = px
        self.trading_day = td   # 仅占位; 档位日以 svc.status 为准, 调用均显式传 td

    def _snapshot_latest_prices(self):
        return dict(self._px)


# ── px: T-1(12-25) daily_basic 收盘价(全市场 ~5000 只) ──────────────
auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
bucket = oss2.Bucket(auth, os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", ""),
                     os.environ.get("OSS_DATA_BUCKET", "quant-mdl-data"))
key = "2026/202612/20261225/20261225_daily_basic_data.parquet"
import io  # noqa: E402

import pyarrow.parquet as pq  # noqa: E402

db = pq.read_table(io.BytesIO(bucket.get_object(key).read())).to_pandas()
code_col = "ID_QI" if "ID_QI" in db.columns else "code"
close_col = next(c for c in ("close", "CLOSE", "pre_close") if c in db.columns)
px_all = {str(c).split(".")[0].zfill(6): float(v)
          for c, v in zip(db[code_col], db[close_col]) if v and float(v) > 0}
print(f"[preview] px 来源 {key.split('/')[-1]}: {len(px_all)} 只")

# ── 会话预热(真批数据) ───────────────────────────────────────────────
svc, windows = es._ensure_service(Eng(px_all))
t0 = time.time()
while svc.status[1] != "ready":
    if time.time() - t0 > 1500:
        raise SystemExit(f"会话未就绪: {svc.status}")
    time.sleep(15)
# 会话档位日按北京时间定(周日=20261227), 与 TZ 无关; T-1 数据同一天
TD = svc.status[0]
print(f"[preview] 会话就绪 {svc.status} (等了 {time.time()-t0:.0f}s), 档位日={TD}")

# ── 真实持仓 → 上下文 → 093000 档推理 ────────────────────────────────
accts = {}
es._init_real_accounts(Eng(px_all), TD, "093000", accts)
uni = es._universe(TD, Eng(px_all))
assert uni is not None and not uni.empty, "股票池为空"
px = pd.Series({c: px_all[c] for c in set(uni["code"].astype(str)) if c in px_all})
need = {str(c) for c in accts["000985"].vol.index} | {str(c) for c in accts["932000"].vol.index}
miss = sorted(c for c in need if c not in px.index)
if miss:
    px = pd.concat([px, pd.Series({c: float("nan") for c in miss})])
frozen = {c for c in accts["000985"].vol.index if c not in px_all} | \
         {c for c in accts["932000"].vol.index if c not in px_all}
# 按规则现算 12-28 限价表(生产周一由 MySQL 提供当日表): 主板 ±10%, 科创/创业 ±20%
limits = {}
for c, base in px_all.items():
    ratio = 1.2 if c.startswith(("688", "689", "30")) else 1.1
    limits[c] = (round(base * ratio, 2), round(base / ratio, 2))
print(f"[preview] 现算 12-28 限价表 {len(limits)} 只")
print(f"[preview] 宇宙 {len(uni)} 只, 12-25 涨跌停表 {len(limits)} 只, 停牌冻结 {len(frozen)} 只")

contexts = {p: accts[p].context(TD, "093000", px, limits) for p in es.PRODUCTS}
tables = svc.run_slot("093000", uni, contexts,
                      read_v1=windows.read_v1, read_v2=windows.read_v2)
print("[preview] 093000 档推理完成")

# ── 竞价复核同款: 执行闸去涨停/跌停/停牌(模拟 9:27 步) ───────────────
print("\n==== 周一开盘档彩排仓位(T-1 价口径) ====")
os.environ["EILEEN_LIVE_PUSH"] = "1"
for p in es.PRODUCTS:
    tb, blocked = es._execution_gate(tables[p], px, limits, accts[p].vol, frozen)
    tb["code"] = tb["code"].astype(str).str.zfill(6)
    tb["price"] = tb["code"].map(px)
    buys = tb[tb["buy_volume"] > 0]
    sells = tb[tb["sell_volume"] > 0]
    bv = float((buys["buy_volume"] * buys["price"]).sum())
    sv = float((sells["sell_volume"] * sells["price"]).sum())
    hold = tb[tb["target_volume"] > 0]
    tb.to_csv(OUT / f"preview_positions_{p}.csv", index=False)
    rows = []
    for _, r in pd.concat([buys.assign(side="buy", volume=buys["buy_volume"]),
                           sells.assign(side="sell", volume=sells["sell_volume"])]).iterrows():
        rows.append({"code": r["code"], "side": r["side"], "volume": float(r["volume"]),
                     "price": float(r["price"]), "amount": float(r["volume"] * r["price"])})
    pd.DataFrame(rows).to_csv(OUT / f"preview_orders_{p}.csv", index=False)
    print(f"{p}: 持仓目标 {len(hold)} 只 | 买 {len(buys)} 笔 {bv/1e4:.1f}万 | "
          f"卖 {len(sells)} 笔 {sv/1e4:.1f}万 | 拦 {len(blocked)} 腿 "
          f"{[b['reason'] for b in blocked][:6]}")
    if blocked:
        pd.DataFrame(blocked).to_csv(OUT / f"preview_blocked_{p}.csv", index=False)

# ── 完整链路收尾: 实盘出腿(护栏/T+1)→ 推假网关(POST 记账不发真单) ──
os.environ["EILEEN_SHADOW_DRY_RUN"] = "0"
try:
    es._live_push_slot(Eng(px_all), TD, "093000", tables, OUT)
except Exception as exc:
    print(f"[preview] push 阶段失败(仓位已产出): {type(exc).__name__}: {str(exc)[:200]}")

# 产物上传 OSS 彩排前缀(桌面取文件用)
b2 = oss2.Bucket(auth, os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", ""),
                 os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result"))
for f in sorted(OUT.iterdir()):
    b2.put_object(f"eileen-shadow-rehearsal/preview_093000/{f.name}", f.read_bytes())
print("\n[preview] CSV 已上传 oss://stock-mdl-data-result/eileen-shadow-rehearsal/preview_093000/")
raise SystemExit(0)
