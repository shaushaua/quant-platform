# -*- coding: utf-8 -*-
"""v27.2 升级彩排: 明天(2026-12-29)开盘档全真预演, 零推单。

- 会话时钟冻结 2026-12-29 09:20(盘前准备完成后的真实时点)
- T-1 全真: V1=daily-feature/20261228, V2=eileen_min_agg_live/20261228(三级源②)
- 持仓/资金: 网关只读
- 定价近似: 12-28 收盘价(生产用盘前实时价); 限价: 按 12-28 收盘现算
- 终点 = 执行闸后的腿表(不 push, 不 POST 网关)"""
import io
import json
import os
import time
from pathlib import Path

os.environ.setdefault("EILEEN_LIVE_PUSH", "0")
os.environ.setdefault("EILEEN_SHADOW_DRY_RUN", "1")
os.environ.setdefault("EILEEN_SHADOW_REAL_HOLDINGS", "1")
os.environ.setdefault("EILEEN_SHADOW_WORK_DIR", "/tmp/v272-test")
os.environ.setdefault("FACTOR_OSS_UPLOAD_ENABLED", "false")
os.environ.setdefault("CSI2000_ACCOUNT_ID", "201500101750")
os.environ.setdefault("CSI2000_GATEWAY_URL", "http://172.24.99.176:8080/yinhe")
os.environ.setdefault("ORDER_GATEWAY_URL", "http://172.24.99.176:8080")
os.environ.setdefault("BROKER_ACCOUNT_ID", "501000119118")
os.environ.setdefault("ORDER_POSITION_MAX_STALE_SECONDS", "9e9")  # 收盘后快照态, 放宽时效

import oss2  # noqa: E402
import pandas as pd  # noqa: E402

from quant_platform.inference import eileen_shadow as es  # noqa: E402
from quant_platform.inference.examples import eileen_session as esess  # noqa: E402

es._alert = lambda *a, **k: print("[feishu-mute]", *a)

_TARGET = pd.Timestamp("2026-12-29 09:20:00", tz="Asia/Shanghai")
_SHIFT = _TARGET - pd.Timestamp.now(tz=esess.TZ)
esess.DailyEileen._now = lambda self: pd.Timestamp.now(tz=esess.TZ) + _SHIFT
print(f"[preview] 会话时钟冻结在 {_TARGET}")

OUT = Path("/tmp/v272-preview-out")
OUT.mkdir(parents=True, exist_ok=True)

import pyarrow.parquet as pq  # noqa: E402

auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
ep = os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", "")
dat = oss2.Bucket(auth, ep, "quant-mdl-data")
key = "2026/202612/20261228/20261228_daily_basic_data.parquet"
db = pq.read_table(io.BytesIO(dat.get_object(key).read())).to_pandas()
code_col = "ID_QI" if "ID_QI" in db.columns else "code"
close_col = next(c for c in ("close", "CLOSE", "pre_close") if c in db.columns)
px_all = {str(c).split(".")[0].zfill(6): float(v)
          for c, v in zip(db[code_col], db[close_col]) if v and float(v) > 0}
print(f"[preview] px 来源 12-28 daily_basic: {len(px_all)} 只")


class Eng:
    output_path = "/tmp/v272-test-factors"
    _daily_limit_prices = es._fallback_limits("20261228")

    def __init__(self, px, td="20261229"):
        self._px = px
        self.trading_day = td

    def _snapshot_latest_prices(self):
        return dict(self._px)


t0 = time.time()
svc, windows = es._ensure_service(Eng(px_all))
while svc.status[1] != "ready":
    if time.time() - t0 > 1800:
        raise SystemExit(f"会话未就绪: {svc.status}")
    time.sleep(15)
TD = svc.status[0]
print(f"[preview] 会话就绪 {svc.status} (等了 {time.time()-t0:.0f}s), 档位日={TD}")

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
limits = {}
for c, base in px_all.items():
    ratio = 1.2 if c.startswith(("688", "689", "30")) else 1.1
    limits[c] = (round(base * ratio, 2), round(base / ratio, 2))
print(f"[preview] 宇宙 {len(uni)} 只, 现算 12-29 限价 {len(limits)} 只, 停牌冻结 {len(frozen)} 只")

contexts = {p: accts[p].context(TD, "093000", px, limits) for p in es.PRODUCTS}
t1 = time.time()
tables = svc.run_slot("093000", uni, contexts,
                      read_v1=windows.read_v1, read_v2=windows.read_v2)
print(f"[preview] 093000 档推理完成 {time.time()-t1:.1f}s")

print("\n==== v27.2 明日开盘档彩排(12-28 收盘价口径) ====")
rows = []
for p in es.PRODUCTS:
    tb, blocked = es._execution_gate(tables[p], px, limits, accts[p].vol, frozen)
    tb["code"] = tb["code"].astype(str).str.zfill(6)
    tb["price"] = tb["code"].map(px)
    buys = tb[tb["buy_volume"] > 0]
    sells = tb[tb["sell_volume"] > 0]
    bv = float((buys["buy_volume"] * buys["price"]).sum())
    sv = float((sells["sell_volume"] * sells["price"]).sum())
    tb.to_csv(OUT / f"preview_positions_{p}.csv", index=False)
    for _, r in pd.concat([buys.assign(side="buy", volume=buys["buy_volume"]),
                           sells.assign(side="sell", volume=sells["sell_volume"])]).iterrows():
        rows.append({"product": p, "code": r["code"], "side": r["side"],
                     "volume": float(r["volume"]), "price": float(r["price"]),
                     "amount": float(r["volume"] * r["price"])})
    print(f"{p}: 持仓目标 {int((tb['target_volume']>0).sum())} 只 | 买 {len(buys)} 笔 {bv/1e4:.1f}万 | "
          f"卖 {len(sells)} 笔 {sv/1e4:.1f}万 | 闸拦 {len(blocked)} 腿 "
          f"{[b['reason'] for b in blocked][:6]}")
pd.DataFrame(rows).to_csv(OUT / "preview_orders_all.csv", index=False)

b2 = oss2.Bucket(auth, ep, os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result"))
for f in sorted(OUT.iterdir()):
    b2.put_object(f"eileen-shadow-rehearsal/v272_preview_20261229/{f.name}", f.read_bytes())
print("\n[preview] CSV → oss://stock-mdl-data-result/eileen-shadow-rehearsal/v272_preview_20261229/")
raise SystemExit(0)
