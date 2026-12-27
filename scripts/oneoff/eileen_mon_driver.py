# -*- coding: utf-8 -*-
"""完整流程预演 phase-2: 引擎算出的 093000 档真实目标 → 实盘出腿 → 推假网关。

引擎进程(phase-1)已用周一环境算完 093000 档(全 T-1 数据, 输入与周一
09:15 完全一致), 产物落在 EILEEN_SHADOW_WORK_DIR/products/{td}_093000/。
本进程读取该档的 positions CSV(= 引擎真实推理的 target_volume), 经代理网关
取真实持仓快照, 走 es._live_push_slot 全路径(出腿/T+1/执行闸/资金护栏/推单)。
"""
import json
import os
from pathlib import Path

os.environ["EILEEN_LIVE_PUSH"] = "1"
os.environ["EILEEN_SHADOW_DRY_RUN"] = "0"
os.environ["FACTOR_OSS_UPLOAD_ENABLED"] = "false"

import pandas as pd  # noqa: E402

from quant_platform.inference import eileen_shadow as es  # noqa: E402

es._alert = lambda *a, **k: print("[feishu-mute]", *a)

FAILS = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
    if not cond:
        FAILS.append(name)


base = Path(os.environ.get("EILEEN_SHADOW_WORK_DIR", "/tmp/eileen-work")) / "products"
dirs = sorted(base.glob("*_093000"))
assert dirs, f"未找到 093000 档产物: {base}"
clock_dir = dirs[-1]
td = clock_dir.name.split("_")[0]
print(f"[driver] 引擎产物: {clock_dir} (td={td})")

# ── 引擎真实推理的目标表 ─────────────────────────────────────────────


def _tb(p):
    df = pd.read_csv(clock_dir / f"eileen_{p}_positions.csv", dtype={"code": str})
    df["code"] = df["code"].astype(str).str.split(".").str[0].str.zfill(6)
    return df[["code", "position", "target_volume", "buy_volume", "sell_volume"]]


tables = {"000985": _tb("000985"), "932000": _tb("932000")}
print(f"[driver] 目标: 000985 {len(tables['000985'])} 行 / 932000 {len(tables['932000'])} 行")

# ── px 桩: 实盘持仓价(引擎初始化时经代理从真实网关拉的) + dryrun 腿价 ──
px = {}
hold_csv = clock_dir / "real_holdings_000985.csv"
if hold_csv.is_file():
    for r in pd.read_csv(hold_csv, dtype={"code": str}).itertuples():
        c = str(r.code).split(".")[0].zfill(6)
        lp = float(getattr(r, "last_price", 0) or 0)
        if lp > 0:
            px[c] = lp
for f in ("dryrun_orders_000985.csv", "dryrun_orders_932000.csv"):
    fp = clock_dir / f
    if fp.is_file():
        for r in pd.read_csv(fp, dtype={"code": str}).itertuples():
            c = str(r.code).split(".")[0].zfill(6)
            p = float(r.price or 0)
            if p > 0 and c not in px:
                px[c] = p
print(f"[driver] 快照价 {len(px)} 只 (持仓价+dryrun 腿价; 无价腿按停牌闸处理)")


class Eng:
    trading_day = td
    output_path = "/tmp/rehearsal-factors"
    _daily_limit_prices = {}   # 空表 → _live_push_slot 回落 OSS T-1 涨跌停

    def __init__(self, px):
        self._px = px

    def _snapshot_latest_prices(self):
        return dict(self._px)


# ── 推送两遍(第二遍验幂等) ───────────────────────────────────────────
es._live_push_slot(Eng(px), td, "093000", tables, clock_dir)
es._live_push_slot(Eng(px), td, "093000", tables, clock_dir)

# ── 校验 ─────────────────────────────────────────────────────────────
J = json.load(open("/tmp/journal.json"))["posts"]
check("假网关收到 4 次推送(2 遍×2 产品)", len(J) == 4, f"got {len(J)}")
if len(J) >= 4:
    a1, y1, a2, y2 = J[0], J[1], J[2], J[3]
    bad_lot = []
    for o in a1["orders"]:
        kcb = o["symbol"][:3] in ("688", "689")
        if kcb and o["side"] == "buy" and o["volume"] < 200:
            bad_lot.append(o)
        if not kcb and o["volume"] % 100 != 0:
            bad_lot.append(o)
    check("手数合法", not bad_lot, str(bad_lot[:2]))
    check("000985 幂等单号",
          sorted(o["order_id"] for o in a1["orders"]) ==
          sorted(o["order_id"] for o in a2["orders"]))
    check("932000 幂等+batch 单号",
          sorted(o["order_id"] for o in y1["orders"]) ==
          sorted(o["order_id"] for o in y2["orders"])
          and all(o["order_id"].endswith("_0930") for o in y1["orders"]))
    for recon_p in ("000985", "932000"):
        recon = json.load(open(clock_dir / f"live_recon_{recon_p}.json"))
        tag = f"[recon-{recon_p}]"
        print(tag, json.dumps(
            {k: recon[k] for k in ("cash", "budget", "buy_legs", "buy_value",
                                   "sell_legs", "sell_value", "t1_clip_value",
                                   "guard_trim_value")}, ensure_ascii=False))
        check(f"{recon_p} 预算账平(推买 ≤ 现金+过滤后卖款×0.95)",
              recon["buy_value"] <= recon["budget"] + 1,
              f"buy {recon['buy_value']:.0f} ≤ budget {recon['budget']:.0f}")
        if recon["guard_trim_value"] > 0:
            check(f"{recon_p} 被砍腿进对账", len(recon["guard_trimmed"]) > 0,
                  f"{len(recon['guard_trimmed'])} 腿 / {recon['guard_trim_value']:.0f} 元")
        else:
            print(f"[INFO] {recon_p} 本档资金充裕, 护栏未触发(正常)")

print("\n==== 完整流程预演:", "全部通过 ✓" if not FAILS else f"失败 {len(FAILS)} 项: {FAILS}", "====")
raise SystemExit(0 if not FAILS else 1)
