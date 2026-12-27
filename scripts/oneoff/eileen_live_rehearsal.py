# -*- coding: utf-8 -*-
"""eileen 六档实盘下单 · 12-25 14:50 调仓重放预演(测试节点, 零真实推单)。

重放 2026-12-25 14:50 那笔出事的调仓: 同样的档位目标、同样的实盘持仓
(143 只含 26 只今早买入的 T+1 锁定股)、同样的现金 166,901 元(与当日
dashboard 分毫不差), 走新链路全路径:
  现取实盘快照(假网关按真实 schema 应答) → 目标−持仓出腿 → T+1 卖帽
  → 执行闸 → 资金护栏 → 推单(假网关记录, 绝不发到真网关)。
外加两个合成探针: 600901(今早买 9700 股, 目标清仓 → T+1 卖帽必触发)、
688729(科创板今早买 3128 股, 目标清仓 → T+1+零股卖出)。
校验: 手数合法 / 科创板≥200 / T+1 剪腿进对账 / 护栏封顶 / 幂等单号 /
银河 batch 单号 / schedule 互锁。
"""
import json
import os
from pathlib import Path
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ── env 先行(平台模块读 env 都在调用时, 但统一起见先设) ──────────────
REHEARSAL_PORT = 18080
GW = f"http://127.0.0.1:{REHEARSAL_PORT}"
os.environ.update({
    "ORDER_GATEWAY_URL": GW,
    "CSI2000_GATEWAY_URL": GW,
    "BROKER_ACCOUNT_ID": "501000119118",
    "CSI2000_ACCOUNT_ID": "201500101750",
    "ORDER_GATEWAY_TOKEN": "rehearsal",
    "ORDER_GATEWAY_TIMEOUT": "10",
    "ORDER_POSITION_MAX_STALE_SECONDS": "15",
    "BROKER_TYPE": "atx",
    "ORDER_DEFAULT_STRATEGY": "quant_platform",
    "EILEEN_LIVE_PUSH": "1",
    "EILEEN_SHADOW_DRY_RUN": "0",
    "EILEEN_SHADOW_WORK_DIR": "/tmp/rehearsal-out",
    "FACTOR_OSS_UPLOAD_ENABLED": "false",   # 绝不污染 eileen-shadow/ 审计目录
})

import oss2  # noqa: E402
import pandas as pd  # noqa: E402

TD, LABEL = "20261225", "145000"

# ── 1. 拉重放数据 ────────────────────────────────────────────────────
auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
bucket = oss2.Bucket(auth, os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", ""),
                     os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result"))
D = json.loads(bucket.get_object("eileen-shadow-rehearsal/replay_data.json").read())
print(f"[rehearsal] 数据就绪: atx 持仓 {len(D['atx_positions']['code'])} 只 "
      f"(T+1锁定 {sum(1 for v, a in zip(D['atx_positions']['volume'], D['atx_positions']['available_volume']) if a < v)} 只), "
      f"现金 {D['atx_cash']}, 目标 {len(D['atx_targets'])} | yhe 持仓 {len(D['yhe_positions']['code'])} 只, "
      f"现金 {D['yhe_cash']}, 目标 {len(D['yhe_targets'])}")

# ── 2. 假网关(按生产 schema 应答, POST 全部只记录不转发) ─────────────
JOURNAL = {"posts": []}


class FakeGW(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        yinhe = "broker=yinhe" in self.path
        if "/v1/positions" in self.path:
            src = D["yhe_positions"] if yinhe else D["atx_positions"]
            out = {"ok": True, "positions": [
                {"symbol": s, "volume": int(v), "available_volume": int(a),
                 "last_price": float(p)}
                for s, v, a, p in zip(src["code"], src["volume"],
                                      src["available_volume"], src["last_price"])]}
            if yinhe:
                out["account_id"] = "201500101750"
            else:
                out.update({"source": "raw", "stale": False, "stale_seconds": 0,
                            "source_file": "rehearsal"})
            self._send(out)
        elif "/v1/balance" in self.path:
            cash = D["yhe_cash"] if yinhe else D["atx_cash"]
            self._send({"ok": True, "balance": {"total_asset": 8_000_000.0,
                                                "available_cash": float(cash),
                                                "market_value": 7_800_000.0}})
        else:
            self._send({"ok": False, "error": f"unknown path {self.path}"})

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        payload = json.loads(self.rfile.read(n))
        yinhe = payload.get("broker") == "yinhe"
        JOURNAL["posts"].append(payload)
        print(f"[fake-gw] POST /v1/orders broker={'yinhe' if yinhe else 'atx'} "
              f"orders={len(payload.get('orders', []))}")
        if yinhe:
            self._send({"ok": True, "rows": len(payload.get("orders", [])),
                        "broker": "yinhe", "skipped": []})
        else:
            self._send({"ok": True, "rows": len(payload.get("orders", [])),
                        "skipped": [], "record_failed": [], "order_file": "rehearsal"})


srv = ThreadingHTTPServer(("127.0.0.1", REHEARSAL_PORT), FakeGW)
threading.Thread(target=srv.serve_forever, daemon=True).start()
print(f"[rehearsal] 假网关 :{REHEARSAL_PORT} 就绪")

# ── 3. 平台模块(飞书静音) ────────────────────────────────────────────
from quant_platform.inference import eileen_shadow as es  # noqa: E402

es._alert = lambda title, text: print(f"[feishu-mute] {title}\n{text}")


def _tb(targets):
    codes = list(targets)
    return pd.DataFrame({"code": codes, "position": [0.0] * len(codes),
                         "target_volume": [targets[c] for c in codes],
                         "buy_volume": [0] * len(codes), "sell_volume": [0] * len(codes)})


class Eng:
    trading_day = TD
    output_path = "/tmp/rehearsal-factors"
    _daily_limit_prices = {}   # 属性(与引擎一致, 不能是方法): 空表回落 OSS T-1 涨跌停

    def _snapshot_latest_prices(self):
        px = dict(D["atx_px"])
        px.update(D["yhe_px"])
        return px


# ── 4. 第一遍推送(000985 → 932000) ───────────────────────────────────
# 钉住档位时钟: 周日实跑时钟已过 15:00, 队列会被判"过期"。重放 14:50:30。
class _FakeDT:
    def __init__(self, now):
        self._now = now

    def now(self):
        return self._now


_real_dt = es.datetime
es.datetime = _FakeDT(datetime(2026, 12, 25, 14, 50, 30))
tables = {"000985": _tb(D["atx_targets"]), "932000": _tb(D["yhe_targets"])}
OUT = Path(f"/tmp/rehearsal-out/products/{TD}_{LABEL}")
OUT.mkdir(parents=True, exist_ok=True)
es._live_push_slot(Eng(), TD, LABEL, tables, OUT)   # 直接调用: 异常全栈暴露

# ── 5. 第二遍推送(幂等校验) ──────────────────────────────────────────
es._live_push_slot(Eng(), TD, LABEL, tables, OUT)
es.datetime = _real_dt

# ── 6. 校验 ──────────────────────────────────────────────────────────
OUT_DIR = f"/tmp/rehearsal-out/products/{TD}_{LABEL}"
FAILS = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
    if not cond:
        FAILS.append(name)


posts = JOURNAL["posts"]
check("假网关收到 4 次推送(2 遍×2 产品)", len(posts) == 4, f"got {len(posts)}")
p_atx1, p_yhe1, p_atx2, p_yhe2 = posts[0], posts[1], posts[2], posts[3]

# 手数: 科创板买 ≥200 整股; 主板/创业板整百; 科创板卖可零股
bad_lot = []
for o in p_atx1["orders"]:
    kcb = o["symbol"][:3] in ("688", "689")
    if kcb and o["side"] == "buy" and o["volume"] < 200:
        bad_lot.append(o)
    if not kcb and o["volume"] % 100 != 0:
        bad_lot.append(o)
check("手数合法(科创买≥200 / 其余整百)", not bad_lot, str(bad_lot[:2]))

# 幂等: 同档重推单号不变
check("000985 幂等单号",
      sorted(o["order_id"] for o in p_atx1["orders"]) ==
      sorted(o["order_id"] for o in p_atx2["orders"]))
check("932000 幂等+batch 单号",
      sorted(o["order_id"] for o in p_yhe1["orders"]) ==
      sorted(o["order_id"] for o in p_yhe2["orders"])
      and all(o["order_id"].endswith("_1450") for o in p_yhe1["orders"]))

# 对账: T+1 卖帽 / 资金护栏
recon = json.load(open(f"{OUT_DIR}/live_recon_000985.json"))
t1 = dict(recon["t1_clip"])
check("T+1 卖帽: 600901 今早买 9700 股不可卖", t1.get("600901") == 9700.0,
      f"clip={t1.get('600901')}")
check("T+1 卖帽: 688729 科创 3128 股不可卖", t1.get("688729") == 3128.0,
      f"clip={t1.get('688729')}")
check("资金护栏触发(有腿被砍)", recon["guard_trim_value"] > 0,
      f"砍 {len(recon['guard_trimmed'])} 腿 / {recon['guard_trim_value']:.0f} 元")
check("缩量后买额 ≤ 预算", recon["buy_value"] <= recon["budget"] + 1,
      f"buy {recon['buy_value']:.0f} ≤ budget {recon['budget']:.0f}")
check("被砍腿进对账", recon["guard_trim_value"] > 0,
      f"{len(recon['guard_trimmed'])} 腿 / {recon['guard_trim_value']:.0f} 元")
print("[recon-000985]", json.dumps(
    {k: recon[k] for k in ("cash", "fund_ratio", "budget", "buy_legs", "buy_value",
                           "sell_legs", "sell_value", "t1_clip_value",
                           "guard_trim_value")}, ensure_ascii=False))
print("[recon-932000]", json.dumps(
    {k: json.load(open(f"{OUT_DIR}/live_recon_932000.json"))[k]
     for k in ("cash", "buy_legs", "buy_value", "sell_legs", "sell_value")},
    ensure_ascii=False))

# schedule 互锁(同一镜像内验证)
from quant_platform.live_engine.schedule import build_schedules_from_env  # noqa: E402

os.environ["COMPUTE_SCHEDULES"] = (
    "minute,minute_daily,daily,daily_basic_refresh,daily_position,open_position,"
    "csi2000_open,csi2000_position,csi2000_signal,open_precompute,auction_fetch,"
    "eileen_shadow")
names = {s.name for s in build_schedules_from_env()}
leftover = names & {"daily_position", "open_position", "csi2000_open",
                    "csi2000_position", "csi2000_signal", "open_precompute",
                    "auction_fetch"}
check("schedule 互锁拒载老链路调度", not leftover, f"残留={sorted(leftover)}")

print("\n==== 预演结论:", "全部通过 ✓" if not FAILS else f"失败 {len(FAILS)} 项: {FAILS}", "====")
raise SystemExit(0 if not FAILS else 1)
