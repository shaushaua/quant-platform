# -*- coding: utf-8 -*-
"""预演代理网关: GET 透传真实网关(读真实持仓/资金), POST 只记录不发真单。

监听 127.0.0.1:18080。转发目标 = REAL_GW(env, 缺省 ECS nginx 172.24.99.176:8080)。
GET 转发失败或应答 ok!=True 时回落到 OSS 重放数据(eileen-shadow-rehearsal/
replay_data.json), 保证周日链路可走通。POST /v1/orders 记账到 /tmp/journal.json。
"""
import json
import os
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REAL_GW = os.environ.get("REAL_GW", "http://172.24.99.176:8080")
TOKEN = os.environ.get("ORDER_GATEWAY_TOKEN", "")
PORT = 18080

# 回落数据
import oss2

_auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
_bucket = oss2.Bucket(_auth, os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", ""),
                      os.environ.get("OSS_RESULT_BUCKET", "stock-mdl-data-result"))
D = json.loads(_bucket.get_object("eileen-shadow-rehearsal/replay_data.json").read())
JLOCK = threading.Lock()
JOURNAL = {"posts": []}


class Proxy(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ── GET: 透传真实网关, 失败回落罐头数据 ─────────────────────────
    def do_GET(self):
        yinhe = "broker=yinhe" in self.path
        try:
            req = urllib.request.Request(
                REAL_GW + self.path,
                headers={"Authorization": f"Bearer {TOKEN}"})
            with urllib.request.urlopen(req, timeout=8) as resp:
                payload = json.loads(resp.read())
            if payload.get("ok"):
                self._send(payload)
                return
            print(f"[proxy] 真实网关 ok!=True ({self.path[:40]}), 回落罐头")
        except Exception as exc:
            print(f"[proxy] 真实网关不可达 ({type(exc).__name__}), 回落罐头")
        src = D["yhe_positions"] if yinhe else D["atx_positions"]
        cash = D["yhe_cash"] if yinhe else D["atx_cash"]
        out = {"ok": True, "positions": [
            {"symbol": s, "volume": int(v), "available_volume": int(a),
             "last_price": float(p)}
            for s, v, a, p in zip(src["code"], src["volume"],
                                  src["available_volume"], src["last_price"])]}
        if yinhe:
            out["account_id"] = "201500101750"
        else:
            out.update({"source": "raw", "stale": False, "stale_seconds": 0,
                        "source_file": "rehearsal-fallback"})
        if "/v1/balance" in self.path:
            out = {"ok": True, "balance": {"total_asset": 8_000_000.0,
                                           "available_cash": float(cash),
                                           "market_value": 7_800_000.0}}
        self._send(out)

    # ── POST: 只记账 ────────────────────────────────────────────────
    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        payload = json.loads(self.rfile.read(n))
        yinhe = payload.get("broker") == "yinhe"
        with JLOCK:
            JOURNAL["posts"].append(payload)
            with open("/tmp/journal.json", "w") as f:
                json.dump(JOURNAL, f, ensure_ascii=False)
        print(f"[proxy] POST /v1/orders broker={'yinhe' if yinhe else 'atx'} "
              f"orders={len(payload.get('orders', []))} (已记账, 未发真单)")
        if yinhe:
            self._send({"ok": True, "rows": len(payload.get("orders", [])),
                        "broker": "yinhe", "skipped": []})
        else:
            self._send({"ok": True, "rows": len(payload.get("orders", [])),
                        "skipped": [], "record_failed": [], "order_file": "rehearsal"})


srv = ThreadingHTTPServer(("127.0.0.1", PORT), Proxy)
print(f"[proxy] :{PORT} → {REAL_GW} (GET 透传/回落, POST 记账)")
srv.serve_forever()
