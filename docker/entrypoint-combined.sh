#!/bin/bash
set -e

# Generate feeder_client.cfg from environment variable
CFG_DIR="/opt/mdl-client"
CFG_FILE="${CFG_DIR}/feeder_client.cfg"
LOG_DIR="${MDL_CLIENT_LOG_DIR:-/data/quant/mdl_logs/client}"
BACKUP_DIR="/data/quant/mdl_msg_backup"

mkdir -p "$LOG_DIR" "$CFG_DIR" "$BACKUP_DIR"

cat > "$CFG_FILE" <<CFGEOF
{
    "feeder_client" : {
        "Publishers" : [
            {"Type" : "TCP_SERVER", "Address" : "0.0.0.0:9012", "OutputBufferMax" : ${MDL_TCP_OUTPUT_BUFFER_MAX:-2048000}},
            {
                "Type": "WEBSOCKET_SERVER",
                "Address": "0.0.0.0:9020",
                "OutputBufferMB": 256,
                "ClientIdleTimeout": 10,
                "HeartbeatSendInterval": 3,
                "HeartbeatTimeout": 10,
                "MaxNumSubs": 300
            }
        ]
    },
    "feeder_client_log" : {
        "LogFormat" : "%D[%t][%p]%c - %m%n",
        "LogConsole" : true,
        "LogFiles" : [
            {"LogLevelMax": "debug", "FileName": "${LOG_DIR}/feeder_client.trace.log", "MaxSize": 10240, "MaxBackup": 5},
            {"LogLevelMin": "info",  "FileName": "${LOG_DIR}/feeder_client.log", "MaxSize": 10240, "MaxBackup": 10}
        ]
    },
    "msg_backup" : {
        "BackupDir" : "/data/quant/mdl_msg_backup",
        "WriteFileState" : false,
        "Encoding" : 5,
        "DiskspaceReservedInGB" : 100,
        "FolderCountReserve": 10
    },
    "Client" : {
        "AutoConfig" : {
            "URL": "https://mdl01.datayes.com:19000/subscribe",
            "Token": "${MDL_TOKEN}",
            "Options": {
                "UseCDN": false,
                "ExMsgs": "4.6,4.16,4.17,4.20,4.21,4.22,4.23,6.29,6.30,6.31,6.42,6.43,6.44,6.45,6.46,6.47,6.50,6.51,6.54"
            }
        }
    }
}
CFGEOF

echo "[entrypoint] Starting feeder_client..."
cd "$CFG_DIR"
export LD_LIBRARY_PATH="/opt/mdl-client:${LD_LIBRARY_PATH}"
./feeder_client &

# Wait for feeder_client TCP port 9012 to be ready
echo "[entrypoint] Waiting for feeder_client to listen on 9012..."
for i in $(seq 1 120); do
    if (echo > /dev/tcp/127.0.0.1/9012) 2>/dev/null; then
        echo "[entrypoint] feeder_client ready on 9012"
        break
    fi
    sleep 1
done

# Final check
if ! (echo > /dev/tcp/127.0.0.1/9012) 2>/dev/null; then
    echo "[entrypoint] ERROR: feeder_client did not start within 120s"
    cat "${LOG_DIR}/feeder_client.log" 2>/dev/null | tail -20 || true
    exit 1
fi

echo "[entrypoint] Cleaning invalid native SHM files..."
python - <<'PY'
import glob
import os
import struct

magic = 0x514D444C53484D31
removed = 0
for path in glob.glob(os.environ.get("NATIVE_SHM_DIR", "/data/quant/shm") + "/*.mmap"):
    try:
        with open(path, "rb") as f:
            header = f.read(64)
        if len(header) < 64:
            os.remove(path)
            removed += 1
            continue
        values = struct.unpack("<QQQQQQQQ", header)
        if values[0] != magic or values[1] != 2:
            os.remove(path)
            removed += 1
    except FileNotFoundError:
        pass
    except Exception:
        try:
            os.remove(path)
            removed += 1
        except FileNotFoundError:
            pass
print(f"[entrypoint] removed invalid native SHM files: {removed}")
PY

echo "[entrypoint] Starting native-mdl-collector + native engine..."

export LD_LIBRARY_PATH="/opt/native-mdl-collector/lib:${LD_LIBRARY_PATH}"
/opt/native-mdl-collector/bin/native-mdl-collector &
collector_pid=$!
echo "[entrypoint] native-mdl-collector started (pid=$collector_pid)"

echo "[entrypoint] Starting native engine..."
python -m quant_platform.live_engine.native_engine &
engine_pid=$!

# 内存压力采样(2026-12-23: memory.events max=18422/oom_kill=0, 全天顶 160Gi
# 天花板挤页缓存, 但无基线无归因): 每 5 分钟记一行 current/events/PSI,
# 次日可比对"正常天基线"和事故窗口的爆发速率, 决定是否拆 pod/限额。
(
    while true; do
        {
            date "+%H:%M:%S"
            cat /sys/fs/cgroup/memory.current 2>/dev/null
            grep -E "^(max|oom|oom_kill)" /sys/fs/cgroup/memory.events 2>/dev/null
            grep some "/sys/fs/cgroup/memory.pressure" 2>/dev/null
        } | tr "\n" " " >> "${LOG_DIR}/mem_sample.log" 2>/dev/null
        echo >> "${LOG_DIR}/mem_sample.log" 2>/dev/null
        sleep 300 &
        sleeper=$!
        trap 'kill "$sleeper" 2>/dev/null || true; exit 0' TERM
        wait "$sleeper"
    done
) &
sampler_pid=$!

# minagg 流式生产器(交易员 2026-12-17 minagg_stream_v2): 独立进程, 只读 shm,
# 不持引擎锁。失败只告警退出, 不拖垮引擎; MINAGG_STREAM_ENABLED!=1 完全不启。
# 只记录退出码, 不自动重启(无看门狗原则, 2026-12-23 教训); 无声退出(如 vendor
# native exit)至少留下 rc 证据供定位。
if [ "${MINAGG_STREAM_ENABLED:-0}" = "1" ]; then
    # RC6.1 盘前自检(交易员 rc6-preflight.sh, 已 COPY 进镜像): 失败只拦
    # 影子链(驱动不启动), 老链路照常 —— 与"影子层失败不拖老链路"原则一致。
    preflight_ok=0
    echo "[entrypoint] Running rc6 preflight..."
    if timeout 180 bash /app/scripts/rc6/rc6-preflight.sh \
            > "${LOG_DIR}/rc6_preflight.log" 2>&1; then
        preflight_ok=1
        echo "[entrypoint] rc6 preflight PASS"
    else
        prc=$?
        echo "[entrypoint] rc6 preflight FAIL rc=$prc —— 驱动不启动(影子链停), \
老链路不受影响; 详见 ${LOG_DIR}/rc6_preflight.log"
        if [ -n "${FEISHU_WEBHOOK_URL:-}" ]; then
            curl -s -m 5 -X POST -H 'Content-Type: application/json' \
                -d "{\"msg_type\":\"text\",\"content\":{\"text\":\
\"[minagg] rc6 preflight FAIL rc=$prc, 驱动未启动, 老链路不受影响\"}}" \
                "${FEISHU_WEBHOOK_URL}" >/dev/null 2>&1 || true
        fi
    fi
    if [ "$preflight_ok" = "1" ]; then
    echo "[entrypoint] Starting minagg stream producer..."
    # One launch, one wait. Preserve signal vs explicit exit even with set -e.
    TRADING_DAY="$(date +%Y%m%d)" python -u - >> "${LOG_DIR}/minagg_stream.log" 2>&1 <<'MINAGG_EXIT' &
import datetime
import os
import signal
import subprocess
import sys

driver = None
pending = []

def forward(sig, _frame):
    if driver is None:
        pending.append(sig)
    else:
        try:
            os.kill(driver.pid, sig)
        except ProcessLookupError:
            pass

for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
    signal.signal(sig, forward)
driver = subprocess.Popen(
    [sys.executable, "-u", "-X", "faulthandler", "-m",
     "quant_platform.live_engine.minagg_stream"],
    stdin=subprocess.DEVNULL,
    env=dict(os.environ, _MINAGG_LAUNCHER_PID=str(os.getpid())),
)
print(f"[entrypoint] minagg launcher={os.getpid()} driver={driver.pid} started")
for sig in pending:
    forward(sig, None)
status = driver.wait()
rc = status if status >= 0 else 128 - status
cause = f"signal={-status}" if status < 0 else "kind=exit"
print(f"[entrypoint] minagg stream producer exited rc={rc} {cause} "
      f"driver={driver.pid} at {datetime.datetime.now():%F %T}")
sys.exit(rc)
MINAGG_EXIT
    stream_pid=$!
    echo "[entrypoint] minagg stream launcher started (pid=$stream_pid)"
    fi
fi

wait -n "$collector_pid" "$engine_pid" 2>/dev/null || true
echo "[entrypoint] One process exited, shutting down..."
kill "$collector_pid" "$engine_pid" "$sampler_pid" ${stream_pid:-} 2>/dev/null || true
wait "$collector_pid" "$engine_pid" "$sampler_pid" ${stream_pid:-} 2>/dev/null || true
exit 1
