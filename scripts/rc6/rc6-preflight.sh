#!/usr/bin/env bash
# Run in the candidate container before the session. No quotes, accounts, orders or network.
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
test "${MINAGG_STREAM_ENABLED:-0}" = 1 || { echo 'FAIL MINAGG_STREAM_ENABLED must be 1' >&2; exit 1; }
bundle="${MINAGG_STREAM_BUNDLE:-/app/strategy/minagg_stream}"
collector="${1:-/opt/native-mdl-collector/bin/native-mdl-collector}"
platform="${2:-/app/quant_platform/live_engine}"
entry="${3:-/app/entrypoint.sh}"
(
    cd "$bundle"
    echo 'de1c220b3bec496edc38ccaee941d6b48170b44b566c799ffaa87b61bf423f94  SHA256SUMS.txt' | sha256sum -c -
    sha256sum -c SHA256SUMS.txt --quiet
)
contains() {
    LC_ALL=C grep -aFq "$2" "$1" || { echo "FAIL $1 missing $2" >&2; exit 1; }
}
test -x "$collector" || { echo 'FAIL collector binary not executable' >&2; exit 1; }
contains "$collector" 'CUTS_UNAVAILABLE'
contains "$platform/minagg_stream.py" 'PARTIAL_WINDOW'
contains "$platform/../inference/eileen_shadow.py" '_publish_shadow_report'
contains "$bundle/stream_producer.py" 'FrozenMinuteBlocked'
contains "$bundle/minute_store.py" 'MAX_FAILED_STOCKS = 20'
contains "$platform/minagg_stream.py" 'stage=resume_frozen'
contains "$platform/minagg_stream.py" 'len(counts[key]) < len(parts)'
contains "$platform/native_engine.py" '.csv.ready'
contains "$entry" '_MINAGG_LAUNCHER_PID'
echo 'PASS compiled collector, driver, engine and launcher markers'
export MINAGG_STREAM_BUNDLE="$bundle"
export RC6_PLATFORM="$platform"
python -u -c 'import sys; exec(sys.stdin.read())' <<'PY'
from pathlib import Path
import os,sys,time,platform,fcntl,tempfile,resource
def check(ok,msg):
    if not ok:raise RuntimeError(msg)
check(sys.version_info[:2]==(3,11) and sys.platform=='linux' and platform.machine()=='x86_64','expected CPython 3.11 Linux amd64')
check(time.localtime().tm_gmtoff==28800,'expected Asia/Shanghai UTC+08')
check(os.getenv('MINAGG_SHM_TIME_UNIT','s')=='s','collector timestamps must be seconds')
workers=int(os.getenv('MINAGG_STREAM_WORKERS','40'))
check(workers>0,'invalid worker count')
print('workers',workers,'nofile',resource.getrlimit(resource.RLIMIT_NOFILE),'max_map_count',Path('/proc/sys/vm/max_map_count').read_text().strip())
for key,default in [('NATIVE_SHM_DIR','/data/quant/shm'),
                    ('MINAGG_STREAM_ROOT','/data/quant/minagg-stream'),
                    ('EILEEN_LIVE_WINDOWS','/data/factors/eileen-shadow/live_windows'),
                    ('FACTOR_OUTPUT_PATH','/data/factors')]:
    path=Path(os.environ.get(key,default))
    check(path.is_absolute(),key+' must be absolute')
    path.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.rc6-preflight-',dir=path) as tmp:
        p=Path(tmp)/'probe'
        with p.open('xb') as fp:
            if key=='NATIVE_SHM_DIR':os.posix_fallocate(fp.fileno(),0,4096)
            if key=='MINAGG_STREAM_ROOT':fcntl.flock(fp,fcntl.LOCK_EX|fcntl.LOCK_NB)
            fp.write(b'rc6')
            fp.flush()
            os.fsync(fp.fileno())
            if key=='MINAGG_STREAM_ROOT':
                os.link(p,Path(tmp)/'linked')
                fd=os.open(tmp,os.O_DIRECTORY|os.O_RDONLY)
                try:os.fsync(fd)
                finally:os.close(fd)
        os.replace(p,Path(tmp)/'published')
    fs=os.statvfs(path)
    print('PASS',key,str(path),'free_MiB',int(fs.f_bavail*fs.f_frsize/1048576))
from quant_platform.live_engine import minagg_stream as driver
check(Path(driver.__file__).resolve().parent==Path(os.environ['RC6_PLATFORM']).resolve(),'imported different platform path')
driver._setup_bundle()
import stream_producer,minute_store,native_feed,tape,increment
for mod in (stream_producer,minute_store,native_feed,tape,increment):
    check(Path(mod.__file__).resolve().parent==Path(os.environ['MINAGG_STREAM_BUNDLE']).resolve(),mod.__name__+' wrong bundle')
check(len(minute_store.LABELS)==241 and len(minute_store.SCHEMA)==329,'minute schema or schedule mismatch')
from quant_platform.inference.eileen import INPUT_CONFIG
check(set(INPUT_CONFIG['v2'])<=set(minute_store.SCHEMA.names),'V2 projection mismatch')
with tempfile.TemporaryDirectory(prefix='.rc6-spawn-',dir=os.environ.get('MINAGG_STREAM_ROOT','/data/quant/minagg-stream')) as tmp:
    session=minute_store.MinuteStore(tmp,'20240102',['600006.SH','000001.SZ'])
    with stream_producer.Producer(session,workers=1,timeout=30) as producer:
        check(len(producer.pids)==1,'worker failed to initialize')
print('RC6_PREFLIGHT_OK 241 labels, 326 features, spawn OK')
PY
