"""minagg 流式生产器驱动(独立进程)。

entrypoint 在 MINAGG_STREAM_ENABLED=1 时以
``python -m quant_platform.live_engine.minagg_stream`` 拉起本进程, 与引擎同 pod
共享 /data(只读引擎原生 shm, 不碰 NativeEngine._compute_lock —— README_DEV
明令"不要在锁内等待生产", 行情收集/老策略/交易执行完全独立)。

职责(交易员 2026-12-17 minagg_stream_v2 rc1 契约):
  1. 每分钟末 +481ms 冻结各 (code,kind) shm 高水位 → freeze.record_frozen
  2. stream_producer.Producer.produce(label) → MinuteStore 329 列分钟 arrow
  3. 档位边界(094500/103000/113000/133000/145000)把 [start,stop) 窗口投影成
     eileen PublishedWindows 协议的 v2 增量 parquet(原子重命名发布)
  4. 同边界把引擎分钟 F_ 产出({td}_{snap}.csv, 214 F_ 列全覆盖包 v1 清单)
     转成 v1 快照 parquet 发布

eileen 影子进程经 PublishedWindows(live_root) 消费 3/4 的产物。首跑未在真实
盘中验证过生产器本体(交易员自验 2024-01-02 回放); 失败即告警退出, 不影响
老链路。应急: MINAGG_STREAM_ENABLED=0 重启 pod 即完全停用。

防僵尸(2026-12-23 实锤教训: 主进程被 kill -9 后 vendor worker 存活抢
shm/CPU, 反打老链路尾盘调仓), 不用任何外部看门狗, 三层内核级保证:
  1. 模块级 _arm_spawn_pdeathsig(): spawn worker 重导入本模块时自动
     prctl(PR_SET_PDEATHSIG, SIGKILL) —— 父进程无论怎么死(含 kill -9),
     内核直接回收 worker;
  2. main() setsid 独立进程组 + 任何退出路径(正常/异常/信号)最后
     _kill_group_peers() 收割同组全部 worker;
  3. .driver.lock flock 单实例 —— 双驱动并跑(今天僵尸群互踩的直接诱因)
     在启动时就地拒绝, 锁随进程死亡自动释放。
"""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

logger = logging.getLogger("quant_platform.live_engine.minagg_stream")

# 原生段错误捕获(2026-12-23 14:32/14:44 两次无声死亡: 无 Python 堆栈/无 core/
# 非 OOM —— vendor .so 静默 exit 类退出不留任何痕迹)。faulthandler 在 SIGSEGV/
# SIGABRT/SIGBUS 时把 Python 层调用栈打到 stderr(模块级启用, spawn worker 重
# 导入本模块时同样生效); 干净的 native exit 则由 entrypoint 的 rc 记录兜底。
try:
    import faulthandler

    faulthandler.enable()
except Exception:  # pragma: no cover - 非 CPython/受限环境
    pass

# naive 本地时间(生产 pod TZ=Asia/Shanghai, 本地=北京): 与 eileen_shadow 的
# datetime.now() 同口径。写死 Asia/Shanghai 会让 TZ 模拟的验证 pod 里"现在"
# 落在盘后 → 误判"已过 150100"直接退出(2026-12-17 验证 pod 实锤)。
TZ = None
# eileen 2026-12-17 包的盘中档位与其数据截止(snapshot_clocks): 窗口右端点
# 150100=收盘站: 15:00 收盘 bar(label 150000)落在 [145000,150100) 窗口内,
# 缺这一站则当天 V2 永远不含 15:00 收盘行, 三级源②级验收(非空+15:00行)必挂
# (2026-12-28 实锤, 当晚手动补片; LABELS 尾部本就到 150100, 生产循环覆盖)。
SNAP_STOPS = ("094500", "103000", "113000", "133000", "145000", "150100")
# 收盘站 150100 仅发布 v2: v1 快照源(分钟因子 CSV)只产到 15:00,
# 15:01 的 v1 文件不存在, 发了必报 V1_SOURCE_NOT_READY(2026-12-30 实锤)。
V1_STOPS = SNAP_STOPS[:-1]
BUNDLE_DEFAULT = "/app/strategy/minagg_stream"


def _env(name, default=""):
    return os.environ.get(name, default)


def _env_int(name, default):
    try:
        return int(_env(name, str(default)))
    except ValueError:
        return default


def _alert(title: str, text: str) -> None:
    try:
        from ..utils.notify import feishu_alert
        feishu_alert(title, text)
    except Exception:
        logger.debug("[minagg-stream] feishu alert failed", exc_info=True)


def _paused() -> bool:
    from .pause_switch import new_factor_paused
    paused, _why = new_factor_paused("minagg_stream")
    return paused


def _setup_bundle():
    bundle = _env("MINAGG_STREAM_BUNDLE", BUNDLE_DEFAULT)
    if not Path(bundle, "stream_producer.py").is_file():
        raise FileNotFoundError(f"minagg_stream bundle missing: {bundle}")
    if bundle not in sys.path:
        sys.path.insert(0, bundle)
    return bundle


def _stamp(day: str, label: str) -> pd.Timestamp:
    return pd.Timestamp(f"{day[:4]}-{day[4:6]}-{day[6:]} {label[:2]}:{label[2:4]}:{label[4:]}",
                        tz=TZ)


def _now() -> pd.Timestamp:
    return pd.Timestamp.now(tz=TZ)


def _pool_codes(day: str):
    """股票池: T-1 daily_basic(最新可得日) 全截面, SH/SZ A 股, .SH/.SZ 后缀。

    生产器按交易所分桶只支持 SH/SZ; 北交所(8/4/92/43 开头)剔除。"""
    import oss2

    auth = oss2.Auth(os.environ["OSS_ACCESS_KEY_ID"], os.environ["OSS_ACCESS_KEY_SECRET"])
    ep = os.environ["OSS_ENDPOINT"].replace("https://", "").replace("http://", "")
    dat = oss2.Bucket(auth, ep, os.environ.get("OSS_DATA_BUCKET", "quant-mdl-data"))
    day_ts = pd.Timestamp(f"{day[:4]}-{day[4:6]}-{day[6:]}", tz=TZ)
    for _ in range(10):
        prev = (day_ts - pd.Timedelta(days=1)).strftime("%Y%m%d")
        key = f"{prev[:4]}/{prev[:6]}/{prev}/{prev}_daily_basic_data.parquet"
        try:
            buf = dat.get_object(key).read()
        except oss2.exceptions.NoSuchKey:
            day_ts -= pd.Timedelta(days=1)
            continue
        import io

        df = pd.read_parquet(io.BytesIO(buf), columns=["ID_QI"])
        codes6 = sorted({str(c).split(".")[0].zfill(6) for c in df["ID_QI"]})
        out = []
        for c in codes6:
            # 只取沪深 A 股: B 股(沪 900/深 200)外币报价 RC2 转换层报
            # NONINTEGRAL(2026-12-18 全池实锤 900901/900902), 且不在
            # 000985/932000 宇宙内, 纯属池过滤遗漏。
            if c[:2] in ("60", "68"):
                out.append(c + ".SH")
            elif c[:2] in ("00", "30"):
                out.append(c + ".SZ")
        return out, prev
    raise RuntimeError(f"{day}: 10 天内找不到 daily_basic(池无法确定)")


def _committed_rows(f, h) -> int:
    """Legacy tail diagnostic only. Never expand or replace a captured prefix."""
    import struct

    from quant_platform.data.native_shm_reader import SHM_HEADER_SIZE

    n = h.row_count
    for _ in range(8):
        if n <= 0:
            break
        raw = os.pread(f.fileno(), 8, SHM_HEADER_SIZE + (n - 1) * h.n_cols * 8)
        if len(raw) < 8 or struct.unpack("<d", raw)[0] != 0.0:
            break
        n -= 1
    return n


def _boundary_counts(paths, wanted, day, label, unavailable=None):
    """Read the collector's sealed prefix under an even, stable SHM generation."""
    import struct
    from quant_platform.data.native_shm_reader import NativeShmHeader, SHM_HEADER_SIZE, COLS_BY_KIND

    index = int(label[:2])*60 + int(label[2:4]) - 571
    if not 0 <= index <= 330:
        raise ValueError("CUT_SLOT " + label)
    counts, identities = {}, {}
    from concurrent.futures import ThreadPoolExecutor
    def read_parts(key):
        val = paths[key]
        parts = val if isinstance(val, (list, tuple)) else [val]
        counts[key], identities[key] = [], []
        for index_part, p in enumerate(parts):
            path = Path(p)
            if index_part or "_part" in path.name:
                from quant_platform.data.native_shm_reader import parse_shm_filename
                parsed = parse_shm_filename(path.name)
                if parsed is not None and parsed[2] != index_part:
                    raise RuntimeError(f"MISSING_SHM_PART {key} expected={index_part} actual={parsed[2]}")
            cut = path.parent / ".minagg-cuts" / path.name
            with path.open("rb") as f, cut.open("rb") as c:
                fd = f.fileno()
                st = os.fstat(fd)
                until = time.monotonic() + 10.0
                while True:
                    a = os.pread(fd, SHM_HEADER_SIZE, 0)
                    h = NativeShmHeader(a)
                    if not h.generation % 2:
                        raw = os.pread(c.fileno(), 4096, 0)
                        if a == os.pread(fd, SHM_HEADER_SIZE, 0):
                            break
                    if time.monotonic() >= until:
                        raise RuntimeError("SHM_HEADER_BUSY " + str(path))
                    time.sleep(.00005)
                if (h.kind != key[1] or str(h.trading_day) != day or
                        h.n_cols != COLS_BY_KIND[h.kind] or h.row_count > h.capacity or
                        len(raw) != 4096 or struct.unpack_from("<5Q", raw) !=
                        (0x4d41474743555431, h.trading_day, st.st_dev, st.st_ino, h.row_count)):
                    raise RuntimeError("CUT_LEDGER_INVALID " + str(path))
                sealed, = struct.unpack_from("<Q", raw, 8*(5+index))
                # Open slot: no row has committed at or after this boundary.
                n = sealed-1 if sealed else h.row_count
                if n > h.row_count:
                    raise ValueError("BAD_CUTOFF_COUNT " + str(path))
                if n:
                    tail = os.pread(fd, 8, SHM_HEADER_SIZE + (n-1)*h.n_cols*8)
                    if len(tail) != 8 or not struct.unpack("<d", tail)[0] > 0:
                        raise ValueError("INVALID_COMMITTED_TAIL " + str(path))
                counts[key].append(n)
                identities[key].append((st.st_dev,st.st_ino,h.generation))
        # A delayed scan can already see the next overflow file. A zero-row
        # suffix was not part of this minute's input. Do not seal the previous
        # part as complete until a row from the next part is actually visible.
        while len(counts[key]) > 1 and counts[key][-1] == 0:
            counts[key].pop()
            identities[key].pop()
        if len(counts[key]) < len(parts):
            paths[key] = parts[:len(counts[key])]

    def read_committed_key(key):
        # A newly created mmap can be visible just before its header/ledger.
        # Retry only this key, always at the same cut. A nonempty invalid
        # identity, wrong day or invalid prefix is never accepted.
        for delay in (.01, .03, .08, .16, .32, None):
            try:
                return read_parts(key)
            except (FileNotFoundError, ValueError, RuntimeError) as exc:
                transient = isinstance(exc, FileNotFoundError) or str(exc).startswith(
                    ("header too small:", "bad magic: 0x0000000000000000",
                     "unsupported version: 0", "CUT_LEDGER_INVALID "))
                if not transient or delay is None:
                    raise
                time.sleep(delay)
    def read_key(key):
        try:
            return read_committed_key(key)
        except (FileNotFoundError, RuntimeError, ValueError) as exc:
            if unavailable is None or not _cut_failure(exc):
                raise
            unavailable[key[0]] = str(exc)
    # Independent file descriptors; the ledger fixes each count before I/O starts.
    with ThreadPoolExecutor(max_workers=12, thread_name_prefix="cut-read") as pool:
        for _ in pool.map(read_key, wanted):
            pass
    return counts, identities


def _scan_pool_files(shm_dir: str) -> Dict:
    """scan_shm_dir + symbol 归一: shm 文件名后缀是 _XSHG/_XSHE, 而股票池/
    生产器分桶/冻结快照/store.codes 全按 .SH/.SZ 键。2026-12-17 夜用当日
    归档回放实锤: 不转换则池交集恒为空 → 启动即"无票可产"退出, v2 链路全灭。
    非沪深后缀(如北交所)静默跳过 —— 生产器分桶本就不支持。"""
    from minute_store import symbol

    from quant_platform.data.native_shm_reader import scan_shm_dir

    out: Dict = {}
    for (c, k), v in scan_shm_dir(shm_dir).items():
        try:
            out[(symbol(c), k)] = v
        except ValueError:
            continue
    return out


def _cut_failure(exc):
    return isinstance(exc, FileNotFoundError) or str(exc).startswith((
        "SHM_HEADER_BUSY", "MISSING_SHM_PART", "FROZEN_SHM_CHANGED ", "CUT_INCOMPLETE ",
        "CUT_LEDGER_INVALID ", "BAD_SHM_HEADER", "BAD_CUTOFF_COUNT",
        "INVALID_COMMITTED_TAIL ", "header too small:", "bad magic: 0x0000000000000000",
        "unsupported version: 0"))


def _boundary_snapshot(shm_dir: str, wanted_codes, day, label, unavailable=None) -> tuple:
    """边界时刻取完整文件集 + 各文件已提交行数。

    开盘换档/部件滚动会造成毫秒级文件瞬失(2026-12-18 09:31:00.5 实锤:
    000001.SZ tick 扫描缺失 → freeze KeyError → 旧版本会话终止)。
    有界重扫等待补齐(10 次 × ~50ms, 远小于分钟预算); 仍缺则记录缺少的分片并拒绝冻结。"""
    from quant_platform.data.native_shm_reader import KIND_DEAL, KIND_ORDER, KIND_TICK

    wanted = {(c, k) for c in wanted_codes for k in (KIND_TICK, KIND_ORDER, KIND_DEAL)}
    files = _scan_pool_files(shm_dir)
    for _ in range(10):
        if wanted <= files.keys():
            break
        time.sleep(0.05)
        files = _scan_pool_files(shm_dir)
    if not wanted <= files.keys():
        if unavailable is None:
            raise RuntimeError("MISSING_SHM_PART " + repr(sorted(wanted - files.keys())[:5]))
        for code, kind in sorted(wanted - files.keys()):
            unavailable[code] = f"MISSING_SHM_PART kind={kind}"
        wanted = {key for key in wanted if key[0] not in unavailable}
    # counts 键必须是 (code,kind) 元组 —— 2026-12-18 双实锤(09:31 生产 + pod 内
    # 实时路径): 传裸代码字符串集合给 _boundary_counts, `key not in wanted` 永假,
    # counts 恒空 → freeze 秒 KeyError。补跑路径(推导计数, 元组键)15/15 全绿对照。
    if unavailable is None:
        return (files, *_boundary_counts(files, wanted, day, label))
    return (files, *_boundary_counts(files, wanted, day, label, unavailable))


def _publish_v2_window(store, labels, live_root: Path, day: str, start: str, stop: str) -> None:
    """[start, stop) 窗口 → eileen v2 增量 parquet(列投影 + 原子重命名)。

    分钟文件是 Arrow IPC(MinuteStore 用 pa.ipc.new_file 写) —— 读必须走
    pa.ipc.open_file, 用 parquet 读 09:45 首次窗口发布即 ArrowInvalid
    (2026-12-17 夜归档回放实锤); 产出仍写 parquet(PublishedWindows.read_v2
    用 pd.read_parquet 消费)。"""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from ..inference.eileen import INPUT_CONFIG

    v2cols = list(INPUT_CONFIG["v2"])
    start_ts, stop_ts = _stamp(day, start), _stamp(day, stop)
    parts = []
    partial = {}
    for label in labels:
        ts = _stamp(day, label)
        if start_ts <= ts < stop_ts:
            f = store.file(label)
            if not f.is_file():
                raise RuntimeError(f"v2 窗口缺分钟 {label}({f})")
            minute = pa.ipc.open_file(f).read_all()
            store._check(minute, label)
            if minute.num_rows != len(store.codes):
                failed = json.loads(minute.schema.metadata[b"minagg.failed"])
                partial[label] = sorted(failed)
                if {c[-2:] for c in store.codes} != set(minute["exchange"].to_pylist()):
                    raise RuntimeError("V2_MISSING_EXCHANGE " + label)
                minute = minute.replace_schema_metadata(None)
            parts.append(minute.select(v2cols))
    if not parts:
        raise RuntimeError(f"v2 窗口空 [{start},{stop})")
    table = pa_concat(parts)
    if partial:
        logger.warning("[minagg-stream] PARTIAL_WINDOW day=%s stop=%s failures=%s", day, stop, partial)
        table = table.replace_schema_metadata({b"minagg.failed_by_label": json.dumps(partial).encode()})
    out_dir = live_root / day / "v2"
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"{start}_{stop}.parquet"
    tmp = final.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp)
    os.replace(tmp, final)
    logger.info("[minagg-stream] v2 窗口 %s_%s 发布: %d 行 -> %s",
                start, stop, table.num_rows, final.name)


def pa_concat(tables):
    import pyarrow as pa

    if len(tables) == 1:
        return tables[0]
    return pa.concat_tables(tables)


def _publish_v1_snapshot(day: str, snap: str, live_root: Path, *, cancel=None) -> None:
    """引擎分钟 F_ 产出 → eileen v1 快照 parquet(TradingDay/Time/ID_QI + F_ 列)。

    引擎在 snap+~2s 写 {td}_{snap}.csv; 最多等 90s, 缺失告警跳过。"""
    src = Path(_env("FACTOR_OUTPUT_PATH", "/data/factors")) / f"{day}_{snap}.csv"
    # 40s 不够 14:50 档: 该分钟引擎日频计算(145000_daily)+分钟+position 三线
    # 叠加, 分钟 CSV 实测拖到 +70s 落盘, 40s 等待以十几秒之差错过 → v1 缺失
    # → 14:52 档位必挂(2026-12-21 实锤)。90s 仍在 1450 档位触发(snap+120s)前收口。
    # The writer publishes a completion marker for the exact CSV bytes.
    import hashlib
    marker = src.with_suffix(".csv.ready")
    deadline = time.monotonic() + 90
    while True:
        if cancel is not None and cancel.is_set():
            return
        if marker.is_file() and src.is_file():
            meta = json.loads(marker.read_bytes())
            with src.open("rb") as fd:
                if hashlib.file_digest(fd,"sha256").hexdigest() == meta["sha256"]:
                    fd.seek(0)
                    df = pd.read_csv(fd)
                    if not len(df) or len(df) != meta["rows"]:
                        raise ValueError("V1_INCOMPLETE " + snap)
                    break
        if time.monotonic() >= deadline:
            raise RuntimeError("V1_SOURCE_NOT_READY " + str(src))
        time.sleep(.25)
    df["ID_QI"] = df["ID_QI"].astype(str).str.split(".").str[0].str.zfill(6)
    if not df["ID_QI"].is_unique:
        raise ValueError("V1_DUPLICATE_ID " + snap)
    df["TradingDay"] = int(day)
    df["Time"] = int(snap[:4])
    out_dir = live_root / day / "v1"
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"{snap}.parquet"
    tmp = final.with_suffix(".parquet.tmp")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, final)
    logger.info("[minagg-stream] v1 快照 %s 发布: %d 行 -> %s", snap, len(df), final.name)


def _initial_last_stop(first: str, labels, store=None) -> str:
    """Legacy minute-file query. Never used as the publication cursor in RC6."""
    if store is None:
        return "000000"
    for s in reversed(SNAP_STOPS):
        if store.file(s).is_file():
            return s
    return "000000"


def _shm_retry(fn, *args, attempts: int = 4, base_sleep: float = 0.1, last_partial=None, **kwargs):
    """Retry transient header reads with the same cutoff. Never take later counts."""
    for i in range(attempts):
        try:
            if last_partial is not None and i == attempts - 1:
                kwargs["unavailable"] = last_partial
            return fn(*args, **kwargs)
        except (FileNotFoundError, RuntimeError, ValueError) as exc:
            retryable = (_cut_failure(exc) if last_partial is not None else
                         isinstance(exc, FileNotFoundError) or str(exc).startswith(("SHM_HEADER_BUSY", "MISSING_SHM_PART")))
            if not retryable or i == attempts - 1:
                raise
            logger.warning("[minagg-stream] SHM_REOPEN attempt=%d error=%s", i+1, exc)
            time.sleep(base_sleep * (i + 1))


def _set_pdeathsig() -> bool:
    """prctl(PR_SET_PDEATHSIG, SIGKILL): 父进程死(含 kill -9)时内核回收本进程。"""
    try:
        import ctypes

        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        PR_SET_PDEATHSIG, SIGKILL = 1, 9
        if libc.prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0) != 0:
            return False
        # 竞态兜底: prctl 生效前父已死(getppid 已被接管)则立即自杀
        if os.getppid() == 1:
            os.kill(os.getpid(), signal.SIGKILL)
        return True
    except Exception:
        return False


def _install_worker_pdeathsig() -> None:
    """For fork-based tooling only. The RC6 producer uses spawn.

    12-23 僵尸群 = kill -9 驱动主进程后 40 个 fork worker 存活抢 shm。
    fork 子进程不重导入本模块(模块级武装无效), patch multiprocessing
    内部 _bootstrap 在 3.11 实测拦截不到且导致 worker 早死 —— 改用
    Python 官方原语 os.register_at_fork(after_in_child=...): 任何 fork
    子进程内、任何目标代码前执行 prctl, 版本无关, 不动 vendor 一行。
    本模块只被驱动导入, 注册影响面封闭在该进程树内。
    """
    try:
        if getattr(_install_worker_pdeathsig, "_installed", False):
            return
        os.register_at_fork(after_in_child=_set_pdeathsig)
        _install_worker_pdeathsig._installed = True
    except Exception:
        logger.debug("register_at_fork pdeathsig failed", exc_info=True)


def _arm_spawn_pdeathsig() -> bool:
    """CLI spawn replays the main module before parent_process() is available."""
    if __name__ != "__mp_main__" or sys.platform != "linux":
        return False
    expected = os.environ.get("_MINAGG_OWNER_PID")
    if not expected:
        return False
    if not _set_pdeathsig() or str(os.getppid()) != expected:
        raise RuntimeError(f"MINAGG_PARENT_BIND_FAILED pid={os.getpid()} "
                           f"expected={expected} actual={os.getppid()}")
    return True


def _kill_group_peers() -> int:
    """SIGKILL 同进程组内除自身外的全部进程(worker 收割兜底)。

    Linux /proc 遍历实现(容器内可用), 其他平台 no-op。供 main() 的所有
    退出路径调用: Producer 异常时 __exit__ 的 join 可能因 worker 楔死而不
    返回, 这里保证主进程退出前同组 worker 全部被杀, 不留资源占用。
    """
    me, pgid, n = os.getpid(), os.getpgrp(), 0
    try:
        entries = os.listdir("/proc")
    except OSError:
        return 0
    for name in entries:
        if not name.isdigit():
            continue
        pid = int(name)
        if pid == me:
            continue
        try:
            if os.getpgid(pid) == pgid:
                os.kill(pid, signal.SIGKILL)
                n += 1
        except OSError:
            continue
    return n


def _install_exit_reaper() -> None:
    """SIGTERM/SIGINT/SIGHUP → 收割同组后立即退出(不等 worker join)。"""
    def _reap_and_exit(signum, _frame):
        n = _kill_group_peers()
        try:
            logger.warning("[minagg-stream] 信号 %d: 收割同组 %d 进程后退出",
                           signum, n)
        finally:
            os._exit(128 + signum)

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        try:
            signal.signal(sig, _reap_and_exit)
        except (ValueError, OSError):
            pass


def _acquire_instance_lock(root: Path):
    """单实例 flock; 返回持有的 fd 或 None(已有实例在跑)。

    锁文件在 MINAGG_STREAM_ROOT 根, 进程退出(含 kill -9)内核自动释放,
    无陈锁问题 —— 崩溃后直接重拉即可。双实例并跑会互相踩 shm 换代与
    store 快照(2026-12-23 13:00 僵尸群互踩的直接诱因), 必须就地拒绝。
    """
    import fcntl

    root.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(root / ".driver.lock"), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    os.ftruncate(fd, 0)
    os.write(fd, str(os.getpid()).encode())
    return fd


# fork hook and CLI spawn entry are separate paths.
_install_worker_pdeathsig()
_arm_spawn_pdeathsig()


def _main_session() -> int:
    logging.basicConfig(level=_env("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    day = _env("TRADING_DAY") or datetime.now(TZ).strftime("%Y%m%d")
    shm_dir = _env("NATIVE_SHM_DIR", "/data/quant/shm")
    root = Path(_env("MINAGG_STREAM_ROOT", "/data/quant/minagg-stream"))
    # 默认必须与 eileen_shadow wrapper 的推导默认一致(work_dir=/data/factors/
    # eileen-shadow → live_windows), 否则 pod 未显式设 EILEEN_LIVE_WINDOWS 时
    # 两边各写各的默认路径, 档位读窗口 FileNotFoundError(2026-12-21 09:47/
    # 10:32 实锤; 测试/彩排环境因总是显式设 env 而从未暴露)。
    live_root = Path(_env("EILEEN_LIVE_WINDOWS",
                          "/data/factors/eileen-shadow/live_windows"))
    workers = _env_int("MINAGG_STREAM_WORKERS", 40)

    # 独立进程组 + 信号收割: 本进程任何死法都不留 worker 僵尸。
    # 必须在单实例锁之前 —— 锁拒绝路径的退出收割只允许落在自己的空组里;
    # 若先锁后 setsid, 被拒实例仍留在启动者(entrypoint)的进程组, 组杀会
    # 误杀引擎(dev 节点重放测试实锤: 被拒实例收割了同组的 timeout 监护)。
    try:
        os.setsid()
    except OSError:
        pass  # 已是会话组长(如被重启脚本 setsid 过)
    if os.getsid(0) != os.getpid() or os.getpgrp() != os.getpid():
        raise RuntimeError("MINAGG_SESSION_NOT_ISOLATED")
    _install_exit_reaper()
    os.environ["_MINAGG_OWNER_PID"] = str(os.getpid())

    # 单实例: 已有驱动在跑就拒绝启动(flock 随进程死亡自动释放)
    lock_fd = _acquire_instance_lock(root)
    if lock_fd is None:
        _alert("[minagg-stream] 拒绝启动: 已有实例在跑",
               f"{day}: {root}/.driver.lock 被持有 —— 禁止双驱动并跑(会互踩 shm/快照), "
               f"如确认无实例请查 /proc 后清理")
        logger.error("[minagg-stream] 单实例锁被占, 退出")
        return 2

    # 资源让位(2026-12-23 教训: 14:50 驱动冻结/产出与老链路最重的
    # daily_position 同秒叠加, 尾盘调仓被拖 11 分钟): 驱动全树降 CPU 优先级,
    # nice 随 fork+exec 继承覆盖全部 worker —— 任何争抢下老链路必赢, 代价只是
    # 重负载时新因子分钟慢若干秒(可补录)。冻结时刻是 T+481ms 可见性契约,
    # 不能挪; 让优先级是结构性保证, 与驱动在干什么无关。
    try:
        nice = _env_int("MINAGG_STREAM_NICE", 15)
        if nice > 0:
            os.nice(nice)
            logger.info("[minagg-stream] CPU 优先级让位: nice +%d(老链路争抢时必赢)",
                        nice)
    except OSError:
        logger.warning("[minagg-stream] 降优先级失败, 继续原优先级", exc_info=True)

    _setup_bundle()
    from minute_store import LABELS, MinuteStore  # noqa: E402  (bundle 目录)
    from quant_platform.data.native_shm_reader import KIND_DEAL, KIND_ORDER, KIND_TICK

    # Reuse the immutable session locally. No new pool lookup or fresh SHM
    # intersection is allowed to change membership during recovery.
    recovering = (root / day / "universe.json").is_file()
    if recovering:
        store = MinuteStore(str(root), day, None)
        logger.info("[minagg-stream] resume %s stocks=%d", day, len(store.codes))
    else:
        pool, pool_day = _pool_codes(day)
        logger.info("[minagg-stream] %s stocks=%d pool_day=%s workers=%d",
                    day, len(pool), pool_day, workers)
    now = _now()
    due = [l for l in LABELS if _stamp(day, l) + pd.Timedelta(milliseconds=481) > now]
    first = due[0] if due else None
    history = LABELS[:LABELS.index(first)] if first else LABELS
    pending = []
    if recovering:
        for l in history:
            if store.file(l).exists():
                continue
            if (root/day/"snapshots"/(l+".json")).is_file():
                pending.append(l)
            elif (root/day/"capturing"/(l+".json")).is_file():
                pending.append(l)
        logger.info("[minagg-stream] resume pending=%s next=%s", pending, first)
    else:
        if not due:
            logger.info("[minagg-stream] no remaining labels")
            return 0
        # 等到首分钟边界(+481ms, RC2 契约: counts 冻结时刻=可见性严格上界)并裁池
        target = _stamp(day, first) + pd.Timedelta(milliseconds=481)
        while True:
            wait = (target - _now()).total_seconds()
            if wait <= 0:
                break
            time.sleep(min(wait, 5.0))
        files = _scan_pool_files(shm_dir)
        have = {c for (c, k) in files if k == KIND_TICK}
        wanted_kinds = (KIND_TICK, KIND_ORDER, KIND_DEAL)
        codes = [c for c in pool if c in have and
                 all((c, k) in files for k in wanted_kinds)]
        dropped = len(pool) - len(codes)
        if dropped:
            logger.warning("[minagg-stream] 池裁剪: %d -> %d(缺 shm 文件 %d 只)",
                           len(pool), len(codes), dropped)
        if not codes:
            _alert("[minagg-stream] 无票可产", f"{day}: shm 扫描与池交集为空")
            return 1

        store = MinuteStore(str(root), day, codes)
    live_root.mkdir(parents=True, exist_ok=True)

    import stream_producer as runtime
    from stream_producer import Producer  # noqa: E402

    from concurrent.futures import ThreadPoolExecutor
    from queue import Queue
    from threading import Event, Thread
    from freeze import record_frozen
    from minute_store import put_json

    # Dedicated capture is independent of process startup, compute and both publishers.
    # Only immutable snapshots go into the queue, never references to the live reader.
    events, stopped = Queue(), Event()
    failures = []
    cancel_publish = Event()
    def capture():
        try:
            for label in [*pending, *due]:
                if stopped.is_set():
                    return
                replay = label in pending
                if replay and (root/day/"snapshots"/(label+".json")).is_file():
                    logger.info("[minagg-stream] %s stage=resume_frozen", label)
                    events.put(("ready", label))
                    continue
                boundary = _stamp(day, label) + pd.Timedelta(milliseconds=481)
                while not stopped.is_set():
                    wait = (boundary - _now()).total_seconds()
                    if wait <= 0:
                        break
                    stopped.wait(min(wait, 2.0))
                if stopped.is_set():
                    return
                if not replay and _paused():
                    logger.warning("[minagg-stream] PAUSED label=%s", label)
                    events.put(("skip", label))
                    continue
                logger.info("[minagg-stream] pid=%d label=%s stage=boundary", os.getpid(), label)
                # If interrupted before the immutable snapshot is linked, only
                # an explicitly started, unpaused cut can be retried on restart.
                if not replay:
                    put_json(root/day/"capturing"/(label+".json"), {"day":day,"label":label})
                try:
                    unavailable = {}
                    files, counts, ids = _shm_retry(
                        _boundary_snapshot, shm_dir, set(store.codes), day, label, last_partial=unavailable)
                    logger.info("[minagg-stream] label=%s stage=freeze", label)
                    _shm_retry(record_frozen, store, label, files, counts=counts, identities=ids,
                               last_partial=unavailable, **({"unavailable": unavailable} if unavailable else {}))
                except (FileNotFoundError, RuntimeError, ValueError) as exc:
                    if not _cut_failure(exc):
                        raise
                    # Retain capturing/<label>.json. No fallback to current counts.
                    logger.exception("[minagg-stream] CUT_BLOCKED day=%s label=%s", day, label)
                    events.put(("blocked_cut", (label, str(exc))))
                    continue
                logger.info("[minagg-stream] label=%s stage=frozen lag=%.3fs",
                            label, (_now()-boundary).total_seconds())
                events.put(("ready", label))
        except BaseException as exc:
            logger.exception("[minagg-stream] capture failed day=%s label=%s", day, label)
            events.put(("error", (label,exc)))
        finally:
            events.put(("end", None))

    def publish(kind, label):
        try:
            if kind == "v1":
                final = live_root / day / kind / f"{label}.parquet"
                if not final.is_file():
                    _publish_v1_snapshot(day, label, live_root, cancel=cancel_publish)
            else:
                i = SNAP_STOPS.index(label)
                start = SNAP_STOPS[i-1] if i else "000000"
                final = live_root / day / kind / f"{start}_{label}.parquet"
                if not final.is_file():
                    _publish_v2_window(store, LABELS, live_root, day, start, label)
            if not final.is_file():
                raise RuntimeError(f"WINDOW_NOT_PUBLISHED {final}")
        except Exception as exc:
            failures.append((kind,label))
            logger.exception("[minagg-stream] %s window failed %s", kind, label)
            _alert("[minagg-stream] 窗口发布失败", f"{day} {kind} {label}: {exc!s}"[:256])

    producer = None
    children = ()
    skipped = []
    reader = Thread(target=capture, name="minagg-freeze", daemon=True)
    reader.start()
    with ThreadPoolExecutor(1, thread_name_prefix="v1") as v1, \
            ThreadPoolExecutor(1, thread_name_prefix="v2") as v2:
        try:
            # A minute file alone is not evidence of publication. Recheck actual artifacts.
            previous = None
            for snap in SNAP_STOPS:
                if snap in history and snap not in pending and store.file(snap).is_file():
                    v2.submit(publish, "v2", snap)
                    if snap in V1_STOPS:
                        v1.submit(publish, "v1", snap)
            while True:
                kind, value = events.get()
                if kind == "end":
                    break
                if kind == "error":
                    label, exc = value
                    raise exc
                if kind == "blocked_cut":
                    label, reason = value
                    failures.append(("freeze", label))
                    _alert("[minagg-stream] 冻结失败，保留缺口", f"{day} {label}: {reason}"[:256])
                    # V2 uses [start,stop). A missing stop itself is outside this window.
                    if label in SNAP_STOPS:
                        if label in V1_STOPS:
                            v1.submit(publish, "v1", label)
                        v2.submit(publish, "v2", label)
                    continue
                label = value
                if kind == "skip":
                    skipped.append(label)
                    if producer is not None:
                        producer.close()
                        producer = None
                        children = ()
                    continue
                if producer is not None and LABELS.index(label) != LABELS.index(previous)+1:
                    producer.close()
                    producer = None
                    children = ()
                if label in V1_STOPS:
                    v1.submit(publish, "v1", label)
                if producer is None:
                    producer = Producer(store, workers=workers)
                    children = tuple(producer.workers)
                    logger.info("[minagg-stream] pid=%d bundle=%s workers=%s", os.getpid(),
                                sys.modules[Producer.__module__].__file__, [w.pid for w in children])
                logger.info("[minagg-stream] label=%s stage=produce backlog=%d", label, events.qsize())
                try:
                    stats = producer.produce(label)
                except runtime.FrozenMinuteBlocked as exc:
                    # All workers replied. Keep their state and continue with the next label.
                    previous = label
                    failures.append(("minute", label))
                    logger.error("[minagg-stream] %s day=%s stocks=%s", exc, day, exc.failed)
                    _alert("[minagg-stream] 单股重建失败，本分钟未发布", f"{day} {exc}"[:256])
                    if label in SNAP_STOPS:
                        v2.submit(publish, "v2", label)
                    continue
                previous = label
                if stats.get("failed_stocks"):
                    missing = sorted(stats["failed_stocks"])
                    _alert("[minagg-stream] 缺行发布", f"{day} {label} 缺 {len(missing)} 只 {missing}")
                logger.info("[minagg-stream] %s 产出 %.3fs workers=%s compute=%.3fs",
                            label, stats["seconds"],stats["workers"],stats["compute"])
                if label in SNAP_STOPS:
                    v2.submit(publish, "v2", label)
        except BaseException as exc:
            logger.exception("[minagg-stream] pid=%d label=%s worker_status=%s",
                             os.getpid(), locals().get("label",first),
                             [(w.pid,w.exitcode) for w in children])
            stopped.set()
            cancel_publish.set()
            _alert("[minagg-stream] 生产失败", f"{day}: {exc!s}"[:256])
            return 1
        finally:
            stopped.set()
            if producer is not None:
                producer.close()
            reader.join(timeout=2)
    if failures or skipped:
        logger.warning("[minagg-stream] %s partial skipped=%s failed_windows=%s", day, skipped, failures)
        return 1 if failures else 0
    logger.info("[minagg-stream] %s 全天完成", day)
    return 0


def main() -> int:
    """入口: 会话结束(任何返回路径/异常)后统一收割同组 worker, 不留僵尸。"""
    try:
        rc = _main_session()
    except BaseException:
        if os.getsid(0) == os.getpid() == os.getpgrp():
            _kill_group_peers()
        raise
    reaped = _kill_group_peers()
    if reaped:
        logger.info("[minagg-stream] 退出前收割同组残留 worker %d 个", reaped)
    return rc


if __name__ == "__main__":
    owner = os.environ.pop("_MINAGG_LAUNCHER_PID", None)
    if owner and sys.platform == "linux":
        if not _set_pdeathsig() or str(os.getppid()) != owner:
            raise RuntimeError("MINAGG_LAUNCHER_GONE")
    raise SystemExit(main())
