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
SNAP_STOPS = ("094500", "103000", "113000", "133000", "145000")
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
    """剥掉"行数已计但数据未落地"的尾部行(2026-12-18 竞态实锤: 增量行 Time 读 0)。

    采集器先加 row_count 后写数据 —— 只读最后一行 Time(8B pread), 为 0 即未
    可见, 最多剥 8 行。只少不多: 被剥行下个标签自然补上(晚馈旧行按自身 Time
    分桶正确, 补跑路径 15/15 已证), 恰是 freeze 契约的"已提交行数"语义。
    根治待采集器侧改数据先于计数(另立 C++ 修复)。"""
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


def _boundary_counts(paths, wanted) -> Dict:
    """+481ms 边界即时读各 shm 文件已提交行数(record_frozen 的 counts 入参)。

    只读 64 字节头(+尾部未落地行 8B 复核), 15k 文件一次 <1s;
    record_frozen 内部还会复核头一致性。"""
    from quant_platform.data.native_shm_reader import NativeShmHeader, SHM_HEADER_SIZE

    counts: Dict[tuple, list] = {}
    for key, val in paths.items():
        if key not in wanted:
            continue
        parts = val if isinstance(val, (list, tuple)) else [val]
        ns = []
        for p in parts:
            with open(p, "rb") as f:
                head = os.pread(f.fileno(), SHM_HEADER_SIZE, 0)
                ns.append(_committed_rows(f, NativeShmHeader(head)))
        counts[key] = ns
    return counts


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


def _boundary_snapshot(shm_dir: str, wanted_codes) -> tuple:
    """边界时刻取完整文件集 + 各文件已提交行数。

    开盘换档/部件滚动会造成毫秒级文件瞬失(2026-12-18 09:31:00.5 实锤:
    000001.SZ tick 扫描缺失 → freeze KeyError → 按契约全会话终止)。
    有界重扫等待补齐(10 次 × ~50ms, 远小于分钟预算); 仍缺则原样返回,
    由 record_frozen 按契约报错终结会话。"""
    from quant_platform.data.native_shm_reader import KIND_DEAL, KIND_ORDER, KIND_TICK

    wanted = {(c, k) for c in wanted_codes for k in (KIND_TICK, KIND_ORDER, KIND_DEAL)}
    files = _scan_pool_files(shm_dir)
    for _ in range(10):
        if wanted <= files.keys():
            break
        time.sleep(0.05)
        files = _scan_pool_files(shm_dir)
    # counts 键必须是 (code,kind) 元组 —— 2026-12-18 双实锤(09:31 生产 + pod 内
    # 实时路径): 传裸代码字符串集合给 _boundary_counts, `key not in wanted` 永假,
    # counts 恒空 → freeze 秒 KeyError。补跑路径(推导计数, 元组键)15/15 全绿对照。
    return files, _boundary_counts(files, wanted)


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
    for label in labels:
        ts = _stamp(day, label)
        if start_ts <= ts < stop_ts:
            f = store.file(label)
            if not f.is_file():
                raise RuntimeError(f"v2 窗口缺分钟 {label}({f})")
            parts.append(pa.ipc.open_file(f).read_all().select(v2cols))
    if not parts:
        raise RuntimeError(f"v2 窗口空 [{start},{stop})")
    table = pa_concat(parts)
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


def _publish_v1_snapshot(day: str, snap: str, live_root: Path) -> None:
    """引擎分钟 F_ 产出 → eileen v1 快照 parquet(TradingDay/Time/ID_QI + F_ 列)。

    引擎在 snap+~2s 写 {td}_{snap}.csv; 最多等 90s, 缺失告警跳过。"""
    src = Path(_env("FACTOR_OUTPUT_PATH", "/data/factors")) / f"{day}_{snap}.csv"
    # 40s 不够 14:50 档: 该分钟引擎日频计算(145000_daily)+分钟+position 三线
    # 叠加, 分钟 CSV 实测拖到 +70s 落盘, 40s 等待以十几秒之差错过 → v1 缺失
    # → 14:52 档位必挂(2026-12-21 实锤)。90s 仍在 1450 档位触发(snap+120s)前收口。
    deadline = time.time() + 90
    while not src.is_file() and time.time() < deadline:
        time.sleep(1.0)
    if not src.is_file():
        _alert("[minagg-stream] v1 快照缺失", f"{day} {snap}: 引擎分钟产出未落盘 {src}")
        return
    df = pd.read_csv(src)
    df["ID_QI"] = df["ID_QI"].astype(str).str.split(".").str[0].str.zfill(6)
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
    """本会话首个窗口起点 = 磁盘上已有分钟文件的最近档位(前一会话所产)。

    正常早启动(无任何档位分钟): "000000", 全天窗口完整 —— 行为与旧版一致。
    盘中重启: 旧版锚定"本会话首产分钟"(如 101000), 会发布 101000_103000
    这类错名窗口 —— 会话侧按 {前档}_{档} 约定永远找不到 094500_103000
    (2026-12-22 10:32 实锤, 当时靠看门狗重命名纠正)。改为锚定 store 里已
    存在的最近档位分钟: 文件名协议不破; 重启死窗口期间缺的中间分钟由诚实
    补数(Time 计数回填)补齐后窗口才发布, 补不齐就持续告警 —— 名字永远
    正确。极早重启(有早间分钟但尚无任何档位)仍从 000000 起。"""
    if store is None:
        return "000000"
    for s in reversed(SNAP_STOPS):
        if store.file(s).is_file():
            return s
    return "000000"


def _shm_retry(fn, *args, attempts: int = 4, base_sleep: float = 0.1, **kwargs):
    """freeze.record_frozen 的换代竞态重试(调用层, 不改 vendor)。

    包内 _header 一致性重试只有 10×10µs=100µs, 撞上采集器写突发(换代翻转
    持续 ms 级)就 SHM_HEADER_BUSY, 按契约整个会话终止(2026-12-22 09:35
    实锤)。record_frozen 在快照原子落盘(put_json)前无任何副作用且幂等 →
    同参数整次重试安全; 退避预算 0.1+0.2+0.3s << 分钟产出耗时(~15s)。
    其他 RuntimeError 原样上抛(仍走既有告警退出路径)。"""
    for i in range(attempts):
        try:
            return fn(*args, **kwargs)
        except RuntimeError as exc:
            if "SHM_HEADER_BUSY" not in str(exc):
                raise
            if i == attempts - 1:
                raise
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
    """vendor worker(fork 模式, dev 节点重放实测)的内核级父子绑定。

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
    """spawn 语义下本进程若为 spawn 子进程, 直接武装(兼容 backfill 脚本)。"""
    try:
        from multiprocessing.spawn import get_parent_process

        if get_parent_process() is None:
            return False  # 主进程: 不绑定
        return _set_pdeathsig()
    except Exception:
        return False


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


# 模块级武装: fork/spawn worker 全覆盖(bootstrap patch) + spawn 自身直武装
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
    _install_exit_reaper()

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

    pool, pool_day = _pool_codes(day)
    logger.info("[minagg-stream] %s 启动: 池 %d 只(基于 %s daily_basic), workers=%d",
                day, len(pool), pool_day, workers)

    # 首个可生产分钟: 启动晚于当分钟的从下一分钟开始(严禁事后行数重建可见性)
    now = _now()
    due = [l for l in LABELS if _stamp(day, l) + pd.Timedelta(milliseconds=481) > now]
    if not due:
        logger.info("[minagg-stream] 今日无剩余可生产分钟(已过 %s), 退出", LABELS[-1])
        return 0
    first = due[0]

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

    root.mkdir(parents=True, exist_ok=True)
    live_root.mkdir(parents=True, exist_ok=True)
    # 当日已存在会话(盘中进程崩溃后重启): 沿用已冻结宇宙。universe.json 是
    # 当日不可变文件, 重启时重新裁池(此刻 shm 覆盖面与早盘不同)会撞
    # IMMUTABLE_INPUT_CONFLICT(2026-12-21 实锤); 传 None 即恢复模式。
    if (Path(root) / day / "universe.json").is_file():
        store = MinuteStore(str(root), day, None)
        logger.info("[minagg-stream] 恢复当日会话: 沿用 universe.json, 宇宙 %d 只",
                    len(store.codes))
    else:
        store = MinuteStore(str(root), day, codes)

    from stream_producer import Producer  # noqa: E402

    last_stop = _initial_last_stop(first, LABELS, store)
    if last_stop != "000000":
        logger.warning("[minagg-stream] 盘中启动恢复: 首产分钟 %s, 窗口自 %s 起发"
                       "(缺的中间分钟待补数后才能发布)", first, last_stop)
    with Producer(store, workers=workers) as producer:
        for label in LABELS[LABELS.index(first):]:
            if _paused():
                logger.info("[minagg-stream] 暂停开关生效, 跳过 %s", label)
                continue
            boundary = _stamp(day, label) + pd.Timedelta(milliseconds=481)
            while True:
                wait = (boundary - _now()).total_seconds()
                if wait <= 0:
                    break
                time.sleep(min(wait, 2.0))
            t0 = time.monotonic()
            files, counts = _boundary_snapshot(shm_dir, set(store.codes))
            from freeze import record_frozen

            try:
                _shm_retry(record_frozen, store, label, files, counts=counts)
                stats = producer.produce(label)
            except BaseException as exc:  # 一个 worker 错即关全会话(契约)
                _alert("[minagg-stream] 生产失败, 会话终止",
                       f"{day} {label}: {type(exc).__name__}: {str(exc)[:200]} —— "
                       f"eileen 盘中档将无 v2 增量; 老链路不受影响")
                logger.exception("[minagg-stream] produce %s 失败", label)
                return 1
            logger.info("[minagg-stream] %s 产出 %.1fs: %s", label,
                        time.monotonic() - t0,
                        {k: stats[k] for k in ("workers", "seconds", "compute") if k in stats}
                        if isinstance(stats, dict) else stats)
            if label in SNAP_STOPS:
                try:
                    _publish_v2_window(store, LABELS, live_root, day, last_stop, label)
                    _publish_v1_snapshot(day, label, live_root)
                    last_stop = label
                except BaseException as exc:
                    _alert("[minagg-stream] 窗口发布失败",
                           f"{day} {label}: {type(exc).__name__}: {str(exc)[:200]}")
                    logger.exception("[minagg-stream] 窗口发布 %s 失败", label)
    logger.info("[minagg-stream] %s 全天完成", day)
    return 0


def main() -> int:
    """入口: 会话结束(任何返回路径/异常)后统一收割同组 worker, 不留僵尸。"""
    try:
        rc = _main_session()
    except BaseException:
        _kill_group_peers()
        raise
    reaped = _kill_group_peers()
    if reaped:
        logger.info("[minagg-stream] 退出前收割同组残留 worker %d 个", reaped)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
