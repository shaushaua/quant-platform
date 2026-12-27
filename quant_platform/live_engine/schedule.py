# -*- coding: utf-8 -*-
"""
Computation schedules for NativeEngine.

Defines when and how factor computation is triggered — minute-level interval
or time-based triggers (e.g. daily at 15:10).

The engine reads COMPUTE_SCHEDULES env var and builds the active schedule list.
The factor_calculation function is the same regardless of schedule.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional, Set, Tuple
import logging
import os

logger = logging.getLogger(__name__)


def _parse_trigger_time(raw: str, default: Tuple[int, int],
                        env_var: str) -> Tuple[int, int]:
    """Parse "HH:MM" into (H, M); fall back to default on malformed input.

    Tolerates extra parts (e.g. "14:50:00") and logs a warning on fallback so
    a typo in k8s env does not crash engine startup.
    """
    parts = raw.split(":")
    if len(parts) < 2:
        logger.warning("[schedule] %s=%r malformed (expected HH:MM); using default %02d:%02d",
                       env_var, raw, default[0], default[1])
        return default
    try:
        h, m = int(parts[0]), int(parts[1])
    except ValueError:
        logger.warning("[schedule] %s=%r non-integer; using default %02d:%02d",
                       env_var, raw, default[0], default[1])
        return default
    if not (0 <= h < 24 and 0 <= m < 60):
        logger.warning("[schedule] %s=%r out of range; using default %02d:%02d",
                       env_var, raw, default[0], default[1])
        return default
    return (h, m)


@dataclass
class ComputationSchedule:
    """A single computation frequency definition."""

    name: str                                   # "minute" | "daily" | future "hourly"
    schedule_type: str                          # "interval" | "time_trigger"

    # interval mode
    interval_seconds: int = 60
    active_hours: Tuple[Tuple[int, int], Tuple[int, int]] = ((9, 15), (15, 5))
    active_sessions: Optional[List[Tuple[Tuple[int, int], Tuple[int, int]]]] = None
    excluded_minutes: Set[Tuple[int, int]] = field(default_factory=set)

    # time_trigger mode
    trigger_times: Optional[List[Tuple[int, int]]] = None  # [(15, 10)]
    trigger_deadline: Optional[Tuple[int, int]] = None     # optional exclusive HH:MM deadline

    # behavior flags
    run_inference: bool = True
    is_daily_result: bool = False               # result becomes next day's prev_day
    use_daily_factor_module: bool = False       # select daily_factor_module + all stocks + single-code call + end_time=''
    result_label: str = ""                      # storage label (csv/oss key); empty -> end_time
    skip_factor_compute: bool = False           # open_position: skip shm scan + factor calc, use prev_day_factors directly

    # runtime state (managed by engine)
    _last_run_ts: float = field(default=0.0, repr=False)
    _last_run_day: str = field(default="", repr=False)

    def should_run(self, now_ts: float, now_dt: datetime,
                   trading_day: str) -> bool:
        """Return True if this schedule should fire now."""
        if self.schedule_type == "interval":
            if now_ts - self._last_run_ts < self.interval_seconds:
                return False
            h, m = now_dt.hour, now_dt.minute
            if (h, m) in self.excluded_minutes:
                return False
            now_min = h * 60 + m
            if self.active_sessions:
                return any(
                    (sh * 60 + sm) <= now_min <= (eh * 60 + em)
                    for (sh, sm), (eh, em) in self.active_sessions
                )
            (sh, sm), (eh, em) = self.active_hours
            return (sh * 60 + sm) <= now_min <= (eh * 60 + em)

        elif self.schedule_type == "time_trigger":
            if self._last_run_day == trading_day:
                return False  # already triggered today
            # Fire once the first trigger time has been reached today. Using a
            # ">=" window (rather than exact hour/minute match) tolerates the
            # main loop missing the exact minute while busy (e.g. GIL held by a
            # long minute compute); as long as the loop samples any later time
            # in the same trading_day, the daily run still fires once.
            now_sec = now_dt.hour * 3600 + now_dt.minute * 60 + now_dt.second
            if self.trigger_deadline is not None:
                dh, dm = self.trigger_deadline
                if now_sec >= dh * 3600 + dm * 60:
                    return False
            for th, tm in (self.trigger_times or []):
                if now_sec >= th * 3600 + tm * 60:
                    return True
            return False

        return False

    def mark_run(self, now_ts: float, trading_day: str) -> None:
        """Record that this schedule has fired."""
        self._last_run_ts = now_ts
        self._last_run_day = trading_day

    def unmark_run(self) -> None:
        """Roll back a mark_run() if dispatch failed.

        Restores the not-yet-run state so the schedule can fire again on the
        next main-loop tick. Without this, a failed thread start would leave
        a daily schedule permanently marked as run for the day.
        """
        self._last_run_ts = 0.0
        self._last_run_day = ""

    @property
    def end_time_label(self) -> str:
        """The end_time value passed to factor_calculation.

        minute:  actual clock HHMMSS (computed at dispatch time)
        daily:   "daily"
        """
        if self.name == "daily":
            return "daily"
        return ""  # interval — filled at dispatch with actual time


def build_schedules_from_env(factor_info: Optional[Dict] = None) -> List[ComputationSchedule]:
    """Build the active schedule list from environment variables.

    Env vars:
        COMPUTE_SCHEDULES:          comma-separated names, default "minute"
        COMPUTE_INTERVAL:           minute interval seconds, default 60
        MINUTE_SKIP_TIMES:          comma-separated HH:MM values, default empty
        DAILY_FACTOR_TRIGGER_TIME:  HH:MM, default "15:10"

    factor_info override:
        compute_interval:           strategy-defined interval (takes precedence over env)
    """
    enabled = [s.strip() for s in os.environ.get("COMPUTE_SCHEDULES", "minute").split(",")]
    # ── 实盘互锁(2026-12-25): eileen 六档实盘接线(EILEEN_LIVE_PUSH=1)后,
    # 老链路四条下单调度必须下线 —— 新老两套同时推单 = 同一账户双重调仓,
    # 是资金事故。引擎侧直接拒载, deployment env 忘了改也不会双推。
    if os.environ.get("EILEEN_LIVE_PUSH", "").strip().lower() in {"1", "true", "yes", "y", "on"}:
        from ..inference.product_registry import load_products_from_env

        _old_order = {"open_position", "daily_position", "open_precompute", "auction_fetch"}
        _old_order |= {f"{s}_{a}" for s in load_products_from_env()
                       for a in ("open", "position", "signal")}
        _dropped = sorted(set(enabled) & _old_order)
        if _dropped:
            logger.warning(
                "[schedule] EILEEN_LIVE_PUSH=1: 老链路下单调度拒载 %s —— "
                "eileen 六档实盘接管(影子层推送)", _dropped)
        enabled = [s for s in enabled if s not in _old_order]
    # factor_info.compute_interval 优先，env var 次之
    fi = factor_info or {}
    interval = int(fi.get("compute_interval", 0)) or int(os.environ.get("COMPUTE_INTERVAL", "60"))
    schedules: List[ComputationSchedule] = []

    # MINUTE_SKIP_TIMES 由 minute 与 minute_daily 共用(同一批跳过分钟)
    excluded_minutes: Set[Tuple[int, int]] = set()
    for raw in os.environ.get("MINUTE_SKIP_TIMES", "").split(","):
        raw = raw.strip()
        if not raw:
            continue
        parts = raw.split(":")
        try:
            h, m = int(parts[0]), int(parts[1])
        except (ValueError, IndexError):
            logger.warning(
                "[schedule] ignoring malformed MINUTE_SKIP_TIMES value: %r", raw)
            continue
        if not (0 <= h < 24 and 0 <= m < 60):
            logger.warning(
                "[schedule] ignoring out-of-range MINUTE_SKIP_TIMES value: %r", raw)
            continue
        excluded_minutes.add((h, m))

    if "minute" in enabled:
        # MINUTE_RUN_INFERENCE=false: keep computing factors (and syncing tick
        # state) but skip inference → no order push. Used when only daily
        # frequency orders are desired (e.g. sim day with only open_position).
        minute_run_inference = os.environ.get("MINUTE_RUN_INFERENCE", "true").lower() in {
            "1", "true", "yes", "y", "on"
        }
        schedules.append(ComputationSchedule(
            name="minute",
            schedule_type="interval",
            interval_seconds=interval,
            active_hours=((9, 15), (15, 0)),
            active_sessions=[((9, 15), (11, 30)), ((13, 0), (15, 0))],
            excluded_minutes=excluded_minutes,
            run_inference=minute_run_inference,
            is_daily_result=False,
        ))

    if "minute_daily" in enabled:
        # 第二套分钟级: 日频模块(DAILY_FACTOR_MODULE, v2)的分钟频率滚动计算。
        # 与 "minute"(老 min 模块) 每分钟各算一轮, 经 _compute_lock 自动串行。
        # 产出与 15:10 正式日频同 schema 的 F_ 特征(截至当分钟的滚动近似),
        # 落盘 daily-rolling/ 子目录 + OSS minutes-daily-feature/。
        # run_inference=False: 本阶段只算因子(先测试正确性与耗时), 交易后续接。
        interval_daily = int(os.environ.get(
            "MINUTE_DAILY_INTERVAL", str(interval)))
        schedules.append(ComputationSchedule(
            name="minute_daily",
            schedule_type="interval",
            interval_seconds=interval_daily,
            active_sessions=[((9, 15), (11, 30)), ((13, 0), (15, 0))],
            excluded_minutes=set(excluded_minutes),
            run_inference=False,
            is_daily_result=False,
            use_daily_factor_module=True,
        ))

    if "minagg" in enabled:
        # min-agg 盘中分钟因子(eileen 增强 f_ 因子, 策略 v5.12.2-live-rc1):
        # 与老分钟策略同节奏, 每分钟一档(093100-113000 + 130100-150100,
        # 缺省全网格, MINAGG_CLOCKS 可收窄), 分钟末+481ms 截点。引擎进程内
        # 顺序分批, 每批经 _compute_lock 与分钟 F_ 计算互斥(=分钟因子算完
        # 再算这批), 只算 f_ 因子不推理不下单; 上一档没算完下一档跳过。
        # ⚠ rc1 策略 ~1.1-3s/股, 池大小决定能否跟上每分钟, 见 minagg_clock.py
        # 头部容量说明。编排见 live_engine/minagg_clock.py。
        schedules.append(ComputationSchedule(
            name="minagg",
            schedule_type="interval",
            interval_seconds=interval,
            active_sessions=[((9, 31), (11, 30)), ((13, 1), (15, 1))],
            run_inference=False,
            is_daily_result=False,
        ))

    if "minagg_daily" in enabled:
        # min-agg 收盘全天档: 15:25 历史模式 [''] 算当天 241 行/只 →
        # minagg-feature/daily.parquet —— 次日 eileen 推理的 v2 前日输入
        # (接管交易员离线批的角色, 当天自产)。默认放在老 daily(15:10)之后:
        # 全市场全天档要整轮持有 _compute_lock 若干分钟, 15:02 起跑会撞上
        # 15:10 老 daily; 15:25 起跑最坏也只是排队等老 daily 放锁, 之后
        # 无任何订单敏感窗口。产物次日 09:26 才被消费, 晚十几分钟无影响。
        t = _parse_trigger_time(
            os.environ.get("MINAGG_DAILY_TRIGGER_TIME", "15:25"),
            (15, 25), "MINAGG_DAILY_TRIGGER_TIME")
        schedules.append(ComputationSchedule(
            name="minagg_daily",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=False,
            is_daily_result=False,
        ))

    if "eileen_shadow" in enabled:
        # eileen 双产品影子运行(只出仓位不推单, 2026-12-17 会话版包): 档位
        # 093000/094500/103000/130000/133000/145000, 触发=档位+延迟(缺省
        # 093000→-900s=09:15 开盘基准档(全 T-1, 盘前失败顺延重试到 09:30),
        # 145000→+120s=14:52 避开老调仓,
        # 其余 +120s)。DailyEileen 会话服务由首个 tick 启动, 后台线程自管
        # 08:45 清理 / 09:00 盘前准备(启动晚自动补做), 不与老链路
        # 09:10/09:26/09:30 抢资源; v2 增量由 minagg_stream 独立进程发布。
        # 上午会话到 11:45 覆盖 10:32 档; 下午到 15:05 覆盖 14:52 档+余量。
        # 编排见 inference/eileen_shadow.py。
        schedules.append(ComputationSchedule(
            name="eileen_shadow",
            schedule_type="interval",
            interval_seconds=interval,
            active_sessions=[((8, 55), (11, 45)), ((13, 0), (15, 5))],
            run_inference=False,
            is_daily_result=False,
        ))

    if "minagg_live_upload_am" in enabled:
        # 实盘 V2 窗口持久化·盘前档(缺省 08:52): 把数据盘 live_windows 里 T-1
        # (及更早未传的)窗口上传 OSS eileen_min_agg_live/ —— 次日早档预热
        # "实盘优先" 的第②级来源; pod 缩容/节点轮换后仍可读。幂等(已传跳过)。
        t = _parse_trigger_time(
            os.environ.get("MINAGG_LIVE_UPLOAD_AM_TIME", "08:52"),
            (8, 52), "MINAGG_LIVE_UPLOAD_AM_TIME")
        schedules.append(ComputationSchedule(
            name="minagg_live_upload_am",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=False,
            is_daily_result=False,
        ))

    if "minagg_live_upload_pm" in enabled:
        # 实盘 V2 窗口持久化·收盘档(缺省 15:25, 老 daily 15:10 后): 当天窗口
        # 传 OSS —— 下一交易日早档的 T-1 实盘因子来源(引擎自产自供, 不依赖
        # 交易员离线批)。纯上传已发布窗口, 无计算无锁。
        t = _parse_trigger_time(
            os.environ.get("MINAGG_LIVE_UPLOAD_PM_TIME", "15:25"),
            (15, 25), "MINAGG_LIVE_UPLOAD_PM_TIME")
        schedules.append(ComputationSchedule(
            name="minagg_live_upload_pm",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=False,
            is_daily_result=False,
        ))

    if "daily" in enabled:
        t = _parse_trigger_time(
            os.environ.get("DAILY_FACTOR_TRIGGER_TIME", "15:10"),
            (15, 10), "DAILY_FACTOR_TRIGGER_TIME")
        schedules.append(ComputationSchedule(
            name="daily",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=False,
            is_daily_result=True,
        ))

    if "daily_position" in enabled:
        t = _parse_trigger_time(
            os.environ.get("DAILY_POSITION_TRIGGER_TIME", "14:50"),
            (14, 50), "DAILY_POSITION_TRIGGER_TIME")
        schedules.append(ComputationSchedule(
            name="daily_position",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=True,
            is_daily_result=False,
            use_daily_factor_module=True,
            # _daily 后缀: minute 调度每分钟写 {td}_HHMMSS.csv, 14:50 槽位会
            # 与本调度同名互写(2026-11-10 亚秒竞态实锤)。日频独占
            # {td}_145000_daily.csv, 2000 的 csi2000_position 优先内存直传、
            # 落盘只认本名字。
            result_label=f"{t[0]:02d}{t[1]:02d}00_daily",
        ))

    if "open_position" in enabled:
        t = _parse_trigger_time(
            os.environ.get("OPEN_POSITION_TRIGGER_TIME", "09:30"),
            (9, 30), "OPEN_POSITION_TRIGGER_TIME")
        deadline = _parse_trigger_time(
            os.environ.get("OPEN_POSITION_TRIGGER_DEADLINE", "09:35"),
            (9, 35), "OPEN_POSITION_TRIGGER_DEADLINE")
        schedules.append(ComputationSchedule(
            name="open_position",
            schedule_type="time_trigger",
            trigger_times=[t],
            trigger_deadline=deadline,
            run_inference=True,
            is_daily_result=False,
            use_daily_factor_module=False,
            result_label=f"{t[0]:02d}{t[1]:02d}00",
            skip_factor_compute=True,
        ))

    if "open_precompute" in enabled:
        # 9:30 前预计算两产品建仓 targets(全指 _calculate_open_position_targets
        # + csi2000 T-1 因子推理): 提早算, 失败即刻飞书告警留出人工补救窗口;
        # 9:30/9:31 优先消费本进程内存缓存, 缺失回退当场重算(原行为)。
        t = _parse_trigger_time(
            os.environ.get("OPEN_POSITION_PRECOMPUTE_TRIGGER_TIME", "09:10"),
            (9, 10), "OPEN_POSITION_PRECOMPUTE_TRIGGER_TIME")
        schedules.append(ComputationSchedule(
            name="open_precompute",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=False,
            is_daily_result=False,
        ))

    if "auction_fetch" in enabled:
        # 9:26 取集合竞价价(9:25 撮合已发布, 留 1 分钟确保第三方行情
        # 刷新为今日时间戳): 对两产品 targets 判定"未持有且一字涨停",
        # 供 9:30 推单前过滤。尽力而为: 取价失败只告警不阻断,
        # 9:30 不过滤直接推(调仓优先于过滤)。
        t = _parse_trigger_time(
            os.environ.get("AUCTION_FETCH_TRIGGER_TIME", "09:26"),
            (9, 26), "AUCTION_FETCH_TRIGGER_TIME")
        schedules.append(ComputationSchedule(
            name="auction_fetch",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=False,
            is_daily_result=False,
        ))

    if "daily_basic_refresh" in enabled:
        # Post-close trigger to upload T-0 daily_basic + composition to OSS.
        # MySQL mkt_equd is written at ~15:07 (A-share close + clearing),
        # so 15:30 is the earliest safe fire time. Without this, OSS path
        # returns no T-0 rows and DailyBasicCache falls back to MySQL /
        # T-1 latest_date (see _load_daily_basic).
        t = _parse_trigger_time(
            os.environ.get("DAILY_BASIC_REFRESH_TRIGGER_TIME", "15:30"),
            (15, 30), "DAILY_BASIC_REFRESH_TRIGGER_TIME")
        schedules.append(ComputationSchedule(
            name="daily_basic_refresh",
            schedule_type="time_trigger",
            trigger_times=[t],
            run_inference=False,
            is_daily_result=False,
        ))

    # ── 外挂指数产品调度(注册表驱动, 2026-11 自 csi2000 硬编码泛化) ──
    # 调度名 = f"{slug}_{action}" — csi2000 三条调度名与泛化前逐字相同,
    # COMPUTE_SCHEDULES 无需任何改动。新产品(如 csi1000)在 INDEX_PRODUCTS
    # 注册后自动获得同名三条调度, 触发时间用 {SLUG}_*_TRIGGER_TIME 覆盖。
    from ..inference.product_registry import load_products_from_env
    for _slug, _spec in load_products_from_env().items():
        _S = _slug.upper()
        if f"{_slug}_signal" in enabled:
            # 产品独立信号: 15:12 触发(引擎 daily 因子 15:10 产出之后),
            # 产出当天 targets/orders/positions 到产品 OUT_DIR。
            # 与全指信号共用因子与模型, 池/基准/资金独立, 虚拟盘不下单。
            t = _parse_trigger_time(_spec.signal_time, (15, 12), f"{_S}_SIGNAL_TRIGGER_TIME")
            schedules.append(ComputationSchedule(
                name=f"{_slug}_signal",
                schedule_type="time_trigger",
                trigger_times=[t],
                run_inference=False,
                is_daily_result=False,
            ))

        if f"{_slug}_open" in enabled:
            # 产品实盘执行: 09:30 与全指同时推单 — targets 已由
            # open_precompute(09:10)提前算好, 涨停已由 auction_fetch(09:26)
            # 提前过滤, 09:30 只剩差额+推送(秒级), 不再需要错峰。
            t = _parse_trigger_time(_spec.open_time, (9, 30), f"{_S}_OPEN_TRIGGER_TIME")
            deadline = _parse_trigger_time(_spec.open_deadline, (9, 45), f"{_S}_OPEN_DEADLINE")
            schedules.append(ComputationSchedule(
                name=f"{_slug}_open",
                schedule_type="time_trigger",
                trigger_times=[t],
                trigger_deadline=deadline,
                run_inference=False,
                is_daily_result=False,
            ))

        if f"{_slug}_position" in enabled:
            # 产品 14:5x 盘中调仓: 默认与全指 daily_position(14:50)错峰 1 分钟
            # (多产品时各自 {SLUG}_POSITION_TRIGGER_TIME 错开, 如 14:51/14:52)。
            # 因子 = 引擎当天现算的 14:50 因子(handler 内内存直传/轮询等待
            # daily_position 产出, 不依赖 15:10 才上传的 OSS daily 因子);
            # 执行 = 与 {slug}_open 同一实盘链。
            t = _parse_trigger_time(_spec.position_time, (14, 51), f"{_S}_POSITION_TRIGGER_TIME")
            deadline = _parse_trigger_time(_spec.position_deadline, (15, 0), f"{_S}_POSITION_DEADLINE")
            schedules.append(ComputationSchedule(
                name=f"{_slug}_position",
                schedule_type="time_trigger",
                trigger_times=[t],
                trigger_deadline=deadline,
                run_inference=False,
                is_daily_result=False,
            ))

    return schedules
