"""Eileen 盘前数据准备、盘中增量接入和双产品仓位示例。"""
from __future__ import annotations

import io
import json
import os
import re
from datetime import datetime
import logging
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import RLock, Event, Thread
from time import perf_counter, sleep

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from quant_platform.inference import eileen as e

LOG = logging.getLogger("eileen.session")
CFG = e.INPUT_CONFIG
TRADE = tuple(CFG["clocks"])
SNAP = dict(zip(TRADE, CFG["snapshot_clocks"], strict=True))
PRODUCTS = tuple(CFG["position"]["benchmarks_t1"])
TZ = "Asia/Shanghai"


def check(condition, message):
    if not condition:
        raise ValueError("eileen example: " + message)


def stamp(day, clock):
    return pd.to_datetime(day + clock, format="%Y%m%d%H%M%S").tz_localize(TZ)


def shanghai(ts):
    check(pd.api.types.is_datetime64_any_dtype(ts), "TS must be datetime")
    check(not ts.isna().any(), "missing TS")
    return ts.dt.tz_localize(TZ) if ts.dt.tz is None else ts.dt.tz_convert(TZ)


def symbols(values):
    return values.map({v: e.normalize_code(v) for v in values.unique()})


def v1_snapshot(frame, day, clock, *, archive=False):
    """只允许一张当档截面。历史分片可包含其他时点。"""
    check(frame.columns.is_unique, "duplicate V1 columns")
    at = stamp(day, clock)
    keys = []
    if "datetime" in frame:
        keys.append(shanghai(pd.to_datetime(frame["datetime"], errors="raise")).eq(at))
    if "TS" in frame:
        keys.append(shanghai(frame["TS"]).eq(at))
    if "TradingDay" in frame:
        check(frame.TradingDay.astype(str).eq(day).all(), "wrong V1 day")
    check(keys or "TradingDay" in frame, "V1 requires a date")
    for name, value in (("Time", int(clock[:4])), ("end_time", int(clock))):
        if name in frame:
            keys.append(pd.to_numeric(frame[name], errors="raise").eq(value))
    check(keys and all(k.notna().all() and np.array_equal(keys[0], k) for k in keys), "missing or conflicting V1 times")
    check(archive or keys[0].all(), "V1 not the requested snapshot")
    names = CFG["v1"][2:]
    x = frame.loc[keys[0], names].copy()
    x["ID_QI"] = symbols(x.ID_QI)
    check(x.ID_QI.is_unique and (archive or len(x)), "empty or duplicate V1 snapshot")
    return x.assign(TradingDay=int(day), Time=int(clock[:4]))[CFG["v1"]]


def v2_window(frame, start, stop):
    check(frame.columns.is_unique and not frame.empty, "empty or duplicate-column V2")
    x = frame.loc[:, CFG["v2"]].copy()
    ts = shanghai(x.TS)
    check((ts.ge(start) & ts.lt(stop)).all(), f"V2 not in [{start}, {stop})")
    x["TS"] = ts
    x["ID_QI"] = symbols(x.ID_QI)
    return x


def exchange_calendar(day):
    """与平台的 A 股交易日历入口一致。也可直接传入平台已核对的交易日序列。"""
    import akshare as ak
    get = getattr(ak, "calendar_trade_date_hist_sina", None) or ak.tool_trade_date_hist_sina
    dates = pd.to_datetime(get()["trade_date"]).dt.strftime("%Y%m%d")
    return sorted(dates[dates <= day].unique())


class PlatformOSS:
    """直接读 OSS，不读取或生成本地历史文件。"""
    def __init__(self, v1_prefix="protected-eillen-intraday-strategy",
                 v2_prefix="eileen_min_agg_batch2", *, api=None):
        if api is None:
            from quant_platform.inference import tree_model_inference as api
        self.api = api
        self.prefix = {"v1": v1_prefix.strip("/"), "v2": v2_prefix.strip("/")}

    def table(self, bucket, key, columns):
        for attempt in range(5):
            try:
                payload = self.api.make_bucket(bucket).get_object(key).read()
                break
            except Exception:
                if attempt == 4:
                    raise
                sleep(1.5 * (attempt + 1))
        return pq.read_table(io.BytesIO(payload), columns=columns, use_threads=False).to_pandas()

    def daily(self, day, latest):
        cols = CFG["daily_basic"] + (CFG["position"]["daily_basic_extra"] if latest else [])
        api = self.api
        # 保留真实空值，尤其 UPDATE_TIME。避免把空值转换为字符串。
        return self.table(api.OSS_DATA_BUCKET, api.daily_basic_key(day), cols)

    def composition(self, day):
        api = self.api
        return self.table(api.OSS_DATA_BUCKET, api.index_composition_key(day),
                          CFG["composition"] + CFG["position"]["composition_extra"])

    def factors(self, day, kind):
        api = self.api
        prefix = f"{self.prefix[kind]}/{day[:4]}/{day[:6]}/{day}/"
        bucket = api.OSS_RESULT_BUCKET
        keys = sorted(k for k in api.iter_oss_keys(bucket, prefix, use_cache=False)
                      if k.startswith(prefix + day + "_") and k.endswith(".parquet"))
        check(keys and len(set(keys)) == len(keys), f"missing or duplicate files {prefix}")
        for key in keys:
            cols = ["datetime", *CFG["v1"][2:]] if kind == "v1" else CFG["v2"]
            yield self.table(bucket, key, cols)


def load_history(source, days):
    """只读日历中严格早于 T 的日期，缺日直接报错。"""
    prev = days[:-1]
    def get(item):
        kind, d = item
        df = source.daily(d, d == prev[-1]) if kind == "daily" else source.composition(d)
        date = df.TS.astype("string").str.replace("-", "", regex=False).str[:8]
        check(len(df) and date.eq(d).fillna(False).all(), f"{kind} missing or wrong day {d}")
        return df

    daily_days = prev[-CFG["opening"]["daily_basic_sessions"]:]
    comp_days = prev[-CFG["opening"]["composition_sessions"]:]
    with ThreadPoolExecutor(max_workers=4) as pool:
        daily = pd.concat(pool.map(get, (("daily", d) for d in daily_days)), ignore_index=True)
        comp = pd.concat(pool.map(get, (("comp", d) for d in comp_days)), ignore_index=True)
    LOG.info("daily=%d rows/%d days, comp=%d rows/%d days, through %s",
             len(daily), len(daily_days), len(comp), len(comp_days), prev[-1])
    return daily, comp


def prior_frames(source, day):
    v1 = pd.concat((v1_snapshot(part, day, "150000", archive=True)
                    for part in source.factors(day, "v1")), ignore_index=True)
    check(len(v1) and v1.ID_QI.is_unique, f"V1 15:00 coverage or duplicates {day}")
    start, close = stamp(day, "000000"), stamp(day, "150000")
    v2 = pd.concat(source.factors(day, "v2"), ignore_index=True)
    v2 = v2_window(v2, start, start + pd.Timedelta(days=1))
    check(v2.TS.eq(close).any(), f"V2 missing 15:00 {day}")
    LOG.info("historical %s V1=%d V2=%d close_ids=%d", day, len(v1), len(v2),
             v2.loc[v2.TS.eq(close), "ID_QI"].nunique())
    return dict(v1=v1, v2=v2)

class EileenDay:
    """一个交易日、一个常驻进程、一个实例。两个产品共用。"""
    def __init__(self, day, output_dir, *, trading_days=None, source=None):
        self.day = str(day)
        days = exchange_calendar(self.day) if trading_days is None else list(map(str, trading_days))
        count = CFG["opening"]["calendar_sessions_including_today"]
        check(days == sorted(set(days)) and self.day in days, "calendar order or date")
        stop = days.index(self.day) + 1
        check(stop >= count, f"need {count} calendar sessions through today")
        self.days = days[stop-count:stop]
        self.source = PlatformOSS() if source is None else source
        self.output = Path(output_dir)
        self._lock = RLock()
        self._ready = None
        self._through = stamp(self.day, "000000")
        self._chunks = []
        self._latest = None
        self._last = None
        self._retired = False

    def _retire(self):
        with self._lock:
            self._ready = None
            self._latest = None
            self._chunks.clear()
            self._retired = True

    def prepare(self):
        with self._lock:
            check(not self._retired, "expired trading day")
            if self._ready is not None:
                return
            begin = perf_counter()
            daily, comp = load_history(self.source, self.days)
            two = prior_frames(self.source, self.days[-3])
            one = prior_frames(self.source, self.days[-2])
            LOG.info("history loaded %.3fs", perf_counter()-begin)
            t = perf_counter()
            opening = e.prepare_session(self.day, TRADE[0], dict(two, trading_days=self.days),
                                        daily, comp, one)
            del two
            LOG.info("opening preparation %.3fs", perf_counter()-t)
            t = perf_counter()
            daytime = e.prepare_session(self.day, TRADE[1], dict(one, trading_days=self.days),
                                        daily, comp)
            self._ready = (opening, daytime)
            LOG.info("intraday preparation %.3fs, total %.3fs", perf_counter()-t, perf_counter()-begin)

    @property
    def next_v2_start(self):
        return self._through

    def append_v2(self, start, stop, frame):
        """生产者确认 [start, stop) 已完整发布后提交，左右边界均为带时区时间戳。"""
        with self._lock:
            check(not self._retired, "expired trading day")
            limit = stamp(self.day, SNAP[TRADE[-1]])
            check(start == self._through and start < stop <= limit, "V2 gap, overlap or invalid watermark")
            block = v2_window(frame, start, stop)
            check(not block.duplicated(["ID_QI", "TS"]).any(), "duplicate V2 security/minute")
            self._chunks.append(block)
            self._through = stop

    def _inputs(self, clock, read_v1, read_v2):
        if clock == TRADE[0]:
            return self._ready[0], None
        snap = SNAP[clock]
        cutoff = stamp(self.day, snap)
        for trade in TRADE[1:TRADE.index(clock)+1]:
            stop = stamp(self.day, SNAP[trade])
            if self._through < stop:
                start = self._through
                check(callable(read_v2), f"missing V2 increment [{start}, {stop})")
                delta, complete_before = read_v2(start, stop)
                check(complete_before == stop, f"V2 not ready through {stop}")
                self.append_v2(start, stop, delta)
        check(self._through == cutoff, "V2 ahead of clock")
        if self._latest is None or self._latest[0] != snap:
            check(callable(read_v1), 'missing V1 snapshot reader')
            x = v1_snapshot(read_v1(self.day, snap), self.day, snap)
            self._latest = (snap, x)
        if len(self._chunks) > 1:
            self._chunks = [pd.concat(self._chunks, ignore_index=True)]
        return self._ready[1], dict(v1=self._latest[1], v2=self._chunks[0])

    def run_slot(self, clock, universe, contexts, *, read_v1=None, read_v2=None):
        """单次调用返回按产品代码索引的两份仓位表。"""
        with self._lock:
            begin = perf_counter()
            check(self._ready is not None, "prepare first")
            check(clock in SNAP and (self._last is None or clock > self._last), "bad or completed slot")
            check(set(contexts) == set(PRODUCTS), "expected two product accounts")
            ids = symbols(universe["code"])
            check(len(ids) and ids.is_unique, "empty or duplicate universe")
            for p, ctx in contexts.items():
                check(str(ctx.meta["date"]) == self.day and str(ctx.meta["end_time"]).zfill(6) == clock,
                      f"wrong account date or time for {p}")
            prior, now = self._inputs(clock, read_v1, read_v2)
            if now is not None:
                x, y = now["v1"], now["v2"]
                finite = np.isfinite(x[CFG["v1"][3:]].to_numpy(dtype=float, na_value=np.nan)).any(axis=1)
                LOG.info("%s pool=%d V1 matched=%d with_finite=%d V2 matched=%d total_rows=%d",
                         clock, len(ids), ids.isin(x.ID_QI).sum(), ids.isin(x.ID_QI[finite]).sum(),
                         ids.isin(y.ID_QI.unique()).sum(), len(y))
            loaded = perf_counter()
            tables = e.inference_products(
                date_str=self.day, end_time=clock, prev_day_factors_df=prior, intraday_factors_df=now,
                trading_universe_df=universe, portfolio_context=contexts, output_dir=self.output)
            self._last = clock
            elapsed = perf_counter()
            for p in PRODUCTS:
                audit = tables[p].attrs["audit"]
                LOG.info("%s %s plan=%s targets=%d risk_breach=%s", clock, p,
                         audit["plan_id"], len(tables[p]), audit["risk_breach"])
            LOG.info("%s load=%.3fs inference_to_position=%.3fs total=%.3fs",
                     clock, loaded-begin, elapsed-loaded, elapsed-begin)
            return tables



class PublishedWindows:
    """本地增量示例协议。仅消费上游已用原子重命名发布的完整窗口。"""
    def __init__(self, root):
        self.root = Path(root)

    def read_v1(self, day, snap):
        return pd.read_parquet(self.root / day / "v1" / f"{snap}.parquet")

    def read_v2(self, start, stop):
        day = start.strftime("%Y%m%d")
        name = f"{start:%H%M%S}_{stop:%H%M%S}.parquet"
        file = self.root / day / "v2" / name
        # 文件名就是上游确认的完整区间。正在写入时不可用这个最终名称。
        return pd.read_parquet(file, columns=CFG["v2"]), stop


def _expire_files(root, today):
    """只处理明确指定的本策略增量目录内、早于今天的标准文件。"""
    if root is None:
        return 0
    root = Path(root)
    check(root.is_absolute() and root != Path(root.anchor) and root.resolve() == root,
          "dedicated absolute window root required, no links")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    names = {"v1": set(), "v2": set()}
    begin = "000000"
    for t in TRADE[1:]:
        end = SNAP[t]
        names["v1"].add(end + ".parquet")
        names["v2"].add(begin + "_" + end + ".parquet")
        begin = end
    removed = 0
    base = os.open(root, flags)
    try:
        for d in os.listdir(base):
            if not re.fullmatch(r"[0-9]{8}", d) or d >= today:
                continue
            try:
                datetime.strptime(d, "%Y%m%d")
            except ValueError:
                continue
            day_fd = os.open(d, flags, dir_fd=base)
            try:
                for kind, allowed in names.items():
                    try:
                        fd = os.open(kind, flags, dir_fd=day_fd)
                    except FileNotFoundError:
                        continue
                    try:
                        with os.scandir(fd) as entries:
                            for f in entries:
                                if f.name in allowed and f.is_file(follow_symlinks=False):
                                    os.unlink(f.name, dir_fd=fd)
                                    removed += 1
                    finally:
                        os.close(fd)
            finally:
                os.close(day_fd)
    finally:
        os.close(base)
    return removed


class DailyEileen:
    """同一常驻推理进程只启动一个实例。日历回调仅在确认休市时返回 None。"""
    def __init__(self, output_dir, calendar_for, *, owned_window_root=None, source=None):
        cfg = json.loads(Path(__file__).with_name("eileen_daily.json").read_bytes())
        self.clean = cfg["cleanup_time"]
        self.warm = cfg["prepare_time"]
        for t in (self.clean, self.warm):
            check(datetime.strptime(t, "%H%M%S").strftime("%H%M%S") == t, "expected HHMMSS")
        check(self.clean <= self.warm < TRADE[0], "need cleanup <= preparation < first trade")
        self.output = Path(output_dir)
        self.calendar_for = calendar_for
        self.source = source
        self.root = owned_window_root
        self._session = None
        self._lock = RLock()
        self._stop = Event()
        self._thread = None
        self._date = None
        self._cleaned = False
        self._phase = "waiting"

    @property
    def status(self):
        return self._date, self._phase

    def _now(self):
        return pd.Timestamp.now(tz=TZ)

    def advance(self, *, retry=False):
        """同日幂等。重启补做当日已到期的步骤。失败后须明确重试。"""
        with self._lock:
            now = self._now()
            day, clock = now.strftime("%Y%m%d"), now.strftime("%H%M%S")
            check(self._date is None or day >= self._date, "clock moved to earlier date")
            if clock < self.clean:
                return
            if self._date != day:
                self._date, self._phase, self._cleaned = day, "cleaning", False
            if self._phase in ("ready", "closed") or (self._phase == "failed" and not retry):
                return
            try:
                if not self._cleaned:
                    self._phase = "cleaning"
                    if self._session is not None:
                        self._session._retire()
                        self._session = None
                    released = e.release_history()
                    removed = _expire_files(self.root, day)
                    self._cleaned = True
                    self._phase = "cleaned"
                    LOG.info("%s released=%d expired_inputs=%d", day, released, removed)
                if self._now().strftime("%H%M%S") < self.warm:
                    return
                self._phase = "preparing"
                calendar = self.calendar_for(day)
                if calendar is None:
                    self._phase = "closed"
                    return
                candidate = EileenDay(day, self.output, trading_days=calendar, source=self.source)
                candidate.prepare()
                check(self._now().strftime("%Y%m%d") == day, "preparation crossed midnight")
                self._session = candidate
                self._phase = "ready"
            except Exception:
                self._phase = "failed"
                self._session = None
                e.release_history()
                LOG.exception("%s cleanup or preparation failed, no positions available", day)
                raise

    def _loop(self):
        while not self._stop.is_set():
            try:
                self.advance()
            except Exception:
                LOG.error("daily service failed, status=%s", self.status)
            now = self._now()
            day = now.strftime("%Y%m%d")
            future = [stamp(day, t) for t in (self.clean, self.warm) if stamp(day, t) > now]
            timeout = min([30.0] + [(at-now).total_seconds() for at in future])
            self._stop.wait(timeout)

    def start(self):
        with self._lock:
            if self._thread is None:
                self._thread = Thread(target=self._loop, name="eileen-daily", daemon=True)
                self._thread.start()
            return self

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()

    def run_slot(self, clock, universe, contexts, *, read_v1=None, read_v2=None):
        check(self._phase == "ready", "daily preparation not ready")
        with self._lock:
            check(self._phase == "ready" and self._date == self._now().strftime("%Y%m%d"),
                  "no current-day preparation")
            return self._session.run_slot(clock, universe, contexts, read_v1=read_v1, read_v2=read_v2)

