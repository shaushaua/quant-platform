"""离线接口自检。仅模拟数据流与仓位返回，离线执行。"""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
import numpy as np
import pandas as pd

from quant_platform.inference.examples import eileen_session as app


def must_reject(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("应拒绝的输入被接受")


def run(tmp):
    calendar = pd.bdate_range(end="2026-05-27", periods=318).strftime("%Y%m%d").tolist()
    day = calendar[-1]
    stocks = ["000001.XSHE", "600000.XSHG"]
    universe = pd.DataFrame({"code": stocks})
    count = dict(daily=0, comp=0, v1=0, v2=0, live1=0, live2=0)
    products = app.PRODUCTS
    data = tmp/day
    for name in ("v1", "v2"):
        (data/name).mkdir(parents=True)
    def frame(kind):
        cols = app.CFG[kind][3:] if kind == "v1" else app.CFG[kind][2:]
        return pd.DataFrame(np.ones((2,len(cols))),columns=cols).assign(ID_QI=stocks)

    class Local:
        def daily(self, d, latest):
            count["daily"] += 1
            assert latest == (d == calendar[-2])
            return pd.DataFrame({"TS":[d]})
        def composition(self,d):
            count["comp"] += 1
            return pd.DataFrame({"TS":[d]})
        def factors(self,d,kind):
            count[kind] += 1
            if kind == "v1":
                yield frame(kind).assign(datetime=d+" 15:00:00")
            else:
                yield frame(kind).assign(TS=app.stamp(d,"150000"))

    class Files(app.PublishedWindows):
        def read_v1(self,d,clock):
            count["live1"] += 1
            return super().read_v1(d,clock)
        def read_v2(self,start,stop):
            count["live2"] += 1
            return super().read_v2(start,stop)

    feed = Files(tmp)
    start = "000000"
    for clock in app.TRADE[1:]:
        end = app.SNAP[clock]
        frame("v1").assign(TradingDay=int(day),end_time=int(end)).to_parquet(data/"v1"/f"{end}.parquet")
        mark = "093100" if start == "000000" else start
        frame("v2").assign(TS=app.stamp(day,mark)).to_parquet(data/"v2"/f"{start}_{end}.parquet")
        start = end

    def targets(**request):
        t = request["end_time"]
        n = app.TRADE.index(t)
        assert "daily_basic_df" not in request and "index_composition_df" not in request
        assert request["prev_day_factors_df"] == ("intraday" if n else "open")
        now = request["intraday_factors_df"]
        if n:
            assert len(now["v2"]) == 2*n
            assert now["v2"].TS.max() < app.stamp(day,app.SNAP[t])
            assert now["v1"].Time.eq(int(app.SNAP[t][:4])).all()
        else:
            assert now is None
        tabs = {p:pd.DataFrame({"code":["000001"]}) for p in products}
        for p,tab in tabs.items():
            tab.attrs["audit"]=dict(plan_id=p+t,risk_breach=False)
        return tabs

    with patch.object(app.e,"prepare_session",side_effect=["open","intraday"]) as prepare, \
         patch.object(app.e,"inference_products",side_effect=targets) as pair:
        session = app.EileenDay(day,tmp,trading_days=calendar,source=Local())
        session.prepare()
        session.prepare()
        assert prepare.call_count == 2
        a,b = prepare.call_args_list
        assert a.args[3] is b.args[3] and a.args[4] is b.args[4]
        assert a.args[2]["v1"].TradingDay.eq(int(calendar[-3])).all()
        assert a.args[5]["v2"] is b.args[2]["v2"]
        def run_slot(clock):
            contexts = {p:SimpleNamespace(meta=dict(date=day,end_time=clock)) for p in products}
            return session.run_slot(clock,universe,contexts,read_v1=feed.read_v1,read_v2=feed.read_v2)
        bad = app.stamp(day,"094500")
        must_reject(lambda:session.append_v2(session.next_v2_start,bad,frame("v2").assign(TS=bad)))
        must_reject(lambda:session.append_v2(bad,bad+pd.Timedelta(minutes=1),frame("v2").assign(TS=bad)))
        for clock in app.TRADE:
            tables = run_slot(clock)
            assert set(tables)==set(products)
            must_reject(lambda:run_slot(clock))
        assert pair.call_count == 6
        assert count == dict(daily=317,comp=61,v1=2,v2=2,live1=5,live2=5)
        print("PASS",products,count,"prepare=2 slots=6 duplicate_rejected=6")


def check_rollover(tmp):
    from concurrent.futures import ThreadPoolExecutor
    day = "20260527"
    prior = "20260526"
    inbox = tmp/"eileen_inputs"
    for d in (prior, day):
        for name in ("v1/094500.parquet", "v2/000000_094500.parquet", "v1/extra.parquet", "ledger.sqlite3"):
            file = inbox/d/name
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(b"fixture")
    calendar = pd.bdate_range(end="2026-05-27", periods=319).strftime("%Y%m%d").tolist()
    service = app.DailyEileen(tmp, lambda d: calendar, owned_window_root=inbox, source=object())
    service._now = lambda: app.stamp(prior, "091000")
    with patch.object(app.EileenDay, "prepare", autospec=True) as prepare:
        service.advance()
        assert service.status == (prior, "ready")
        old = service._session
        old._latest = ("094500", object())
        old._chunks.append(object())
        service._now = lambda: app.stamp(day,"080000")
        service.advance()
        assert (inbox/prior/"v1/094500.parquet").exists()
        must_reject(lambda: service.run_slot("093000",None,{}))
        service._now = lambda: app.stamp(day,service.clean)
        service.advance()
        assert old._latest is None and not old._chunks and old._retired
        assert not (inbox/prior/"v1/094500.parquet").exists()
        assert not (inbox/prior/"v2/000000_094500.parquet").exists()
        assert (inbox/prior/"ledger.sqlite3").exists() and (inbox/prior/"v1/extra.parquet").exists()
        assert (inbox/day/"v1/094500.parquet").exists()
        if service.clean < service.warm:
            assert service.status == (day, "cleaned")
        service._now = lambda: app.stamp(day,service.warm)
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda _: service.advance(),range(8)))
        assert prepare.call_count == 2 and service.status == (day,"ready")
        current = service._session
        service.advance()
        assert service._session is current
        service._now = lambda: app.stamp("20260528","091000")
        service.calendar_for = lambda d: None
        service.advance()
        assert service.status == ("20260528","closed") and service._session is None
        assert not (inbox/day/"v1/094500.parquet").exists()
    print("PASS rollover, late start, repeated triggers and closed day")


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        run(Path(folder))
        check_rollover(Path(folder))

