"""Eileen. No order submission. See README.md before integration."""
import json
import os
import tempfile
import hashlib
from datetime import datetime
from pathlib import Path
import pandas as pd
import numpy as np
_ROOT=Path(__file__).parent
INPUT_CONFIG=json.loads((_ROOT/"input_config.json").read_bytes())
PRODUCTS=("000985","932000")
__all__=["prediction","position","inference","inference_targets","inference_products","targets_to_orders","INPUT_CONFIG"]

def _config(product):
    if product not in PRODUCTS: raise ValueError("eileen benchmark_code must be a six-digit product code")
    cfg=json.loads((_ROOT/f"optimizer_{product}.json").read_bytes())
    if cfg['benchmark']!=product:raise ValueError("eileen product mismatch")
    return cfg

def _call(mode,day,clock,prev,now,daily,universe,composition,context,predictions=None,product=None):
    from ._eileen import predict
    cfg=None
    if mode=="position":
        cfg=_config(product)
        bound=os.environ.get("BROKER_ACCOUNT_ID")
        if bound and str(context.account_id).strip()!=bound.strip():raise ValueError("eileen wrong broker binding")
    if mode=="products":
        if not isinstance(context,dict) or set(context)!=set(PRODUCTS):
            raise ValueError("eileen expected both contexts")
        if str(context["000985"].account_id)==str(context["932000"].account_id):
            raise ValueError("eileen expected independent accounts")
        cfg={k:_config(k) for k in PRODUCTS}
    if not isinstance(prev,dict) or not isinstance(now,dict) or not {"v1","v2","trading_days"}<=prev.keys() or not {"v1","v2"}<=now.keys():
        raise ValueError("eileen prev and current inputs")
    if datetime.strptime(str(day),"%Y%m%d").strftime("%Y%m%d")!=str(day) or clock not in INPUT_CONFIG["clocks"]:
        raise ValueError("eileen date or end_time")
    if predictions is not None and (predictions.attrs.get("date")!=str(day) or predictions.attrs.get("clock")!=clock):
        raise ValueError("eileen prediction timestamp")
    return predict(mode,day,clock,prev,now,daily,universe,composition,context,cfg,predictions)

def _inputs(prev,now,frames):
    if not frames:return prev,now
    if prev is not None or now is not None:raise ValueError("eileen mixed input forms")
    return _pack(**frames)

def _pack(*, prev_day_factors_v1_df, prev_day_factors_v2_df,
          intraday_factors_v1_df, intraday_factors_v2_df, trading_days):
    return (dict(v1=prev_day_factors_v1_df, v2=prev_day_factors_v2_df, trading_days=trading_days),
            dict(v1=intraday_factors_v1_df, v2=intraday_factors_v2_df))


def prediction(date_str, end_time, prev_day_factors_df=None, intraday_factors_df=None, daily_basic_df=None,
               trading_universe_df=None, index_composition_df=None, portfolio_context=None, **frames):
    prev, now = _inputs(prev_day_factors_df, intraday_factors_df, frames)
    label = str(end_time).zfill(6)
    result = _call("prediction", date_str, label, prev, now,
                   daily_basic_df, trading_universe_df, index_composition_df, portfolio_context)
    result.attrs.update(date=str(date_str), clock=label)
    return result


def position(date_str, end_time, prev_day_factors_df=None, intraday_factors_df=None, daily_basic_df=None,
             trading_universe_df=None, index_composition_df=None, portfolio_context=None, *,
             predictions=None, benchmark_code=None, **frames):
    """Return code and position. An optional same-clock prediction avoids recomputing."""
    prev, now = _inputs(prev_day_factors_df, intraday_factors_df, frames)
    label = str(end_time).zfill(6)
    if predictions is not None:
        if predictions.attrs.get("date") != str(date_str) or predictions.attrs.get("clock") != label:
            raise ValueError("eileen prediction timestamp mismatch")
    return _call("position", date_str, label, prev, now, daily_basic_df, trading_universe_df,
                 index_composition_df, portfolio_context, predictions, benchmark_code)


inference_targets = inference = position


def inference_products(date_str, end_time, prev_day_factors_df=None, intraday_factors_df=None,
                       daily_basic_df=None, trading_universe_df=None, index_composition_df=None,
                       portfolio_context=None, *, output_dir, **frames):
    """Compute one shared panel, return both targets and publish one directory per clock."""
    day, label = str(date_str), str(end_time).zfill(6)
    if datetime.strptime(day, "%Y%m%d").strftime("%Y%m%d") != day or label not in INPUT_CONFIG["clocks"]:
        raise ValueError("eileen invalid decision date or clock")
    prev, now = _inputs(prev_day_factors_df, intraday_factors_df, frames)
    root = Path(output_dir).expanduser()
    root.mkdir(parents=True, exist_ok=True)
    destination = root / f"{day}_{label}"
    with tempfile.TemporaryDirectory(dir=root, prefix=".eileen-") as staging:
        tables = _call("products", day, label, prev, now, daily_basic_df, trading_universe_df,
                       index_composition_df, portfolio_context)
        pair = Path(staging) / "pair"
        pair.mkdir()
        for key in PRODUCTS:
            target = tables[key]
            target.to_csv(pair / f"eileen_{key}_positions.csv", index=False)
        summary = {key: tables[key].attrs["audit"] for key in PRODUCTS}
        (pair / "audit.json").write_text(json.dumps(summary, allow_nan=False, indent=2), encoding="utf-8")
        try:
            pair.rename(destination)
        except OSError:
            if not destination.is_dir() or any(
                not (destination / file.name).is_file()
                or file.read_bytes() != (destination / file.name).read_bytes() for file in pair.iterdir()
            ):
                raise
    return tables


def _keyed(frame):
    return frame["code"].astype(str).str.split(".",regex=False).str[0].str.zfill(6)

def targets_to_orders(positions,date_str,end_time,daily_basic_df=None,portfolio_context=None,diagnostics=None,*,benchmark_code=None):
    """Use signed share deltas, never convert weights to shares a second time."""
    cols=["code","side","volume","price_type","price","strategy","note"]
    if positions is None or positions.empty:return pd.DataFrame(columns=cols)
    a=positions.attrs["audit"]; ctx=portfolio_context
    if (a["date"]!=str(date_str) or a["clock"]!=str(end_time).zfill(6) or a["account_id"]!=str(ctx.account_id).strip()
            or a["benchmark"] not in PRODUCTS or (benchmark_code is not None and a["benchmark"]!=benchmark_code)):
        raise ValueError("eileen wrong account, product or time")
    key=hashlib.sha256()
    key.update(json.dumps(a["plan_id"]).encode())
    key.update(pd.util.hash_pandas_object(positions,index=True).to_numpy().tobytes())
    if key.hexdigest()!=a["order_digest"]:raise ValueError("eileen target table changed")
    meta=ctx.meta
    if (meta.get("positions_usable") is not True or meta.get("positions_stale") or str(meta["date"])!=a["date"]
            or str(meta["end_time"]).zfill(6)!=a["clock"]):
        raise ValueError("eileen stale context")
    held={};sellable={}
    if len(ctx.positions):
        x=ctx.positions.copy()
        x.index=_keyed(x)
        if not x.index.is_unique:raise ValueError("eileen duplicate holdings")
        held=x["current_volume" if "current_volume" in x else "qty"].to_dict()
        sellable=x["available_volume" if "available_volume" in x else "available_qty"].to_dict()
    bound=os.environ.get("BROKER_ACCOUNT_ID")
    if bound and bound.strip()!=a["account_id"]:raise ValueError("eileen wrong broker binding")
    codes=set(positions.code)
    if any(v>0 and k not in codes for k,v in held.items()):
        raise ValueError("eileen changed holdings")
    def mapping(d):
        out={}
        for key,val in d.items():
            code=str(key).split(".")[0].zfill(6)
            if code in out and out[code]!=val:raise ValueError("eileen conflicting quotes")
            out[code]=val
        return out
    px=mapping(meta["latest_prices"]);limits=mapping(meta["limit_prices"])
    orders=[];blocked=[]
    for row in positions.itertuples(index=False):
        code=row.code
        if held.get(code,0)+row.buy_volume-row.sell_volume!=row.target_volume or row.sell_volume>sellable.get(code,0):
            raise ValueError("eileen holdings changed after planning")
        volume=int(row.buy_volume+row.sell_volume)
        if volume==0:continue
        price=float(px.get(code,0));hi,lo=limits.get(code,(0,0))
        if not np.isfinite([hi,lo,price]).all() or not hi>lo>0 or price<=0 or (row.buy_volume and price>=hi) or (row.sell_volume and price<=lo):
            blocked.append(code);continue
        orders.append([code,"buy" if row.buy_volume else "sell",volume,"latest",price,"eileen","eileen_"+a["benchmark"]+"_"+a["plan_id"]])
    if diagnostics is not None:diagnostics.update(plan_id=a["plan_id"],benchmark=a["benchmark"],blocked_codes=blocked)
    if blocked:raise ValueError("eileen invalid trade quote, reject entire plan")
    if len(ctx.account)!=1:raise ValueError("eileen expected one account")
    cash=float(ctx.account.available_cash.iloc[0])
    if not np.isfinite(cash) or cash<0:raise ValueError("eileen invalid available cash")
    buy=sum(row[2]*row[4] for row in orders if row[1]=="buy")
    sell=sum(row[2]*row[4] for row in orders if row[1]=="sell")
    fee=a["fees"]/a["gross"] if a["gross"]>0 else 0.
    if cash+sell-buy-fee*(buy+sell)<-1e-5:raise ValueError("eileen insufficient cash at refreshed prices")
    orders.sort(key=lambda r:r[1]=="buy")
    result=pd.DataFrame(orders,columns=cols)
    result.attrs.update(account_id=a["account_id"],plan_id=a["plan_id"],benchmark=a["benchmark"],blocked_codes=blocked)
    return result

