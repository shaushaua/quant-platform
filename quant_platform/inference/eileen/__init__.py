"""Eileen. No order submission. See README.md before integration."""
import json
import os
import tempfile
from datetime import datetime
from pathlib import Path
import pandas as pd
from .codes import code_series,normalize_code,normalize_quotes
import numpy as np
_ROOT=Path(__file__).parent
INPUT_CONFIG=json.loads((_ROOT/"input_config.json").read_bytes())
PRODUCTS=("000985","932000")

def _schedule():
    clocks=tuple(INPUT_CONFIG["clocks"])
    snapshots=tuple(INPUT_CONFIG["snapshot_clocks"])
    if len(clocks)!=6 or len(snapshots)!=6 or tuple(sorted(set(clocks)))!=clocks:
        raise ValueError("eileen expected six increasing trade times")
    for i,(trade,data) in enumerate(zip(clocks,snapshots)):
        for t in (trade,data):
            if not isinstance(t,str) or len(t)!=6 or datetime.strptime(t,"%H%M%S").strftime("%H%M%S")!=t:
                raise ValueError("eileen time must be HHMMSS")
        if trade<data or (i<5 and trade>=snapshots[i+1]) or trade>="150000":
            raise ValueError("eileen trade time outside snapshot interval")
        if "113000"<trade<"130000":
            raise ValueError("eileen trade time during lunch")
    return clocks,snapshots

_TRADE,_DATA=_schedule()

__all__=["prediction","position","inference","inference_targets","inference_products","INPUT_CONFIG"]

__all__ += ["normalize_code","normalize_quotes"]

def _config(product):
    if product not in PRODUCTS: raise ValueError("eileen benchmark_code must be a six-digit product code")
    cfg=json.loads((_ROOT/f"optimizer_{product}.json").read_bytes())
    if cfg['benchmark']!=product:raise ValueError("eileen product mismatch")
    parts=cfg["fractions"]
    if not isinstance(parts,list) or len(parts)!=len(_TRADE):
        raise ValueError("eileen expected six turnover fractions")
    cfg["fractions"]=dict(zip(_TRADE,parts))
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
    if isinstance(prev,dict) and "session_id" in prev and now is None and clock==_TRADE[0]:
        now=dict(v1=None,v2=None)
    if not isinstance(prev,dict) or not isinstance(now,dict) or not {"v1","v2","trading_days"}<=prev.keys() or not {"v1","v2"}<=now.keys():
        raise ValueError("eileen prev and current inputs")
    if datetime.strptime(str(day),"%Y%m%d").strftime("%Y%m%d")!=str(day) or clock not in _TRADE:
        raise ValueError("eileen date or end_time")
    if predictions is not None and (predictions.attrs.get("date")!=str(day) or predictions.attrs.get("clock")!=clock):
        raise ValueError("eileen prediction timestamp")
    snapshot=_DATA[_TRADE.index(clock)]
    if predictions is not None and predictions.attrs.get("snapshot_clock",snapshot)!=snapshot:
        raise ValueError("eileen snapshot mismatch")
    return predict(mode,day,clock,prev,now,daily,universe,composition,context,cfg,predictions,_TRADE,_DATA)

def prepare_session(date_str, end_time, prev_day_factors_df, daily_basic_df, index_composition_df, intraday_factors_df=None):
    """Warm either the opening slot or the five intraday slots. No ledger access."""
    label=str(end_time).zfill(6)
    if label==_TRADE[0] and intraday_factors_df is None:
        raise ValueError("eileen opening requires both previous sessions")
    if label!=_TRADE[0] and intraday_factors_df is not None:
        raise ValueError("eileen do not supply current data for intraday preparation")
    return _call("prepare",str(date_str),label,prev_day_factors_df,
                 intraday_factors_df if intraday_factors_df is not None else dict(v1=None,v2=None),
                 daily_basic_df,None,index_composition_df,None)



__all__.append("prepare_session")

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
    result.attrs.update(date=str(date_str), clock=label, snapshot_clock=_DATA[_TRADE.index(label)])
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
    if datetime.strptime(day, "%Y%m%d").strftime("%Y%m%d") != day or label not in _TRADE:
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



def release_history():
    """Release both prepared inputs in this process without touching the ledger."""
    from ._eileen import predict
    return predict("release_history",None,None,None,None,None,None,None,None,None,None,_TRADE,_DATA)

__all__.append("release_history")
