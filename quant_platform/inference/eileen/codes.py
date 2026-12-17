"""证券代码与行情入口。"""
import logging
import re
import math
import pandas as pd
from functools import lru_cache

_VENUES = dict.fromkeys(('SH','XSHG','SSE','SHSE','SS'),'SH')
_VENUES.update(dict.fromkeys(('SZ','XSHE','SZSE'),'SZ'))
_VENUES.update(dict.fromkeys(('BJ','XBSE','BSE','XBEI'),'BJ'))
_PATTERN = re.compile(r'(?:(?P<prefix>[A-Z]+)[.:\-_]?)?(?P<digits>[0-9]{1,6})(?:\.0+|[.:\-_]?(?P<suffix>[A-Z]+))?')

@lru_cache(maxsize=65536)
def _parts(text, index):
    m=_PATTERN.fullmatch(text)
    if not m or (m['prefix'] and m['suffix']):
        raise ValueError(f'eileen invalid code {text!r}')
    code=m['digits'].zfill(6)
    tag=m['prefix'] or m['suffix']
    if tag is None:return code,0
    venue=_VENUES.get(tag)
    if not venue and not (index and tag in ('CSI','CNI','CI','WI')):
        raise ValueError(f'eileen unknown exchange {text!r}')
    if not index:
        expected='SH' if code.startswith(('60','68','900')) else 'SZ' if code.startswith(('00','30','200')) else 'BJ' if code.startswith(('92','83','87','88','43')) else None
        if expected and expected!=venue:
            raise ValueError(f'eileen exchange mismatch {text!r}')
    return code,2 if tag in ('XSHG','XSHE','XBSE','XBEI') else 1

def normalize_code(value, *, index=False):
    return _parts(str(value).strip().upper(),index)[0]

def code_series(series,index=False):
    keys=pd.unique(series)
    lut={k:normalize_code(k,index=index) for k in keys}
    return series.map(lut).astype('string')

def panel_codes(frame):
    import polars as pl
    col=frame['ID_QI']
    keys=col.unique().to_list()
    return pl.col('ID_QI').replace_strict(keys,[normalize_code(k) for k in keys],return_dtype=pl.String).alias('ID_QI')

def normalize_quotes(mapping, *, limits=False):
    """Resolve source priority before comparing values. Never pick by iteration order."""
    chosen={}
    conflicts=set()
    field='limit_prices' if limits else 'latest_prices'
    for raw,value in mapping.items():
        key,priority=_parts(str(raw).strip().upper(),False)
        try:
            items=tuple(value) if limits else (value,)
            if len(items)!=(2 if limits else 1): raise ValueError
            values=tuple(float(x) if x is not None and x is not pd.NA else math.nan for x in items)
        except (TypeError,ValueError,OverflowError):
            raise ValueError(f'eileen invalid {field} {raw!r}') from None
        old=chosen.get(key)
        if old is not None:
            rank,other,names=old
            same=all(x==y or (math.isnan(x) and math.isnan(y)) for x,y in zip(values,other))
            if priority==rank:
                if not same:names.append(str(raw))
                continue
            if not same or len(names)>1:conflicts.add(key)
            if priority<rank:continue
        chosen[key]=(priority,values,[str(raw)])
    out={}
    for code,(rank,vals,names) in chosen.items():
        if len(names)>1:
            raise ValueError(f'eileen conflicting {field} {code} same priority {names[:3]}')
        out[code]=vals if limits else vals[0]
    if conflicts:
        logging.getLogger('eileen').warning('eileen %s preferred exchange keys for %d codes, sample=%s',field,len(conflicts),sorted(conflicts)[:5])
    return out

