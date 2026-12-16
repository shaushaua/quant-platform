"""Verify the dev candidate actually loaded; no data access or deployment."""
import argparse,hashlib,json,os,sys
from pathlib import Path
def sha(p):
    with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--entry',default=str(Path(__file__).with_name('eileen_min_agg_batch2.py')))
    ap.add_argument('--platform-root',required=True)
    ap.add_argument('--cache',required=True,help='Independent local writable runtime-cache directory')
    args=ap.parse_args();entry=Path(args.entry).resolve()
    manifest=json.loads((entry.parent/'MANIFEST.json').read_text())
    assert sha(entry)==manifest['entry_SHA256'],'entry SHA-256 mismatch'
    features=entry.parent/manifest['feature_names_file']
    assert sha(features)==manifest['feature_names_SHA256']
    assert len(features.read_text().splitlines())==326
    os.environ['FEATURE_CACHE_DIR']=str(Path(args.cache).resolve())
    sys.path.insert(0,str(Path(args.platform_root).resolve()))
    from quant_platform.strategies.protected_loader import load_strategy_file
    strategy=load_strategy_file(str(entry),module_name='strategy_identity_check')
    package=strategy._package();actual_worker=sha(package/'src/_oss_worker')
    assert actual_worker==manifest['worker_SHA256'],'loaded worker SHA-256 mismatch'
    print(json.dumps({'version':manifest['version'],'loaded_entry':strategy.__file__,
        'entry_sha256':sha(entry),'loaded_package':str(package),'worker_sha256':actual_worker,
        'features':326,'identity_check':'PASS','data_read':False,'production_deployed':False},indent=2))
if __name__=='__main__':main()
