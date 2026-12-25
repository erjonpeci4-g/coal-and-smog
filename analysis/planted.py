"""Would the method see the plants if they mattered? A known effect is added to the real dust, and the same steps look for it.

The invented effect makes 10% of each station's dust go along with plant output.
python -m analysis.planted            writes data/results/planted.json
"""
import json, os

os.environ.setdefault('OMP_NUM_THREADS', '1')
from concurrent.futures import ProcessPoolExecutor

import polars as pl

from analysis import data
from analysis.effects import BASIN, FOR_PLANT, OUT, left_over, slope

SHARE = 0.10


def one(code):
    h = data.hours().filter(pl.col('mw72').is_not_null(), pl.col('year') <= 2025)
    fold, _ = data.folds(h['day'].to_numpy())
    h = h.with_columns(pl.Series('fold', fold)).join(data.readings(code, 'pm25'), on='utc').sort('utc')
    add = SHARE * h['y'].mean() / h['mw24'].mean()              # µg/m³ per 100 MW
    y = (h['y'] + add * h['mw24']).to_numpy().astype(float)
    left = left_over(h.select(FOR_PLANT).to_numpy().astype(float), y, h['fold'].to_numpy())
    return h.select('utc', pl.Series('r', left)), add, h['y'].mean()


def run():
    L = pl.read_parquet(OUT / 'left.parquet')
    t = L.filter(pl.col('place') == 'basin', pl.col('station') == '', pl.col('target') == 'mw24', pl.col('controls') == 'plant').select('utc', pl.col('left').alias('t'))
    with ProcessPoolExecutor(4) as pool:
        res = list(pool.map(one, BASIN))
    e = slope([r.join(t, on='utc').drop_nulls().drop_nans() for r, _, _ in res])
    real = json.loads((OUT / 'effects.json').read_text(encoding='utf8'))
    was, mw = real['plant']['All five']['24h'], real['mean_mw'] / 100
    planted = sum(a for _, a, _ in res) / len(res)
    return dict(share=SHARE, planted=planted, found=e, before=was['slope'], recovered=(e['slope'] - was['slope']) / planted,
                share_found=e['slope'] * mw / was['mean'], share_low=e['low'] * mw / was['mean'], share_high=e['high'] * mw / was['mean'])


if __name__ == '__main__':
    r = run()
    (OUT / 'planted.json').write_text(json.dumps(r, indent=1), encoding='utf8')
    print(json.dumps(r, indent=1))
