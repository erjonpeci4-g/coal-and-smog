"""The checks a reader can repeat by hand, and the ten-year trend with the weather taken out.

  first    the first look: dust against plant output, with weather and season left in
  grid     winter days sorted by cold and by plant output, nothing else done to them
  same     smog days per station, counted only on days when every station was working
  trend    each year against what its weather would usually bring

python -m analysis.simple             writes data/results/simple.json
"""
import json, os

os.environ.setdefault('OMP_NUM_THREADS', '1')
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import polars as pl

from analysis import data
from analysis.effects import BASIN, OUT, TOWNS, left_over
from pipeline import clean

LIMIT = 25     # µg/m³ as a day's average: the EU's daily limit for fine dust from 2030, at most 18 days a year
FULL = 18      # hours a day needs to count
PLANTS = {r['name']: (r['lat'], r['lon']) for r in pl.read_csv(clean.REF / 'places.csv').iter_rows(named=True) if r['name'].startswith('Kosovo ')}


def days(pollutant='pm25'):
    a = clean.read('air').filter(pl.col('pollutant') == pollutant, pl.col('clean').is_not_null()).with_columns(data.LOCAL.dt.date().alias('date'))
    return a.group_by('station', 'date').agg(pl.col('clean').mean().alias('dust'), pl.len().alias('n')).filter(pl.col('n') >= FULL).sort('station', 'date')


def again(groups, value, f, draws=2000, seed=4):
    """95% range when whole fortnights are drawn again."""
    u, i = np.unique(groups, return_inverse=True)
    n, s = np.bincount(i), np.bincount(i, value)
    pick = np.random.default_rng(seed).integers(0, len(u), (draws, len(u)))
    return s[pick].sum(1) / np.maximum(n[pick].sum(1), 1)


def basin_days(hours=23):
    """One row per day around the plants: dust (mean of at least three stations), temperature and output."""
    h = data.hours().filter(pl.col('mw').is_not_null(), pl.col('year') <= 2025).group_by('date').agg(pl.col('temperature_2m').mean().alias('temp'), pl.col('mw').mean(), pl.len().alias('n')).filter(pl.col('n') >= hours)
    d = days().filter(pl.col('station').is_in(list(BASIN))).group_by('date').agg(pl.col('dust').mean(), pl.len().alias('stations')).filter(pl.col('stations') >= 3)
    return d.join(h.drop('n'), on='date').sort('date')


def first():
    """What a plain chart of the two would say. The plants run harder in winter, so this blames them for winter."""
    d = basin_days()
    x, y, g = d['mw'].to_numpy() / 100, d['dust'].to_numpy(), d['date'].dt.epoch('d').to_numpy() // 14
    share = lambda x, y: np.polyfit(x, y, 1)[0] * x.mean() / y.mean()
    u, rng = np.unique(g), np.random.default_rng(6)
    where = [np.flatnonzero(g == k) for k in u]
    draws = [share(x[k], y[k]) for k in (np.concatenate([where[i] for i in rng.integers(0, len(u), len(u))]) for _ in range(1000))]
    d = d.sort('mw', 'date').with_columns((pl.int_range(pl.len()) * 4 // pl.len()).alias('quarter'))
    q = d.group_by('quarter').agg(pl.col('dust', 'temp', 'mw').mean(), pl.len().alias('days')).sort('quarter')
    return dict(days=d.height, share=float(share(x, y)), low=float(np.percentile(draws, 2.5)), high=float(np.percentile(draws, 97.5)), quarters=q.to_dicts())


def grid():
    d = basin_days().filter(pl.col('date').dt.month().is_in([11, 12, 1, 2, 3]))
    t, m = d['temp'].median(), d['mw'].median()
    d = d.with_columns((pl.col('temp') < t).alias('cold'), (pl.col('mw') >= m).alias('high'), (pl.col('date').dt.epoch('d') // 14).alias('g'))
    cells, draws = [], {}
    for cold in (True, False):
        for high in (False, True):
            c = d.filter(pl.col('cold') == cold, pl.col('high') == high)
            cells.append(dict(cold=cold, high=high, days=c.height, dust=float(c['dust'].mean()), temp=float(c['temp'].mean()), mw=float(c['mw'].mean()), smog_days=int((c['dust'] > LIMIT).sum())))
    # gaps with ranges: the same fortnights drawn for all four cells
    u, i = np.unique(d['g'].to_numpy(), return_inverse=True)
    pick = np.random.default_rng(5).integers(0, len(u), (2000, len(u)))
    y = d['dust'].to_numpy()
    def cell(mask):
        n, s = np.bincount(i, mask, len(u)), np.bincount(i, mask * y, len(u))
        return s[pick].sum(1) / n[pick].sum(1), (mask * y).sum() / mask.sum()
    C, H = d['cold'].to_numpy().astype(float), d['high'].to_numpy().astype(float)
    mean = {k: cell(m) for k, m in {'ch': C * H, 'cl': C * (1 - H), 'mh': (1 - C) * H, 'ml': (1 - C) * (1 - H)}.items()}
    gap = lambda a: dict(gap=float(a[1]), low=float(np.percentile(a[0], 2.5)), high=float(np.percentile(a[0], 97.5)))
    mix = lambda f: (f(*[mean[k][0] for k in ('ch', 'cl', 'mh', 'ml')]), f(*[mean[k][1] for k in ('ch', 'cl', 'mh', 'ml')]))
    return dict(first=str(d['date'].min()), last=str(d['date'].max()), days=d.height, split_temp=float(t), split_mw=float(m), cells=cells,
                cold_minus_mild=gap(mix(lambda ch, cl, mh, ml: ((ch - mh) + (cl - ml)) / 2)), high_minus_low=gap(mix(lambda ch, cl, mh, ml: ((ch - cl) + (mh - ml)) / 2)))


def same(first=2020):
    """Smog days on the days when all the town stations worked, so gaps in the data favour nobody."""
    codes = [c for c in [*BASIN, *TOWNS]]
    d = days().filter(pl.col('station').is_in(codes), pl.col('date').dt.year() >= first)
    whole = d.group_by('date').len().filter(pl.col('len') == len(codes)).select('date')
    d = d.join(whole, on='date')
    st = clean.read('stations')
    out = []
    for r in d.group_by('station').agg(pl.col('dust').mean(), (pl.col('dust') > LIMIT).sum().alias('smog')).join(st, left_on='station', right_on='code').sort('smog', descending=True).iter_rows(named=True):
        near = min(clean.km(r['lat'], r['lon'], *p) for p in PLANTS.values())
        out.append(dict(station=r['station'], name=r['name'], smog=r['smog'], mean=float(r['dust']), km_to_plant=round(near, 1)))
    return dict(first=first, days=whole.height, winter_days=whole.filter(pl.col('date').dt.month().is_in([11, 12, 1, 2, 3])).height, stations=out)


def trend_one(args):
    code, place = args
    h = data.hours(place).join(data.readings(code, 'pm25'), on='utc').filter(pl.col('year').is_between(2018, 2025)).sort('utc')
    fold, g = data.folds(h['day'].to_numpy())
    left = left_over(h.select(data.MIX + data.TEMPERATURE + ['hour', 'weekday', 'doy']).to_numpy().astype(float), h['y'].to_numpy().astype(float), fold)
    return h.select(pl.lit(code).alias('station'), 'year', 'month', pl.Series('g', g), 'y', pl.Series('left', left))


def trend():
    jobs = [(s, 'basin') for s in BASIN] + list(TOWNS.items())
    with ProcessPoolExecutor(4) as pool:
        d = pl.concat(pool.map(trend_one, jobs))
    out = []
    for year in range(2020, 2026):
        x = d.filter(pl.col('year') == year)
        z = x.group_by('station').agg(pl.col('left').mean(), pl.col('y').mean())     # stations count equally
        r = again(x['g'].to_numpy(), x['left'].to_numpy(), None)
        out.append(dict(year=year, dust=float(z['y'].mean()), against_weather=float(z['left'].mean()), low=float(np.percentile(r, 2.5)), high=float(np.percentile(r, 97.5))))
    return out


if __name__ == '__main__':
    r = dict(limit=LIMIT, first=first(), grid=grid(), same=same(), trend=trend())
    (OUT / 'simple.json').write_text(json.dumps(r, indent=1, ensure_ascii=False), encoding='utf8')
    print(json.dumps(r, indent=1, ensure_ascii=False))
