"""How much fine dust goes along with plant output, and how much with cold, once the weather is taken out.

Double machine learning (Chernozhukov et al. 2018), partly linear form. For every hour:
  1. predict the dust from weather and calendar, on fortnights the model has not seen; keep what is left over
  2. predict the plant's output from the same things; keep what is left over
  3. see whether the two leftovers move together
Uncertainty: fortnights are drawn again 1,000 times (hours in one fortnight are not independent).

python -m analysis.effects            writes data/results/effects.json and data/results/left.parquet
"""
import functools, hashlib, json, os, sys
from concurrent.futures import ProcessPoolExecutor

os.environ.setdefault('OMP_NUM_THREADS', '1')   # one thread each: more threads were slower on a shared laptop
import numpy as np
import polars as pl
from sklearn.ensemble import HistGradientBoostingRegressor

from analysis import data
from pipeline import clean

OUT = clean.HERE / 'data' / 'results'
BASIN = {'XK0001A': 'Prishtina (Institute)', 'XK0002A': 'Prishtina (Rilindja)', 'XK0011A': 'Obiliq', 'XK0010A': 'Palaj', 'XK0012A': 'Dardhishtë'}
TOWNS = {'XK0009A': 'gjilan', 'XK0005A': 'peja', 'XK0006A': 'prizren', 'XK0004A': 'mitrovica', 'XK0003A': 'drenas', 'XK0008A': 'hani'}
FOR_PLANT = data.MIX + data.CALENDAR + data.TEMPERATURE            # weather, temperature and season are held still
FOR_COLD = data.MIX + data.CALENDAR + ['mw24']                     # weather, season and the plant are held still
FOR_SEASON = data.MIX + ['hour', 'weekday', 'year', 'mw24']         # as above, but the time of year may count as cold
CONTROLS = {'plant': FOR_PLANT, 'cold': FOR_COLD, 'season': FOR_SEASON}


def model():
    return HistGradientBoostingRegressor(max_iter=120, learning_rate=0.1, max_leaf_nodes=31, min_samples_leaf=60, l2_regularization=1.0, random_state=0)


def left_over(X, y, fold):
    out = np.full(len(y), np.nan)
    for k in range(5):
        train, test = (fold != k) & ~np.isnan(y), fold == k
        out[test] = y[test] - model().fit(X[train], y[train]).predict(X[test])
    return out


@functools.cache
def inputs():
    """Short name for the exact state of the clean tables, the model and its inputs."""
    state = [data.fingerprint('air', 'weather', 'airport', 'coal')] + [CONTROLS, str(model().get_params()), data.WARM]
    return hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()[:10]


def job(what):
    """One column of leftovers: (place, station or None, target, controls). Kept until the tables it came from change."""
    place, station, target, controls = what
    saved = OUT / 'left' / f"{place}_{station or 'hour'}_{target}_{controls}.{inputs()}.parquet"
    if saved.exists():
        return pl.read_parquet(saved)
    h = data.hours(place).filter(pl.col('mw72').is_not_null(), pl.col('year') <= 2025)
    fold, _ = data.folds(h['day'].to_numpy())
    h = h.with_columns(pl.Series('fold', fold))
    if station:
        h = h.join(data.readings(station, target), on='utc').sort('utc')
        y = h['y'].to_numpy()
    else:
        y = h[target].to_numpy()
    left = left_over(h.select(CONTROLS[controls]).to_numpy().astype(float), y.astype(float), h['fold'].to_numpy())
    out = h.select('utc', pl.lit(place).alias('place'), pl.lit(station or '').alias('station'), pl.lit(target).alias('target'), pl.lit(controls).alias('controls'),
                    pl.Series('left', left), pl.Series('value', y.astype(float)))
    for old in saved.parent.glob(saved.name.split('.')[0] + '.*'):
        old.unlink()
    out.write_parquet(saved)
    return out


def slope(parts, draws=1000, seed=1):
    """Slope of leftover dust on leftover treatment, over one or more stations. Fortnights are drawn again together."""
    j = pl.concat(parts)
    g = j['utc'].dt.epoch('d').to_numpy() // 14
    _, i = np.unique(g, return_inverse=True)
    a, b = np.bincount(i, j['t'].to_numpy() * j['r'].to_numpy()), np.bincount(i, j['t'].to_numpy() ** 2)
    rng = np.random.default_rng(seed)
    pick = rng.integers(0, len(a), (draws, len(a)))
    s = a[pick].sum(1) / b[pick].sum(1)
    return dict(slope=float(a.sum() / b.sum()), low=float(np.percentile(s, 2.5)), high=float(np.percentile(s, 97.5)), hours=j.height, fortnights=len(a))


def pair(L, place, stations, target, controls, treatment, keep=None):
    t = L.filter(pl.col('place') == place, pl.col('station') == '', pl.col('target') == treatment, pl.col('controls') == controls).select('utc', pl.col('left').alias('t'))
    out = []
    for s in stations:
        r = L.filter(pl.col('station') == s, pl.col('target') == target, pl.col('controls') == controls).select('utc', pl.col('left').alias('r'))
        j = r.join(t, on='utc').drop_nulls().drop_nans()
        out.append(j.join(keep, on='utc') if keep is not None else j)
    return out


def leftovers(workers=4):
    jobs = [('basin', None, t, 'plant') for t in ('mw6', 'mw24', 'mw72')] + [('basin', None, 'cold', 'cold')]
    jobs += [('basin', s, p, 'plant') for s in BASIN for p in ('pm25', 'so2', 'no2')] + [('basin', s, 'pm25', 'cold') for s in BASIN]
    jobs += [(place, None, 'cold', 'cold') for place in TOWNS.values()] + [(place, s, 'pm25', 'cold') for s, place in TOWNS.items()]
    jobs += [('basin', None, 'cold', 'season')] + [('basin', s, 'pm25', 'season') for s in BASIN]
    jobs += [(place, None, 'cold', 'season') for place in TOWNS.values()] + [(place, s, 'pm25', 'season') for s, place in TOWNS.items()]
    (OUT / 'left').mkdir(parents=True, exist_ok=True)
    with ProcessPoolExecutor(workers) as pool:
        parts = []
        for i, p in enumerate(pool.map(job, jobs), 1):
            parts.append(p)
            print(f'{i}/{len(jobs)}', p['station'][0] or p['place'][0], p['target'][0], flush=True)
    L = pl.concat(parts)
    L.write_parquet(OUT / 'left.parquet')
    return L


def downwind(h):
    """For each station: the hours when the air came from the nearest plant, and the hours when it did not."""
    plants = [(r['lat'], r['lon']) for r in pl.read_csv(clean.REF / 'places.csv').iter_rows(named=True) if r['name'].startswith('Kosovo ')]
    out = {}
    for r in clean.read('stations').filter(pl.col('code').is_in(list(BASIN))).iter_rows(named=True):
        lat, lon = min(plants, key=lambda p: clean.km(r['lat'], r['lon'], *p))
        north, east = lat - r['lat'], (lon - r['lon']) * np.cos(np.radians(42.6))       # from the station to the plant
        size = np.hypot(north, east)
        along = pl.col('sin') * east / size + pl.col('cos') * north / size              # 1 = wind straight from the plant
        out[r['code']] = {'from the plant': h.filter(along > 0.7).select('utc'), 'not from it': h.filter(along <= 0.7).select('utc')}
    return out


def summary(L):
    h = data.hours().filter(pl.col('mw72').is_not_null(), pl.col('year') <= 2025)
    winter = h.filter(pl.col('month').is_in([11, 12, 1, 2])).select('utc')
    groups = {'Prishtina': ['XK0001A', 'XK0002A'], 'Obiliq': ['XK0011A'], 'Palaj': ['XK0010A'], 'Dardhishtë': ['XK0012A'], 'All five': list(BASIN)}
    mean = lambda ss, p: L.filter(pl.col('station').is_in(ss), pl.col('target') == p, pl.col('controls') == 'plant')['value'].mean()
    res = dict(first=str(h['utc'].min()), last=str(h['utc'].max()), mean_mw=h['mw'].mean(), mw_p10=h['mw'].quantile(0.1), mw_p90=h['mw'].quantile(0.9), mean_cold=h['cold'].mean(), plant={}, cold={}, season={}, markers={})
    for name, ss in groups.items():
        m = mean(ss, 'pm25')
        for w in (6, 24, 72):
            e = slope(pair(L, 'basin', ss, 'pm25', 'plant', f'mw{w}'))
            e.update(mean=m, **{f'share_{k}': e[k] * res['mean_mw'] / 100 / m for k in ('slope', 'low', 'high')})
            res['plant'].setdefault(name, {})[f'{w}h'] = e
        res['plant'][name]['24h winter'] = slope(pair(L, 'basin', ss, 'pm25', 'plant', 'mw24', winter))
        for kind in ('cold', 'season'):
            c = slope(pair(L, 'basin', ss, 'pm25', kind, 'cold'))
            c.update(mean=m, **{f'share_{k}': c[k] * res['mean_cold'] / m for k in ('slope', 'low', 'high')})
            res[kind][name] = c
        res['markers'][name] = {p: dict(slope(pair(L, 'basin', ss, p, 'plant', 'mw6')), mean=mean(ss, p)) for p in ('so2', 'no2')}
    wind = downwind(h)
    res['wind'] = {p: {w: slope([pair(L, 'basin', [s], p, 'plant', 'mw6', wind[s][w])[0] for s in BASIN]) for w in ('from the plant', 'not from it')} for p in ('pm25', 'so2')}
    for s, place in TOWNS.items():
        m = L.filter(pl.col('station') == s, pl.col('target') == 'pm25')['value'].mean()
        cold = data.hours(place).filter(pl.col('mw72').is_not_null(), pl.col('year') <= 2025)['cold'].mean()
        for kind in ('cold', 'season'):
            c = slope(pair(L, place, [s], 'pm25', kind, 'cold'))
            c.update(mean=m, **{f'share_{k}': c[k] * cold / m for k in ('slope', 'low', 'high')})
            res[kind][place] = c
    return res


if __name__ == '__main__':
    L = pl.read_parquet(OUT / 'left.parquet') if '--again' in sys.argv else leftovers()
    r = summary(L)
    (OUT / 'effects.json').write_text(json.dumps(r, indent=1, ensure_ascii=False), encoding='utf8')
    print(f"mean output {r['mean_mw']:.0f} MW (10th {r['mw_p10']:.0f}, 90th {r['mw_p90']:.0f}), mean cold {r['mean_cold']:.1f} degrees under {data.WARM}")
    f = lambda e: f"{e['slope']:6.2f} [{e['low']:.2f}, {e['high']:.2f}]" + (f"  share {e['share_slope']:.0%} [{e['share_low']:.0%}, {e['share_high']:.0%}]" if 'share_low' in e else '')
    for n, d in r['plant'].items():
        for w, e in d.items():
            print(f'plant {n:11} {w:10}', f(e))
    for kind in ('cold', 'season'):
        for n, e in r[kind].items():
            print(f'{kind:6}{n:11}           ', f(e))
    for p, d in r['wind'].items():
        for w, e in d.items():
            print(f'wind {w:15} {p:5}', f(e))
    for n, d in r['markers'].items():
        print(f'marker {n:11}', 'so2', f(d['so2']), f"of {d['so2']['mean']:.1f}", ' no2', f(d['no2']), f"of {d['no2']['mean']:.1f}")
