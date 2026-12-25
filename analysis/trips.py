"""Plant units that stop or start within an hour, used as natural experiments.

For each one: the dust the weather does not explain, a day after minus a day before, averaged over the five stations
around the plants. The same sum at 2,000 random moments with steady output shows how much it moves on its own.

python -m analysis.trips              writes data/results/trips.json
"""
import json

import numpy as np
import polars as pl

from analysis.effects import BASIN, OUT
from analysis import data
from pipeline import clean

HOURS = 24
BIG = 150   # MW, net change of the whole plant fleet


def series(L, target):
    """Leftover of the basin as one hourly row: the mean over the stations that were working."""
    d = L.filter(pl.col('target') == target, pl.col('controls') == 'plant', pl.col('station').is_in(list(BASIN))).group_by('utc').agg(pl.col('left').mean(), pl.len().alias('n')).filter(pl.col('n') >= 2)
    return d.select('utc', 'left')


def find(units):
    """Hours where one unit's output drops to nothing, or comes back, and the fleet's day mean moves by BIG or more."""
    mw = units['mw'].to_numpy()
    out = []
    for name in clean.UNITS:
        x = np.nan_to_num(units[name].to_numpy())
        for i in range(HOURS, len(x) - HOURS):
            stop = x[i - 6:i].min() > 60 and x[i + 2:i + 14].max() < 15
            start = x[i - 12:i].max() < 15 and x[i + 6:i + 18].min() > 60
            if stop or start:
                net = mw[i + 1:i + 1 + HOURS].mean() - mw[i - HOURS:i].mean()
                if abs(net) >= BIG and (net < 0) == stop and (not out or i - out[-1][1] > HOURS or out[-1][0] != name):
                    out.append((name, i, net))
    out.sort(key=lambda e: e[1])
    keep = []
    for e in out:           # two units in one day are one event
        if not keep or e[1] - keep[-1][1] >= 2 * HOURS:
            keep.append(e)
    return keep


def change(left, i):
    a, b = left[i - HOURS:i], left[i + 1:i + 1 + HOURS]
    return np.nanmean(b) - np.nanmean(a) if (~np.isnan(a)).sum() >= 18 and (~np.isnan(b)).sum() >= 18 else np.nan


def run():
    L = pl.read_parquet(OUT / 'left.parquet')
    u = clean.read('units').filter(pl.col('utc').dt.year() <= data.LAST).sort('utc').upsample('utc', every='1h')
    events, mw, t = find(u), u['mw'].to_numpy(), u['utc']
    res, rng = dict(hours=HOURS, big=BIG), np.random.default_rng(2)
    for target in ('pm25', 'so2', 'no2'):
        left = u.select('utc').join(series(L, target), on='utc', how='left').sort('utc')['left'].to_numpy()
        rows = [(n, i, net, change(left, i)) for n, i, net in events]
        rows = [r for r in rows if not np.isnan(r[3])]
        d, net = np.array([r[3] for r in rows]), np.array([r[2] for r in rows])
        per = (d * net).sum() / (net ** 2).sum() * 100
        pick = rng.integers(0, len(d), (2000, len(d)))
        boot = (d[pick] * net[pick]).sum(1) / (net[pick] ** 2).sum(1) * 100
        calm = [i for i in rng.integers(HOURS, len(mw) - HOURS, 8000) if abs(mw[i + 1:i + 1 + HOURS].mean() - mw[i - HOURS:i].mean()) < 60 and min(abs(i - e[1]) for e in events) > 48]
        fake = np.array([c for c in (change(left, i) for i in calm) if not np.isnan(c)][:2000])
        sums = np.array([(rng.choice(fake, len(d)) * net).sum() / (net ** 2).sum() * 100 for _ in range(2000)])
        res[target] = dict(events=len(d), stops=int((net < 0).sum()), starts=int((net > 0).sum()), mean_size=float(abs(net).mean()), per_100mw=float(per), low=float(np.percentile(boot, 2.5)), high=float(np.percentile(boot, 97.5)),
                           stop_change=float(d[net < 0].mean()), start_change=float(d[net > 0].mean()), chance=float((abs(sums) >= abs(per)).mean()), placebo=len(fake))
        if target == 'pm25':
            res['list'] = [dict(unit=n, utc=str(t[i]), mw=round(float(m)), dust=round(float(x), 1)) for n, i, m, x in rows]
    return res


if __name__ == '__main__':
    r = run()
    (OUT / 'trips.json').write_text(json.dumps(r, indent=1), encoding='utf8')
    for k in ('pm25', 'so2', 'no2'):
        print(k, {a: round(b, 2) if isinstance(b, float) else b for a, b in r[k].items()})
