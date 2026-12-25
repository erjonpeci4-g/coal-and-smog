"""Can the dust of a year the model has never seen be told from weather alone, and does knowing the plant's output help?

Simple guess: the usual value for that station, month and hour in the years before.
Settings were fixed on 2024 (python -m analysis.unseen 2024). 2025 was scored once (python -m analysis.unseen 2025).
"""
import json, os, sys

os.environ.setdefault('OMP_NUM_THREADS', '1')
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import polars as pl

from analysis import data
from analysis.effects import BASIN, OUT, model

WEATHER = data.MIX + data.TEMPERATURE + ['hour', 'weekday', 'doy']
PLANT = ['mw6', 'mw24', 'mw72']


def station(args):
    code, year = args
    d = data.hours().filter(pl.col('mw72').is_not_null()).join(data.readings(code, 'pm25'), on='utc').sort('utc')
    train, test = d.filter(pl.col('year') < year), d.filter(pl.col('year') == year)
    usual = train.group_by('month', 'hour').agg(pl.col('y').mean().alias('usual'))
    test = test.join(usual, on=['month', 'hour'], how='left').sort('utc')
    cols = {'weather': WEATHER, 'weather_plant': WEATHER + PLANT}
    for name, c in cols.items():
        test = test.with_columns(pl.Series(name, model().fit(train.select(c).to_numpy().astype(float), train['y'].to_numpy()).predict(test.select(c).to_numpy().astype(float))))
    return test.select(pl.lit(code).alias('station'), 'utc', 'date', 'y', 'usual', *cols)


def run(year):
    with ThreadPoolExecutor(4) as pool:
        d = pl.concat(pool.map(station, [(s, year) for s in BASIN]))
    day = d.group_by('station', 'date').agg(pl.col('y', 'usual', 'weather', 'weather_plant').mean(), pl.len().alias('n')).filter(pl.col('n') >= 18).sort('date', 'station')
    rng, g = np.random.default_rng(3), day['date'].dt.epoch('d').to_numpy() // 14
    u, i = np.unique(g, return_inverse=True)
    err = {k: np.abs((day['y'] - day[k]).to_numpy()) for k in ('usual', 'weather', 'weather_plant')}
    n = np.bincount(i)
    s = {k: np.bincount(i, e) for k, e in err.items()}
    pick = rng.integers(0, len(u), (2000, len(u)))
    gain = lambda a, b: [float(x) for x in np.percentile(1 - s[b][pick].sum(1) / s[a][pick].sum(1), [2.5, 97.5])]
    return dict(year=year, days=day.height, hours=d.height, mean=float(day['y'].mean()), error={k: float(e.mean()) for k, e in err.items()},
                weather_better_than_usual=dict(by=float(1 - err['weather'].mean() / err['usual'].mean()), range=gain('usual', 'weather')),
                plant_adds=dict(by=float(1 - err['weather_plant'].mean() / err['weather'].mean()), range=gain('weather', 'weather_plant')))


if __name__ == '__main__':
    year = int(sys.argv[1])
    r = run(year)
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f'unseen_{year}.json').write_text(json.dumps(r, indent=1))
    print(json.dumps(r, indent=1))
