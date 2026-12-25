"""One row per hour with weather, calendar and power plant output, shared by every analysis."""
import numpy as np
import polars as pl

from pipeline import clean
from pipeline.sources import LAST

LOCAL = pl.col('utc').dt.replace_time_zone('UTC').dt.convert_time_zone('Europe/Belgrade')
WARM = 15  # degrees: below this day mean, homes start to need heat

MIX = ['relative_humidity_2m', 'precipitation', 'surface_pressure', 'wind_speed_10m', 'wind_speed_100m', 'boundary_layer_height', 'sin', 'cos', 'wind6', 'mix6', 'mix24', 'rain12', 'airport_wind']
CALENDAR = ['hour', 'weekday', 'doy', 'day']
TEMPERATURE = ['temperature_2m', 't24']


def hours(place='basin'):
    w = clean.read('weather').filter(pl.col('place') == place).sort('utc')
    roll = lambda c, h, f='mean': getattr(pl.col(c), f'rolling_{f}_by')('utc', h)
    w = w.join(clean.read('airport').select('utc', pl.col('wind').alias('airport_wind')), on='utc', how='left').join(clean.read('coal').select('utc', 'mw'), on='utc', how='left').sort('utc')
    w = w.with_columns(roll('temperature_2m', '24h').alias('t24'), roll('wind_speed_100m', '6h').alias('wind6'), roll('boundary_layer_height', '6h').alias('mix6'),
                       roll('boundary_layer_height', '24h').alias('mix24'), roll('precipitation', '12h', 'sum').alias('rain12'),
                       *[(roll('mw', f'{h}h') / 100).alias(f'mw{h}') for h in (6, 24, 72)])
    a = pl.col('wind_direction_100m').radians()
    return w.with_columns(a.sin().alias('sin'), a.cos().alias('cos'), LOCAL.dt.hour().alias('hour'), LOCAL.dt.weekday().alias('weekday'), LOCAL.dt.ordinal_day().alias('doy'),
                          LOCAL.dt.year().alias('year'), LOCAL.dt.month().alias('month'), LOCAL.dt.date().alias('date'), pl.col('utc').dt.epoch('d').alias('day'),
                          pl.max_horizontal(WARM - pl.col('t24'), 0.0).alias('cold'))


def fingerprint(*names):
    """Changes only when values up to the last analysed year change, so newer plant data does not restart the analysis."""
    out = []
    for n in names:
        d = clean.read(n).filter(pl.col('utc').dt.year() <= LAST)
        d = d.select('station', 'pollutant', 'utc', 'clean') if n == 'air' else d.drop('file', 'row', strict=False)
        out.append(f'{n} {d.height} {int(np.bitwise_xor.reduce(d.hash_rows(1).to_numpy()))}')
    return out


def readings(station, pollutant):
    return clean.read('air').filter(pl.col('station') == station, pl.col('pollutant') == pollutant, pl.col('clean').is_not_null()).select('utc', pl.col('clean').alias('y'))


def folds(day, k=5, seed=0):
    """Whole fortnights go to one fold, so an hour is never predicted from the hour next to it."""
    g = np.asarray(day) // 14
    u = np.unique(g)
    return np.random.default_rng(seed).permutation(len(u))[np.searchsorted(u, g)] % k, g
