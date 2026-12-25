"""Turns the raw files into clean Delta tables. Every reading is kept: a bad one gets a flag, never a silent delete.

The faults handled here were all found in the real files:
  clock    the time stamps are not on one clock. They ran on local time until the end of August 2020, one hour behind
           it until the end of 2024 and one hour ahead of it in 2025 (see CLOCK and checks.clock)
  place    five stations are listed with degrees, minutes and seconds written as if they were one decimal number
  year     the 2016 file for Prishtina does not follow the weather or the embassy's monitor next door
  stuck, impossible, spike, pm25_over_pm10, source: see flag_air
"""
import gzip, json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from math import cos, hypot, radians
from pathlib import Path

import polars as pl
from deltalake import DeltaTable, write_deltalake

from . import fetch, sources

HERE = Path(__file__).resolve().parent.parent
TABLES = HERE / 'data' / 'tables'
REF = HERE / 'reference'
US = pl.Datetime('us')
CODE = {v: k.lower().replace('.', '') for k, v in sources.POLLUTANTS.items()}
LIMIT = {'pm25': 1000, 'pm10': 1500, 'so2': 1500, 'no2': 1000, 'o3': 500}
STUCK = 6  # equal readings in a row
# From this time stamp on, the stamp is this many hours ahead of Kosovo local time.
CLOCK = [(datetime(2015, 1, 1), -2), (datetime(2016, 1, 1), 0), (datetime(2020, 9, 1), -1), (datetime(2025, 1, 1), 1)]
BAD_YEARS = [('XK0001A', 2016)]


# --- tables ---------------------------------------------------------------------------------------------------------

def table(name):
    return str(TABLES / name)


def read(name):
    return pl.read_delta(table(name))


def exists(name):
    return DeltaTable.is_deltatable(table(name))


def built_from(name):
    """Which raw files each part of a table was built from, so that only parts with new files are built again."""
    path = TABLES / f'{name}.from.json'
    return json.loads(path.read_text()) if path.exists() else {}


def write(name, frame, part=None, value=None, made_from=None):
    """Replaces the whole table, or only one part of it. Delta keeps the versions before."""
    if frame.is_empty():
        raise ValueError(f'{name} would be empty, so the old table stays')
    TABLES.mkdir(parents=True, exist_ok=True)
    how = dict(partition_by=part) if part else {}
    if part and exists(name):
        how['predicate'] = f"{part} = '{value}'"
    write_deltalake(table(name), frame.to_arrow(), mode='overwrite', **how)
    if made_from is not None:
        state = built_from(name)
        state[value or 'all'] = made_from
        (TABLES / f'{name}.from.json').write_text(json.dumps(state, indent=0))


def files(source, starts=''):
    return sorted((r for (s, n), r in fetch.newest().items() if s == source and n.startswith(starts)), key=lambda r: r['name'])


# --- time and place -------------------------------------------------------------------------------------------------

def to_utc(stamp='stamp'):
    """Local time stamp with its known error taken off, then to UTC. Hours that do not exist in local time become null."""
    off = pl.lit(None, pl.Int64)
    for start, hours in CLOCK:
        off = pl.when(pl.col(stamp) >= start).then(pl.lit(hours, pl.Int64)).otherwise(off)
    local = pl.col(stamp) - pl.duration(hours=off)
    return local.dt.replace_time_zone('Europe/Belgrade', ambiguous='earliest', non_existent='null').dt.convert_time_zone('UTC').dt.replace_time_zone(None).cast(US)


def km(lat1, lon1, lat2, lon2):
    return hypot((lat1 - lat2) * 111.2, (lon1 - lon2) * 111.2 * cos(radians(42.6)))


def from_dms(x):
    """42.385586 was meant as 42 degrees, 38 minutes, 55.86 seconds."""
    d = int(x)
    rest = f'{x - d:.6f}'[2:]
    return d + int(rest[:2]) / 60 + int(rest[2:]) / 1e4 * 100 / 3600


def stations():
    raw = pl.read_csv(gzip.open(fetch.RAW / files('stations')[-1]['file']).read(), infer_schema_length=0).filter(pl.col('country_iso_code') == 'XK')
    raw = raw.select(pl.col('eoi_code').alias('code'), *[pl.col(c).cast(pl.Float64).alias('listed_' + c[:3]) for c in ('latitude', 'longitude')])
    ref = pl.read_csv(REF / 'stations.csv').join(raw, on='code')
    towns = {r['name']: (r['lat'], r['lon']) for r in pl.read_csv(REF / 'places.csv').iter_rows(named=True)}
    rows = []
    for r in ref.iter_rows(named=True):
        lat, lon, town = r['listed_lat'], r['listed_lon'], towns[r['town']]
        far = km(lat, lon, *town)
        if far > 8:
            lat, lon = from_dms(lat), from_dms(lon)
        rows.append({**r, 'lat': round(lat, 5), 'lon': round(lon, 5), 'listed_km_off': round(far, 1), 'km_off': round(km(lat, lon, *town), 1)})
    out = pl.DataFrame(rows)
    write('stations', out)
    return out


# --- air ------------------------------------------------------------------------------------------------------------

def flag_air(d):
    """One flag per reading, the first that applies. d has one station: pollutant, stamp, value, validity."""
    d = d.sort('pollutant', 'stamp')
    v, by = pl.col('value'), 'pollutant'
    d = d.with_columns((v != v.shift()).fill_null(True).cum_sum().over(by).alias('run')).with_columns(pl.len().over(by, 'run').alias('same'))
    limit = pl.col('pollutant').replace_strict(LIMIT, return_dtype=pl.Float64)
    before, after = v.shift().over(by), v.shift(-1).over(by)
    pm10 = d.filter(pl.col('pollutant') == 'pm10', pl.col('validity') > 0).select('stamp', pl.col('value').alias('pm10'), pl.lit('pm25').alias('pollutant'))
    d = d.join(pm10, on=['pollutant', 'stamp'], how='left')
    bad_year = pl.any_horizontal([pl.lit(False)] + [(pl.col('station') == s) & (pl.col('stamp').dt.year() == y) for s, y in BAD_YEARS])
    return d.with_columns(
        pl.when(pl.col('validity') < 1).then(pl.lit('source'))
        .when(pl.col('utc').is_null()).then(pl.lit('no_such_hour'))
        .when(bad_year).then(pl.lit('bad_year'))
        .when((v < -5) | (v > limit)).then(pl.lit('impossible'))
        .when(pl.col('same') >= STUCK).then(pl.lit('stuck'))
        .when((v > 200) & (v > 10 * before) & (v > 10 * after)).then(pl.lit('spike'))
        .when(v > 1.25 * pl.col('pm10') + 10).then(pl.lit('pm25_over_pm10'))
        .otherwise(pl.lit('ok')).alias('flag')).drop('run', 'same', 'pm10')


def air():
    """Builds only the stations whose files changed. Returns their codes."""
    state, todo = built_from('air'), []
    for code in pl.read_csv(REF / 'stations.csv')['code']:
        raw = files('eea_air', f'SPO-{code}_')
        ids = sorted(r['sha256'][:12] for r in raw)
        if state.get(code) == ids and exists('air'):
            continue
        parts = []
        for r in raw:
            parts.append(pl.read_parquet(fetch.RAW / r['file']).with_row_index('row').select(
                pl.lit(code).alias('station'), pl.col('Pollutant').replace_strict(CODE, return_dtype=pl.String).alias('pollutant'),
                pl.col('Start').cast(US).alias('stamp'), pl.col('Value').cast(pl.Float64).alias('value'), pl.col('Validity').cast(pl.Int32).alias('validity'),
                pl.lit(r['file']).alias('file'), pl.col('row').cast(pl.Int64)))
        d = pl.concat(parts).filter(pl.col('stamp').dt.year() >= sources.FIRST).with_columns(to_utc().alias('utc'))
        d = flag_air(d).with_columns(pl.when(pl.col('flag') == 'ok').then(pl.max_horizontal('value', 0.0)).alias('clean'))
        write('air', d, 'station', code, ids)
        todo.append(code)
    return todo


def embassy():
    """The US Embassy's own monitor. Its times mark the end of the hour, ours mark the start."""
    raw = [r for r in files('openaq', 'location-') if not r['name'].startswith('location-7931')]
    ids = [len(raw), max(r['fetched_at'] for r in raw)]
    if built_from('embassy').get('all') == ids:
        return False

    def one(r):
        return pl.read_csv(gzip.open(fetch.RAW / r['file']).read(), columns=['datetime', 'parameter', 'value'], schema_overrides={'value': pl.Float64}).with_columns(pl.lit(r['file']).alias('file'))
    with ThreadPoolExecutor(12) as pool:
        d = pl.concat(pool.map(one, raw)).filter(pl.col('parameter') == 'pm25')
    d = d.with_columns((pl.col('datetime').str.to_datetime('%Y-%m-%dT%H:%M:%S%z', time_zone='UTC').dt.replace_time_zone(None).cast(US) - pl.duration(hours=1)).alias('utc'))
    d = d.unique('utc', keep='first', maintain_order=True).sort('utc').with_columns(pl.when(pl.col('value').is_between(-5, 1000)).then(pl.max_horizontal('value', 0.0)).alias('clean'))
    write('embassy', d.select('utc', 'value', 'clean', 'file'), made_from=ids)
    return True


# --- power ----------------------------------------------------------------------------------------------------------

UNITS = ['A3', 'A4', 'A5', 'B1', 'B2']


def units():
    """KOSTT's sheet: one row per local hour, 1 to 24. Rows are counted within the day, so 23 and 25 hour days come out right."""
    r = files('kostt')[-1]
    if built_from('units').get('all') == r['sha256']:
        return False
    d = pl.read_excel(fetch.RAW / r['file'], has_header=False, engine='openpyxl', infer_schema_length=0, drop_empty_rows=False, drop_empty_cols=False)
    d = d.select(d.columns[-7:]).rename(dict(zip(d.columns[-7:], ['hour', *UNITS, 'day']))).with_row_index('row')
    d = d.with_columns(pl.col('hour').cast(pl.Int32, strict=False), pl.col('day').str.slice(0, 10).str.to_date('%Y-%m-%d', strict=False), *[pl.col(u).cast(pl.Float64, strict=False) for u in UNITS]).drop_nulls(['hour', 'day'])
    first = d.filter(pl.struct('day', 'hour', *UNITS).is_first_distinct())
    first = first.with_columns((pl.col('hour') < pl.col('hour').shift().fill_null(0)).cum_sum().alias('block'))
    blocks = first.group_by('block', maintain_order=True).agg(pl.col('day').mode().first()).sort('block')   # a row with its neighbour's date
    days = [blocks['day'][0]]
    for day in blocks['day'][1:]:
        due = days[-1] + timedelta(days=1)
        # 10 to 13 January 2025 are typed as 2024. The sheet is in order, so the day before tells the year.
        days.append(due if day != due and (day.month, day.day) == (due.month, due.day) else day)
    first = first.join(blocks.select('block', pl.Series('block_day', days)), on='block').sort('row').with_columns(pl.int_range(pl.len()).over('block_day').alias('i'))
    n = first.with_columns(pl.len().over('block_day').alias('n')).filter(pl.col('n').is_between(20, 25))
    n = n.with_columns((pl.col('block_day').cast(US).dt.replace_time_zone('Europe/Belgrade').dt.convert_time_zone('UTC').dt.replace_time_zone(None) + pl.duration(hours=pl.col('i'))).cast(US).alias('utc'))
    out = n.select('utc', *UNITS, 'row', (pl.col('day') != pl.col('block_day')).alias('date_fixed')).unique('utc', keep='first', maintain_order=True).sort('utc')
    out = out.with_columns(pl.sum_horizontal(UNITS).alias('mw'))
    write('units', out, made_from=r['sha256'])
    return {'rows_in': d.height, 'repeated': d.height - first.height, 'date_fixed': int(out['date_fixed'].sum()), 'rows_out': out.height}


def coal():
    raw = files('energy_charts')
    ids = [r['sha256'][:12] for r in raw]
    if built_from('coal').get('all') == ids:
        return False
    parts = []
    for r in raw:
        series = json.loads((fetch.RAW / r['file']).read_text(encoding='utf8'))
        x = next(s['xAxisValues'] for s in series if s.get('xAxisValues'))   # written once, on the first series
        for s in series:
            if isinstance(s.get('name'), dict) and 'lignite' in s['name']['en']:
                parts.append(pl.DataFrame({'ms': x[:len(s['data'])], 'mw': s['data'][:len(x)]}, schema={'ms': pl.Int64, 'mw': pl.Float64}, strict=False).with_columns(pl.lit(r['file']).alias('file')))
    d = pl.concat(parts).with_columns(pl.from_epoch('ms', time_unit='ms').cast(US).alias('utc')).drop_nulls('mw').unique('utc', keep='last', maintain_order=True).sort('utc')
    write('coal', d.select('utc', 'mw', 'file'), made_from=ids)
    return True


# --- weather --------------------------------------------------------------------------------------------------------

def weather():
    raw = files('weather')
    ids = [r['sha256'][:12] for r in raw]
    if built_from('weather').get('all') == ids:
        return False
    parts = []
    for r in raw:
        h = json.loads((fetch.RAW / r['file']).read_text())['hourly']
        d = pl.DataFrame(h, schema_overrides={c: pl.Float64 for c in sources.WEATHER}).with_columns(pl.col('time').str.to_datetime('%Y-%m-%dT%H:%M').cast(US).alias('utc'))
        parts.append(d.select(pl.lit(r['name'].rsplit('_', 1)[0]).alias('place'), 'utc', *sources.WEATHER))
    write('weather', pl.concat(parts).unique(['place', 'utc'], maintain_order=True).sort('place', 'utc'), made_from=ids)
    return True


def airport():
    """Two reports an hour. Direction is averaged as an arrow, so 350 and 10 degrees give north, not south."""
    raw = files('airport')
    ids = [r['sha256'][:12] for r in raw]
    if built_from('airport').get('all') == ids:
        return False
    num = {c: pl.Float64 for c in ('tmpf', 'drct', 'sknt', 'vsby')}
    d = pl.concat([pl.read_csv(fetch.RAW / r['file'], null_values=['M'], schema_overrides=num) for r in raw])
    d = d.with_columns(pl.col('valid').str.to_datetime('%Y-%m-%d %H:%M').cast(US).alias('t')).unique('t', maintain_order=True).filter(pl.col('sknt').is_between(0, 80) | pl.col('sknt').is_null())
    a = pl.col('drct').radians()
    d = d.group_by(pl.col('t').dt.truncate('1h').alias('utc')).agg((pl.col('sknt').mean() * 0.5144).alias('wind'), a.sin().mean().alias('sin'), a.cos().mean().alias('cos'),
                                                                 ((pl.col('tmpf').mean() - 32) / 1.8).alias('temp'), pl.col('vsby').mean().alias('visibility'))
    write('airport', d.with_columns((pl.arctan2('sin', 'cos').degrees() % 360).alias('from')).drop('sin', 'cos').sort('utc'), made_from=ids)
    return True


def official():
    """Monthly gross output of the coal plants from the Agency of Statistics, to check the hourly figures against."""
    r = files('ask', 'tab01.px.json')[-1]
    d = json.loads((fetch.RAW / r['file']).read_text('utf-8-sig'))
    months = list(d['dimension'][d['id'][1]]['category']['label'].values())
    write('official_month', pl.DataFrame({'month': months, 'gwh': d['value'][:len(months)]}, schema={'month': pl.String, 'gwh': pl.Float64}, strict=False)
          .with_columns(pl.col('month').str.replace_all(r'\D', '').str.replace(r'^(\d{4})(\d\d)$', '$1-$2')).sort('month'))   # one label is written 202308, not 2023M08
    return True


ALL = [stations, air, embassy, units, coal, weather, airport, official]
if __name__ == '__main__':
    import time
    for step in ALL:
        t = time.time()
        out = step()
        print(step.__name__, out if not isinstance(out, pl.DataFrame) else out.height, round(time.time() - t, 1), 's', flush=True)
