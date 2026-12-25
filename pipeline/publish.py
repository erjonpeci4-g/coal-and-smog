"""Writes the small data file the app opens: app/air.sqlite. Nothing is written if a data test that matters failed.

Every reading keeps the raw file and row it came from, so any number in the app can be followed back.

python -m pipeline.publish
"""
import hashlib, json, sqlite3
from array import array
from datetime import datetime

import polars as pl

from analysis import data
from analysis.simple import PLANTS
from . import clean, fetch

RESULTS = clean.HERE / 'data' / 'results'
APP = clean.HERE / 'app' / 'air.sqlite'
NONE = -32768
SCHEMA = """
create table file(id integer primary key, name text, url text, sha256 text, fetched text);
create table day(station text, date text, dust real, hours blob, rows blob, monitor text, files text, n int, primary key(station, date)) without rowid;
create table weather(place text, date text, temp real, wind real, hours_temp blob, hours_wind blob, hours_from blob, hours_mix blob, primary key(place, date)) without rowid;
create table plant(date text primary key, mw real, hours blob, file int) without rowid;
create table usual(station text, month int, hours blob, primary key(station, month)) without rowid;
create table meta(key text primary key, value text) without rowid;
"""


def pack(hours, values, scale=1, kind='h', none=NONE):
    """24 whole numbers, one per local hour. In October one hour comes twice: the first is kept."""
    out = array(kind, [none] * 24)
    for h, v in zip(hours, values):
        if v is not None and v == v and out[h] == none:
            out[h] = round(v * scale)
    return out.tobytes()


def by_day(frame, keys, columns):
    f = frame.with_columns(data.LOCAL.dt.date().cast(pl.String).alias('date'), data.LOCAL.dt.hour().cast(pl.Int32).alias('hour')).sort(*keys, 'utc')
    return f.group_by(*keys, 'date', maintain_order=True).agg('hour', *columns)


def build(path):
    db = sqlite3.connect(path)
    db.executescript(SCHEMA)
    log, ids = {r['file']: r for r in fetch.log_rows()}, {}

    def file_id(name):
        if name not in ids:
            r = log[name]
            ids[name] = len(ids) + 1
            db.execute('insert into file values (?,?,?,?,?)', (ids[name], r['name'], r['url'], r['sha256'], r['fetched_at']))
        return ids[name]

    air = clean.read('air').filter(pl.col('pollutant') == 'pm25', pl.col('clean').is_not_null()).select('station', 'utc', 'clean', 'file', 'row', pl.lit('official').alias('monitor'))
    # The embassy stands in where the Prishtina station has no usable readings, up to 2018.
    e = clean.read('embassy').filter(pl.col('clean').is_not_null(), pl.col('utc') < datetime(2019, 1, 1)).select(pl.lit('XK0001A').alias('station'), 'utc', 'clean', 'file', pl.lit(-1, pl.Int64).alias('row'), pl.lit('embassy').alias('monitor'))
    official_days = by_day(air.filter(pl.col('station') == 'XK0001A'), ['station'], [pl.len().alias('n')]).filter(pl.col('n') >= 18)['date']
    e = e.with_columns(data.LOCAL.dt.date().cast(pl.String).alias('d')).filter(~pl.col('d').is_in(official_days.implode())).drop('d')
    air = pl.concat([air, e])
    d = by_day(air, ['station', 'monitor'], ['clean', 'row', 'file', pl.len().alias('n'), pl.col('clean').mean().alias('dust')])
    d = d.sort('station', 'date', 'n', 'monitor').unique(['station', 'date'], keep='last', maintain_order=True).sort('station', 'date')
    for r in d.iter_rows(named=True):
        files = [file_id(f) for f in dict.fromkeys(r['file'])]
        db.execute('insert into day values (?,?,?,?,?,?,?,?)', (r['station'], r['date'], round(r['dust'], 1) if r['n'] >= 18 else None, pack(r['hour'], r['clean'], 10), pack(r['hour'], r['row'], 1, 'i', -1), r['monitor'], json.dumps(files), r['n']))
    dates = d['date'].unique()

    w = by_day(clean.read('weather'), ['place'], [pl.col('temperature_2m').alias('t'), (pl.col('wind_speed_100m') * 3.6).alias('w'), pl.col('wind_direction_100m').alias('f'), pl.col('boundary_layer_height').alias('m')])
    for r in w.filter(pl.col('date').is_in(dates.implode())).iter_rows(named=True):
        mean = lambda c: round(sum(r[c]) / len(r[c]), 1)
        db.execute('insert into weather values (?,?,?,?,?,?,?,?)', (r['place'], r['date'], mean('t'), mean('w'), pack(r['hour'], r['t'], 10), pack(r['hour'], r['w'], 10), pack(r['hour'], r['f']), pack(r['hour'], r['m'])))

    c = by_day(clean.read('coal'), [], ['mw', pl.col('file').first()])
    for r in c.filter(pl.col('date').is_in(dates.implode())).iter_rows(named=True):
        db.execute('insert into plant values (?,?,?,?)', (r['date'], round(sum(r['mw']) / len(r['mw'])), pack(r['hour'], r['mw']), file_id(r['file'])))

    u = air.filter(pl.col('monitor') == 'official').with_columns(data.LOCAL.dt.month().alias('month'), data.LOCAL.dt.hour().alias('hour')).group_by('station', 'month', 'hour').agg(pl.col('clean').mean()).sort('station', 'month', 'hour')
    for (s, m), g in u.group_by('station', 'month', maintain_order=True):
        db.execute('insert into usual values (?,?,?)', (s, m, pack(g['hour'], g['clean'], 10)))

    st = clean.read('stations').sort('code')
    near = [round(min(clean.km(a, b, *p) for p in PLANTS.values()), 1) for a, b in st.select('lat', 'lon').iter_rows()]
    meta = {k: json.loads((RESULTS / f'{k}.json').read_text(encoding='utf8')) for k in ('effects', 'planted', 'trips', 'simple', 'unseen_2024', 'unseen_2025', 'checks')}
    meta['stations'] = st.with_columns(pl.Series('km_to_plant', near)).select('code', 'name', 'town', 'place', 'kind', 'lat', 'lon', 'km_to_plant').to_dicts()
    meta['rows'] = {n: clean.read(n).height for n in ('air', 'embassy', 'units', 'coal', 'weather', 'airport')}
    meta['complete'] = clean.read('air').filter(pl.col('pollutant') == 'pm25').group_by('station', pl.col('stamp').dt.year().alias('year')).agg((pl.col('clean').is_not_null().sum() / 8760).round(3).alias('share')).filter(pl.col('year') >= 2015, pl.col('year') <= 2025).sort('station', 'year').to_dicts()
    db.executemany('insert into meta values (?,?)', [(k, json.dumps(v, ensure_ascii=False)) for k, v in sorted(meta.items())])
    db.commit()
    db.execute('vacuum')
    db.close()


def main():
    checks = json.loads((RESULTS / 'checks.json').read_text(encoding='utf8'))
    if not checks['publish']:
        failed = [c['name'] for c in checks['checks'] if c['blocks'] and not c['ok']]
        return dict(published=False, why=failed)
    tmp = APP.with_suffix('.new')
    tmp.unlink(missing_ok=True)
    build(tmp)
    sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else ''
    before, after = sha(APP), sha(tmp)
    if before == after:
        tmp.unlink()
    else:
        tmp.replace(APP)
    return dict(published=True, changed=before != after, sha256=after[:12], megabytes=round(APP.stat().st_size / 1e6, 1))


if __name__ == '__main__':
    print(main())
