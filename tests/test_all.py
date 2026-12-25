"""python -m pytest -q        Tests on made-up data, and on the real tables when they are there."""
import json, sqlite3, sys, threading
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import numpy as np
import polars as pl
import pytest

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
import app
from analysis import effects
from pipeline import checks, clean, fetch, publish

real = pytest.mark.skipif(not clean.exists('air'), reason='run the pipeline first')


# --- time and place ---
@pytest.mark.parametrize('stamp, utc', [
    ('2015-01-10 12:00', '2015-01-10 13:00'),    # stamps ran 2 hours behind local time
    ('2019-01-10 12:00', '2019-01-10 11:00'),    # on local time
    ('2019-07-10 12:00', '2019-07-10 10:00'),
    ('2022-01-10 12:00', '2022-01-10 12:00'),    # 1 hour behind it
    ('2025-01-10 12:00', '2025-01-10 10:00')])   # 1 hour ahead of it
def test_clock_errors_are_taken_off(stamp, utc):
    d = pl.DataFrame({'stamp': [datetime.fromisoformat(stamp)]}).with_columns(pl.col('stamp').cast(clean.US)).with_columns(clean.to_utc().alias('utc'))
    assert d['utc'][0] == datetime.fromisoformat(utc)


def test_hour_that_does_not_exist_is_empty():
    d = pl.DataFrame({'stamp': [datetime(2019, 3, 31, 2)]}).with_columns(pl.col('stamp').cast(clean.US)).with_columns(clean.to_utc().alias('utc'))
    assert d['utc'][0] is None


def test_position_written_as_degrees_minutes_seconds():
    assert clean.from_dms(42.385586) == pytest.approx(42 + 38 / 60 + 55.86 / 3600)


# --- flags ---
def flags(pm25, pm10=None, validity=None, station='XK0002A', year=2019):
    n = len(pm25)
    t = [datetime(year, 5, 1) + timedelta(hours=i) for i in range(n)]
    one = lambda p, v: pl.DataFrame(dict(station=station, pollutant=p, stamp=t, utc=t, value=v, validity=validity or [1] * n), schema_overrides={'value': pl.Float64})
    d = pl.concat([one('pm25', pm25)] + ([one('pm10', pm10)] if pm10 else []))
    return clean.flag_air(d).filter(pl.col('pollutant') == 'pm25').sort('stamp')['flag'].to_list()


def test_good_readings_pass():
    assert flags([10, 12, 11, 14]) == ['ok'] * 4


def test_bad_readings_are_flagged():
    assert flags([10, 9999, 11, 14])[1] == 'impossible'
    assert flags([10, 7, 7, 7, 7, 7, 7, 14]) == ['ok'] + ['stuck'] * 6 + ['ok']
    assert flags([10, 700, 11, 14])[1] == 'spike'
    assert flags([10, 90, 11, 14], [20, 30, 20, 20])[1] == 'pm25_over_pm10'
    assert flags([10, 12, 11, 14], validity=[1, -1, 1, 1])[1] == 'source'
    assert set(flags([10, 12, 11, 14], station='XK0001A', year=2016)) == {'bad_year'}


# --- fetching ---
class Site(BaseHTTPRequestHandler):
    text, down, asked = b'one', False, 0

    def do_GET(self):
        Site.asked += 1
        self.send_response(404 if Site.down else 200)
        self.end_headers()
        self.wfile.write(Site.text)

    def log_message(self, *a):
        pass


@pytest.fixture
def site(tmp_path, monkeypatch):
    monkeypatch.setattr(fetch, 'RAW', tmp_path)
    monkeypatch.setattr(fetch, 'REFILL', {})
    Site.text, Site.down, Site.asked = b'one', False, 0
    s = HTTPServer(('127.0.0.1', 0), Site)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{s.server_port}/a'
    s.shutdown()


def test_raw_copies_are_kept_and_only_new_ones_added(site):
    ask = lambda **k: fetch.get('src', 'a.txt', site, gap=0, **k)
    first, state = ask()
    assert state == 'new' and ask()[1] == 'same'
    Site.text = b'two'
    second, state = ask()
    assert state == 'new' and first.read_bytes() == b'one' and second.read_bytes() == b'two'
    asked = Site.asked
    assert ask(final=True)[1] == 'kept' and Site.asked == asked          # a finished period is not asked for again
    fetch.REFILL['src'] = 'a'
    Site.text = b'three'
    assert ask(final=True)[1] == 'new'                                   # unless we say so


def test_a_failed_source_keeps_the_last_good_copy(site):
    good, _ = fetch.get('src', 'a.txt', site, gap=0)
    Site.down = True
    with pytest.raises(OSError):
        fetch.get('src', 'a.txt', site, gap=0)
    assert fetch.newest()[('src', 'a.txt')]['file'] == f'src/{good.name}' and good.read_bytes() == b'one'


# --- publishing ---
def test_nothing_is_published_when_a_test_fails(tmp_path, monkeypatch):
    (tmp_path / 'checks.json').write_text(json.dumps(dict(publish=False, checks=[dict(name='clock', ok=False, blocks=True)])))
    old = tmp_path / 'air.sqlite'
    old.write_bytes(b'old data')
    monkeypatch.setattr(publish, 'RESULTS', tmp_path)
    monkeypatch.setattr(publish, 'APP', old)
    assert publish.main() == dict(published=False, why=['clock']) and old.read_bytes() == b'old data'


def test_empty_table_is_refused():
    with pytest.raises(ValueError):
        clean.write('nothing', pl.DataFrame({'a': []}))


# --- analysis ---
def test_slope_finds_a_known_effect():
    rng, n = np.random.default_rng(0), 24 * 700
    t = rng.normal(size=n)
    j = pl.DataFrame(dict(utc=[datetime(2022, 1, 1) + timedelta(hours=i) for i in range(n)], t=t, r=.5 * t + rng.normal(size=n)))
    e = effects.slope([j])
    assert e['low'] < .5 < e['high'] and e['high'] - e['low'] < .1


def test_folds_keep_a_fortnight_together():
    day = np.repeat(np.arange(14 * 20), 24)
    fold, g = effects.data.folds(day)
    assert all(len(set(fold[g == k])) == 1 for k in np.unique(g)) and set(fold) == set(range(5))


# --- the real data ---
@real
def test_clock_check_catches_an_uncorrected_year():
    air, weather = clean.read('air'), clean.read('weather')
    broken = air.with_columns(pl.when(pl.col('stamp').dt.year() == 2025).then(pl.col('utc') + pl.duration(hours=2)).otherwise('utc').alias('utc'))
    lags = checks.clock_lags(broken, weather)
    assert lags[2025] == 2 and lags[2024] == 0


@pytest.fixture(scope='module')
def shown():
    if not app.DATA.exists():
        pytest.skip('no app data yet')
    return app


def test_every_shown_reading_leads_back_to_its_raw_row(shown):
    d = shown.day('XK0009A', '2020-01-04')
    assert d['dust'] == pytest.approx(169.7, abs=.1) and len(d['files']) == 1
    raw = next((r for r in fetch.log_rows() if r['name'] == d['files'][0]['name'] and r['sha256'] == d['files'][0]['sha256']), None)
    if raw is None:
        pytest.skip('no raw files here')
    values = pl.read_parquet(fetch.RAW / raw['file'])['Value'].cast(pl.Float64)
    for v, row in zip(d['hours'], d['rows']):
        assert v == pytest.approx(values[row], abs=.051)


def test_app_answers(shown):
    m = shown.meta()
    assert m['checks']['publish'] and len(m['stations']) == 12
    y = shown.years('XK0001A')
    assert len(y['dust']) > 3000 and max(y['dust'], key=y['dust'].get) == '2017-01-29'
    assert shown.day('XK0001A', '2017-01-29')['monitor'] == 'embassy' and shown.day('XK0001A', '2017-01-29')['mw'] is None
    with pytest.raises(KeyError):
        shown.years("x' or 1=1")


def test_page_has_both_languages_complete():
    page = (HERE / 'app' / 'page.html').read_text(encoding='utf8')
    en, sq = page.split('\nen: {')[1].split('\nsq: {')[0], page.split('\nsq: {')[1].split('\n}};')[0]
    import re
    keys = lambda t: sorted(set(re.findall(r'(?:^  |, )(\w+): ', t, re.M)))
    assert 'dtitle' in keys(en) and set(keys(en)) == set(keys(sq))
