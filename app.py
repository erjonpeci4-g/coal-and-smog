"""Serves the page and the ready-made data file. Only Python's own library is used."""
import json, sqlite3, sys
from array import array
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

HERE = Path(__file__).resolve().parent
DATA = HERE / 'app' / 'air.sqlite'
PORT = 8034
FIXED = {'/': ('page.html', 'text/html; charset=utf-8'), '/Overpass.ttf': ('fonts/Overpass.ttf', 'font/ttf')}


def ask(sql, *args):
    db = sqlite3.connect(f'file:{DATA.as_posix()}?mode=ro', uri=True)
    db.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in db.execute(sql, args)]
    finally:
        db.close()


def unpack(blob, scale=1, kind='h', none=-32768):
    return [None if v == none else v / scale if scale > 1 else v for v in array(kind, blob)] if blob else [None] * 24


def meta():
    return {r['key']: json.loads(r['value']) for r in ask('select * from meta')}


def years(station):
    """Every day of one station, for the calendar."""
    d = ask('select date, dust, monitor from day where station = ? order by date', station)
    if not d:
        raise KeyError(station)
    return dict(station=station, dust={r['date']: r['dust'] for r in d if r['dust'] is not None}, embassy=[r['date'] for r in d if r['monitor'] == 'embassy' and r['dust'] is not None],
                mw={r['date']: r['mw'] for r in ask('select date, mw from plant')})


def day(station, date):
    """One day, hour by hour, with the raw file and row behind every reading."""
    d, p = ask('select * from day where station = ? and date = ?', station, date), ask('select * from plant where date = ?', date)
    place = next((s['place'] for s in meta()['stations'] if s['code'] == station), None)
    if place is None:
        raise KeyError(station)
    w = ask('select * from weather where place = ? and date = ?', place, date)
    out = dict(station=station, date=date, dust=None, hours=[None] * 24, rows=[None] * 24, files=[], monitor=None, temp=None, wind=None, mw=None, hours_temp=[None] * 24, hours_wind=[None] * 24, hours_from=[None] * 24, hours_mix=[None] * 24, hours_mw=[None] * 24, plant_file=None, rank=None)
    if d:
        d = d[0]
        ids = json.loads(d['files'])
        out.update(dust=d['dust'], hours=unpack(d['hours'], 10), rows=unpack(d['rows'], 1, 'i', -1), monitor=d['monitor'], files=ask(f"select name, url, fetched, sha256 from file where id in ({','.join('?' * len(ids))})", *ids))
        if d['dust'] is not None:
            out['rank'] = ask('select count(*) + 1 as n from day where station = ? and dust > ?', station, d['dust'])[0]['n']
    if w:
        w = w[0]
        out.update(temp=w['temp'], wind=w['wind'], hours_temp=unpack(w['hours_temp'], 10), hours_wind=unpack(w['hours_wind'], 10), hours_from=unpack(w['hours_from']), hours_mix=unpack(w['hours_mix']))
    if p:
        out.update(mw=p[0]['mw'], hours_mw=unpack(p[0]['hours']), plant_file=ask('select name, url, fetched, sha256 from file where id = ?', p[0]['file'])[0])
    u = ask('select hours from usual where station = ? and month = ?', station, int(date[5:7]))
    out['usual'] = unpack(u[0]['hours'], 10) if u else [None] * 24
    return out


class Page(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        try:
            if url.path in FIXED:
                name, kind = FIXED[url.path]
                return self.send(200, (HERE / 'app' / name).read_bytes(), kind)
            route = {'/api/state': lambda: {'ok': True}, '/api/meta': meta, '/api/years': lambda: years(q['station']), '/api/day': lambda: day(q['station'], q['date'])}.get(url.path)
            if not route:
                return self.send(404, b'{"error": "not found"}')
            self.send(200, json.dumps(route(), ensure_ascii=False).encode())
        except (KeyError, ValueError, IndexError):
            self.send(400, b'{"error": "unknown station or date"}')

    def send(self, code, body, kind='application/json; charset=utf-8'):
        self.send_response(code)
        for k, v in {'Content-Type': kind, 'Content-Length': str(len(body)), 'Cache-Control': 'no-cache'}.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


if __name__ == '__main__':
    if not DATA.exists():
        sys.exit('app/air.sqlite is missing. Run: python run.py')
    print(f'http://127.0.0.1:{PORT}', flush=True)
    ThreadingHTTPServer(('127.0.0.1', PORT), Page).serve_forever()
