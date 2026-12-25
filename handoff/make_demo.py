"""Writes handoff/demo.json from the app's own data: python handoff/make_demo.py"""
import json, random, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import app

m = app.meta()
y = app.years('XK0001A')
keep = lambda d: {k: d[k] for k in ('station', 'date', 'dust', 'rank', 'monitor', 'temp', 'wind', 'mw', 'hours', 'usual', 'hours_temp', 'hours_mw', 'hours_wind', 'hours_from', 'files')}
since = {d: v for d, v in y['dust'].items() if d >= '2021-08-23'}
winter = sorted(d for d in since if d[5:7] in ('11', '12', '01', '02', '03') and y['mw'].get(d) is not None)
days = [max(y['dust'], key=y['dust'].get), max(since, key=since.get)] + sorted(random.Random(1).sample(winter, 12))
e = m['effects']
out = dict(note='Real results from the pipeline. days: the worst day, the worst day since plant output is published, and 12 winter days drawn at random, so some of them do not fit the finding.',
           question='Is it the power plant or the chimneys?',
           finding=dict(first_look=m['simple']['first'], plant_24h=e['plant']['All five']['24h'], cold=e['season']['All five'], cold_day_to_day=e['cold']['All five'], sorted_days=m['simple']['grid'],
                        hidden_effect=m['planted'], unit_stops=m['trips'], unseen_2025=m['unseen_2025'], towns=m['simple']['same'], wind=e['wind']),
           misses=dict(sulphur_dioxide=e['markers'], limits=['A steady part of the plants cannot be seen', 'A part below about 14% of the dust could be missed', 'Nobody measured chimneys here', 'Coarse ash and coal dust are not tested']),
           checks=m['checks']['checks'], stations=m['stations'], days=[keep(app.day('XK0001A', d)) for d in days], calendar=y['dust'])
(HERE / 'demo.json').write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding='utf8')
print((HERE / 'demo.json').stat().st_size // 1024, 'KB')
