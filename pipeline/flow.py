"""The whole pipeline, run by Prefect: fetch, clean, test, analyse, publish.

Each source is fetched on its own. If one fails, the last good copy is used and the run says so.
Only parts whose inputs changed are built again.
"""
import json, subprocess, sys, time

from prefect import flow, task

from analysis import data
from . import checks, clean, fetch, get, publish, sources

RESULTS = clean.HERE / 'data' / 'results'
STEPS = {'effects': ['analysis.effects'], 'planted': ['analysis.planted'], 'trips': ['analysis.trips'], 'simple': ['analysis.simple'], 'unseen_2024': ['analysis.unseen', '2024'], 'unseen_2025': ['analysis.unseen', '2025']}


@task(task_run_name='fetch {source}', retries=1, retry_delay_seconds=20)
def fetch_one(source):
    return get.run(source)


@task(task_run_name='clean {name}')
def clean_one(name):
    start = time.time()
    out = getattr(clean, name)()
    return dict(table=name, rebuilt=out is not False and not (isinstance(out, list) and not out), seconds=round(time.time() - start, 1))


@task
def test_data():
    return checks.main()


def inputs():
    """What the analysis depends on: the clean tables and the analysis code."""
    code = {p.name: p.read_text(encoding='utf8') for p in sorted((clean.HERE / 'analysis').glob('*.py'))}
    tables = data.fingerprint('air', 'weather', 'airport', 'coal', 'units')
    return fetch.hashlib.sha256(json.dumps([code, tables], sort_keys=True).encode()).hexdigest()[:16]


@task(task_run_name='analyse {name}')
def analyse(name, key):
    out, mark = RESULTS / f'{name}.json', RESULTS / f'{name}.from'
    if out.exists() and mark.exists() and mark.read_text() == key:
        return dict(step=name, rebuilt=False)
    start = time.time()
    done = subprocess.run([sys.executable, '-X', 'utf8', '-m', *STEPS[name]], cwd=clean.HERE, capture_output=True, text=True, encoding='utf8')
    if done.returncode:
        raise RuntimeError(done.stderr[-1500:])
    mark.write_text(key)
    return dict(step=name, rebuilt=True, seconds=round(time.time() - start, 1))


@task
def publish_app():
    return publish.main()


@flow(name='coal-and-smog', log_prints=True)
def pipeline(only=None, offline=False):
    start, report = time.time(), dict(sources=[], failed=[])
    names = [] if offline else (only or list(sources.ALL))
    futures = {n: fetch_one.submit(n) for n in names}       # different servers, so side by side
    for n, f in futures.items():
        r = f.result(raise_on_failure=False)
        if isinstance(r, dict):
            report['sources'].append(r)
        else:
            report['failed'].append(n)
            print(f'{n} could not be fetched ({type(r).__name__}). The last good copy is used.')
    have = {s for s, _ in fetch.newest()}
    if missing := set(sources.ALL) - have:
        raise RuntimeError(f'Never fetched yet: {", ".join(sorted(missing))}. Run again later.')
    report['tables'] = [clean_one(step.__name__) for step in clean.ALL]
    tested = test_data()
    report['tests'] = {c['name']: c['ok'] for c in tested['checks']}
    if not tested['publish']:
        report['published'] = dict(published=False, why=[c['name'] for c in tested['checks'] if c['blocks'] and not c['ok']])
        print('A data test failed, so the app keeps its old data.')
    else:
        key = inputs()
        report['analysis'] = [analyse(n, key) for n in STEPS]   # each one already uses four processes
        report['published'] = publish_app()
    report['seconds'] = round(time.time() - start)
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / 'last_run.json').write_text(json.dumps(report, indent=1), encoding='utf8')
    print(json.dumps(report, indent=1))
    return report
