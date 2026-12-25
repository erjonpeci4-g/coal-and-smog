"""Runs the whole flow with one source broken, to show that the rest still goes through: python run.py must have run before.

.venv/Scripts/python -X utf8 tests/failed_source.py
"""
import os, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
os.environ.update(PREFECT_HOME=str(HERE / 'data' / 'prefect'), PREFECT_SERVER_ANALYTICS_ENABLED='false', DO_NOT_TRACK='1', PREFECT_LOGGING_LEVEL='CRITICAL')
from pipeline import flow, sources


def broken(known):
    raise OSError('the site is down')
    yield


sources.ALL['kostt'] = broken
flow.fetch_one = flow.fetch_one.with_options(retries=0)
r = flow.pipeline(only=['kostt', 'ask'])
assert r['failed'] == ['kostt'] and [s['source'] for s in r['sources']] == ['ask'] and r['published']['published']
print('KOSTT was down, the run still published from its last good copy.')
