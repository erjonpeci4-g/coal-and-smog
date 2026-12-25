"""Runs the whole pipeline with one command. Only new or changed files are downloaded.

python run.py                                   everything
python run.py --only kostt energy_charts        some sources
python run.py --refill energy_charts 2023       ask again for a past period (any text in the file names)
python run.py --offline                         no downloads, work from the saved raw files
"""
import argparse, os, subprocess, sys, venv
from pathlib import Path

HERE = Path(__file__).resolve().parent
ENV = HERE / '.venv'
PY = ENV / ('Scripts/python.exe' if sys.platform == 'win32' else 'bin/python')


def packages():
    wanted, done = (HERE / 'requirements-pipeline.txt').read_text(), ENV / 'installed.txt'
    if PY.exists() and done.exists() and done.read_text() == wanted:
        return
    print('Installing the pipeline packages (first time only)...', flush=True)
    if not PY.exists():
        venv.create(ENV, with_pip=True)
    if subprocess.run([PY, '-m', 'pip', '--version'], capture_output=True).returncode:
        subprocess.run([PY, '-m', 'ensurepip'], check=True, capture_output=True)
    subprocess.run([PY, '-m', 'pip', 'install', '-q', '--disable-pip-version-check', '-r', HERE / 'requirements-pipeline.txt'], check=True)
    done.write_text(wanted)


if __name__ == '__main__':
    if Path(sys.prefix).resolve() != ENV.resolve():
        packages()
        env = dict(os.environ, PREFECT_HOME=str(HERE / 'data' / 'prefect'), PREFECT_SERVER_ANALYTICS_ENABLED='false', DO_NOT_TRACK='1',
                   PREFECT_LOGGING_LEVEL='WARNING', PYTHONUTF8='1', OMP_NUM_THREADS='1', POLARS_MAX_THREADS='4')
        env.pop('PREFECT_API_URL', None)   # always this computer's own temporary Prefect
        sys.exit(subprocess.run([PY, __file__, *sys.argv[1:]], cwd=HERE, env=env).returncode)
    a = argparse.ArgumentParser()
    a.add_argument('--only', nargs='+')
    a.add_argument('--refill', nargs=2, metavar=('SOURCE', 'TEXT'))
    a.add_argument('--offline', action='store_true')
    a = a.parse_args()
    from pipeline import fetch, sources
    from pipeline.flow import pipeline
    for s in (a.only or []) + (a.refill or [])[:1]:
        if s not in sources.ALL:
            sys.exit(f'There is no source called {s}. Choose from: {", ".join(sources.ALL)}')
    if a.refill:
        fetch.REFILL[a.refill[0]] = a.refill[1]
        a.only = a.only or [a.refill[0]]
    report = pipeline(only=a.only, offline=a.offline)
    sys.exit(0 if report['published']['published'] else 1)
