"""Opens Coal and Smog. The data file is included, so nothing is installed or downloaded.

python start.py
"""
import sys, threading, time, urllib.request, webbrowser
from http.server import ThreadingHTTPServer

if sys.version_info < (3, 9):
    sys.exit('This needs Python 3.9 or newer: https://www.python.org/downloads')
import app

URL = f'http://127.0.0.1:{app.PORT}'


def running():
    try:
        return b'"ok"' in urllib.request.urlopen(URL + '/api/state', timeout=2).read()
    except OSError:
        return False


def open_page():
    for _ in range(50):
        if running():
            print(f'Ready: {URL}  (press Ctrl+C here to stop)', flush=True)
            return '--no-browser' in sys.argv or webbrowser.open(URL)
        time.sleep(.2)


if __name__ == '__main__':
    if not app.DATA.exists():
        sys.exit('app/air.sqlite is missing. Download the zip again, or build it with: python run.py')
    if running():
        print(f'Already running: {URL}')
        webbrowser.open(URL)
        sys.exit()
    threading.Thread(target=open_page, daemon=True).start()
    try:
        ThreadingHTTPServer(('127.0.0.1', app.PORT), app.Page).serve_forever()
    except OSError as e:
        sys.exit(f'Port {app.PORT} is taken by another program: {e}')
    except KeyboardInterrupt:
        pass
