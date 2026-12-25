"""Gets every source and keeps the raw copy exactly as it came.

A raw file is never changed. When a source changes, the new version is saved beside the old one, and
data/raw/log.jsonl says which address each version came from, when, and its checksum.
"""
import hashlib, json, socket, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock

HERE = Path(__file__).resolve().parent.parent
RAW = HERE / 'data' / 'raw'
AGENT = {'User-Agent': 'data-client/1.0'}
LOCK, LAST = Lock(), {}
REFILL = {}   # source: text in the file name. These are asked for again even if a saved copy is final.

# IPv6 is broken on some networks and Python tries it first, so use IPv4 only.
_all = socket.getaddrinfo
socket.getaddrinfo = lambda host, port, family=0, *a, **k: _all(host, port, socket.AF_INET, *a, **k)


def log_rows():
    path = RAW / 'log.jsonl'
    return [json.loads(x) for x in path.read_text(encoding='utf8').splitlines()] if path.exists() else []


def newest():
    """The newest saved version of every (source, name)."""
    return {(r['source'], r['name']): r for r in log_rows()}


def wait_turn(host, gap):
    with LOCK:
        now = time.monotonic()
        start = max(now, LAST.get(host, 0) + gap)
        LAST[host] = start
    time.sleep(max(0, start - now))


def get(source, name, url, body=None, gap=1.0, timeout=90, final=False, known=None, check=None):
    """Downloads url to data/raw/<source>/. Returns (path, 'new' | 'same' | 'kept').

    final: a past period that no longer changes, so a saved copy is never asked for again.
    check: a function that raises if the answer is not what we expect (an error page, for example).
    """
    old = (known if known is not None else newest()).get((source, name))
    path = RAW / old['file'] if old else None
    again = source in REFILL and REFILL[source] in name
    if old and final and path.exists() and not again:
        return path, 'kept'
    headers = dict(AGENT)
    if old and path.exists() and old.get('etag') and body is None and not again:
        headers['If-None-Match'] = old['etag']
    if body is not None:
        headers['Content-Type'] = 'application/json'
        body = json.dumps(body).encode()
    for attempt in range(4):
        wait_turn(urllib.parse.urlsplit(url).netloc, gap)
        try:
            with urllib.request.urlopen(urllib.request.Request(url, body, headers), timeout=timeout) as r:
                data, etag, changed = r.read(), r.headers.get('ETag'), r.headers.get('Last-Modified')
            if check:
                check(data)
            break
        except urllib.error.HTTPError as e:
            if e.code == 304:
                return path, 'same'
            if e.code not in (429, 500, 502, 503, 504) or attempt == 3:
                raise
        except (OSError, ValueError):
            if attempt == 3:
                raise
        time.sleep(4 * 2 ** attempt)
    sha = hashlib.sha256(data).hexdigest()
    if old and old['sha256'] == sha and path.exists():
        return path, 'same'
    stem, dot, ext = name.rpartition('.')
    file = f'{source}/{stem}.{sha[:8]}.{ext}'
    out = RAW / file
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix('.part')
    tmp.write_bytes(data)
    tmp.replace(out)
    row = {'source': source, 'name': name, 'file': file, 'url': url, 'sha256': sha, 'bytes': len(data), 'etag': etag,
           'changed_at_source': changed, 'fetched_at': datetime.now(timezone.utc).isoformat(timespec='seconds')}
    with LOCK, open(RAW / 'log.jsonl', 'a', encoding='utf8') as f:
        f.write(json.dumps(row) + '\n')
    return out, 'new'
