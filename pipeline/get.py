"""Fetches one source by name: python -m pipeline.get eea_air"""
import collections, sys, time

from . import fetch, sources


def run(source):
    start, known, seen = time.time(), fetch.newest(), collections.Counter()
    for _, state in sources.ALL[source](known):
        seen[state] += 1
    return {'source': source, 'seconds': round(time.time() - start, 1), **seen}


if __name__ == '__main__':
    for s in sys.argv[1:] or sources.ALL:
        print(run(s), flush=True)
