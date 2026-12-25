"""Builds dist/coal-and-smog.zip: the app and its ready-made data file.

python make_zip.py
"""
import zipfile
from pathlib import Path

HERE = Path(__file__).parent
FILES = ['start.py', 'app.py', 'README.md', 'app/page.html', 'app/air.sqlite', 'app/fonts/Overpass.ttf', 'app/fonts/OFL.txt']

if __name__ == '__main__':
    out = HERE / 'dist' / 'coal-and-smog.zip'
    out.parent.mkdir(exist_ok=True)
    with zipfile.ZipFile(out, 'w', zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        for f in FILES:
            z.write(HERE / f, f'coal-and-smog/{f}')
    print(out, f'{out.stat().st_size / 2**20:.1f} MB')
