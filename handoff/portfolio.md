# Coal and Smog

**Purpose:** shows a resident or journalist in Kosovo how bad the air was on any day since 2015, and whether it goes along with the coal plants or with the cold.

## Three numbers

1. **114% → −8%.** A first look at the data blames the coal plants for all of the fine dust. Once weather and season are taken out, plant output goes along with −8% of it (range −21 to 6%), and cold with 22% (17 to 27%). Five stations around the plants, August 2021 to December 2025, whole fortnights drawn again for the ranges.
2. **26.5 against 25.1 µg/m³.** On the coldest half of 570 winter days, dust was the same when the plants ran lower and when they ran higher. This is the one to share.
3. **2 clock jumps and 5 misplaced stations found in the official data** by automatic tests, before anything was published. After the fixes, 25 of 25 yearly averages match the official report, typically 2.3% apart.

Always say with it: this doesn't clear the plants. A part that is the same every day can't be seen this way, a part below about 14% of the dust could be missed, and nobody measured chimneys. Say "goes along with", never "causes".

Don't say the plants don't pollute. The official inventory names them as the main source of sulphur dioxide, and ash dust isn't tested here.

## Built with

Prefect, Polars, Delta Lake, scikit-learn, SQLite. The app is plain Python and one page, in English and Albanian.

8 sources, 4.4 million rows, 3.4 million hourly air readings from 12 stations. Working everything out again takes about seven minutes, a run with nothing new about two.

## Download

- `dist/coal-and-smog.zip`, made by `python make_zip.py`: 6.4 MB
- First start: nothing is downloaded or installed
- Start: `python start.py`

## Credits that must stay visible

European Environment Agency and Kosovo Hydrometeorological Institute (CC BY 4.0), Energy-Charts by Fraunhofer ISE (free for non-commercial use, ask before paid use), KOSTT, Open-Meteo and Copernicus ERA5 (CC BY 4.0), OpenAQ, Iowa Environmental Mesonet.

## In this folder

- `demo.json`: real results, made by `make_demo.py`. `days` holds the worst day on record, the worst since plant output is published, and 12 winter days drawn at random, so some don't fit the finding. `misses` holds what didn't work.
- `shots/`: the app at 1600x1000.
