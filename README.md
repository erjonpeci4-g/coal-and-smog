# Coal and Smog

Shows how bad the air was in twelve places in Kosovo, on any day since 2015, next to the output of the coal plants, the cold and the wind. It is for residents and journalists who ask: **is it the power plant or the chimneys?**

## The answer

Around Prishtina and Obiliq, fine dust goes along with cold days, when homes are heated. I found no sign that it goes along with how hard the coal plants run.

| Share of the year's fine dust that goes along with it | Plant output | Cold |
|---|---|---|
| First look, comparing the two directly | 114% (81 to 141%) | |
| After taking out weather and season | **−8%** (−21 to 6%) | **22%** (17 to 27%) |

The first look blames the plants because they run harder in winter. On the coldest half of winter days, dust averaged 26.5 µg/m³ when the plants ran lower and 25.1 when they ran higher.

- **46 sudden stops and starts of coal units:** 0.3 µg/m³ per 100 MW (−0.2 to 0.9), within chance.
- **A year the model never saw (2025):** weather alone misses by 3.7 µg/m³ a day, against 5.7 for "the usual for this month and hour". Adding plant output changes that by −0.4% (−5 to 4%).
- **Distance:** Gjilan, 38 km from the plants, had 401 smog days on the 1,269 days when all stations worked. Obiliq, 1 km away, had 251, and Palaj, 2 km away, had 105.

## What it does not show

- It does not clear the plants. A part that is the same every day cannot be seen this way, and one below about 14% of the dust could be missed.
- Sulphur dioxide should follow the plants. At four of the five stations it doesn't, so the smoke from the tall stacks may pass over them.
- "Goes along with cold" is not "caused by chimneys". Nobody measured chimneys here.
- Coarse dust from ash dumps and mines is not tested.

## Run the app

You need Python 3.9 or newer. Nothing is installed or downloaded.

```
python start.py
```

It opens at http://127.0.0.1:8034, in English and Albanian.

## Run the pipeline

```
python run.py
```

This fetches what is new, cleans it, tests it, repeats the analysis if its data changed, and updates the app. The first run installs the packages and downloads about 130 MB, and the analysis takes about seven minutes. Later runs take two minutes, most of it Prefect starting. `python run.py --refill energy_charts 2023` asks again for a past period.

The official air readings are published about once a year, so there is no schedule. Run the command when a new year is out, and set `LAST` in `pipeline/sources.py` to that year.

## What the data tests caught

- **The clocks were wrong.** The time stamps moved back 1 hour in September 2020 and forward 2 hours on 1 January 2025. Ozone gave it away: it follows the sun, and its delay jumped from 1 to 3 hours.
- **Five of twelve stations were 25 to 32 km from their real place**, because minutes and seconds were written as decimals.
- **The 2016 file for Prishtina doesn't match** the US Embassy's monitor nearby. It is left out.
- **97 hours of plant output had the wrong year.**

Our 2024 averages match the official report in 25 of 25 cases, typically 2.3% apart.

## Credits

- Air: Kosovo Hydrometeorological Institute, through the [European Environment Agency](https://eeadmz1-downloads-webapp.azurewebsites.net), CC BY 4.0. US Embassy monitor through [OpenAQ](https://openaq.org). Station list: [saqgetr](https://github.com/skgrange/saqgetr).
- Plants: [Energy-Charts](https://www.energy-charts.info), Fraunhofer ISE, from ENTSO-E (free for non-commercial and journalistic use with credit). [KOSTT](https://kostt.com) for each unit. [Kosovo Agency of Statistics](https://askdata.rks-gov.net) for monthly totals.
- Weather: [Open-Meteo](https://open-meteo.com) and Copernicus ERA5, CC BY 4.0. Airport reports: [Iowa Environmental Mesonet](https://mesonet.agron.iastate.edu).
- Typeface: Overpass, SIL Open Font License.
- Other places to look: [IQAir](https://www.iqair.com/kosovo) and [AQICN](https://aqicn.org) show the air now, and [energjia-kosoves](https://github.com/fxgashi/energjia-kosoves) shows Kosovo's electricity. This one joins the two over ten years.
