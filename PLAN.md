# Plan

**Goal:** a resident or journalist sees how bad the air was on any day since 2015, and how much of it goes along with plant output, cold and wind.
**Question:** is it the power plant or the chimneys?
**App:** port 8034. **Repo:** private.

## Steps

1. Fetch every source, keep the raw copy. Done.
2. Clean: clocks, places, bad years, sensor faults. Done.
3. Test before publishing. Done.
4. Analysis: first look, sorted days, weather taken out, hidden effect, unit stops, unseen year, distance. Done.
5. Pipeline with one command, app, zip, hand-off. Done.

## Sources

| Source | Size | Terms |
|---|---|---|
| European Environment Agency, hourly air, 12 stations | 66 MB | CC BY 4.0 |
| US Embassy monitor and one station, OpenAQ archive | 3 MB | Public domain, credit asked |
| Station list, saqgetr copy of EEA records | 0.4 MB | EEA data CC BY 4.0 |
| KOSTT, hourly output of each unit since August 2023 | 1.2 MB | **No licence stated.** Published under transparency rules. Used for checks and for the times of unit stops, the raw file is not passed on |
| Energy-Charts (ENTSO-E), hourly coal output since August 2021 | 2.5 MB | Free for non-commercial and journalistic use with credit. **Ask them before any paid use** |
| Open-Meteo, ERA5 weather | 48 MB | CC BY 4.0, free for non-commercial use |
| Prishtina airport, Iowa Environmental Mesonet | 7.5 MB | Free, credit asked |
| Kosovo Agency of Statistics, monthly electricity | under 0.1 MB | Open, name the source |
| Kosovo environment agency report 2024, page 33 | 25 numbers typed into `reference/` | Quoted |

Not used: the ENTSO-E site itself (needs an account), api.energy-charts.info (was down, the public chart files have the same numbers), EEA's own station list (was down), Sentinel-5P (too large), air data for 2013 (patchy), 2014 (doesn't exist) and 2026 (not published yet).

## What exists already

- [IQAir](https://www.iqair.com/kosovo) and [AQICN](https://aqicn.org): the air now and a short history.
- [energjia-kosoves](https://github.com/fxgashi/energjia-kosoves): Kosovo's electricity.
- The environment agency's yearly reports: averages and an inventory of who emits what.

Here the two are joined by the hour, the errors in the official files are found and corrected, and the plants' part is tested with ranges.

## Decisions

- **Clocks.** The time stamps carry no zone. Ozone must follow the sun the same way every year, and the embassy's monitor gives a second opinion. Both show the same jumps, and the hour skipped in spring moved too.
- **Embassy monitor.** Fills Prishtina from April 2016 to the end of 2018 where the station has nothing. Not later: it drifts upwards in 2022 and 2023.
- **Two numbers for cold.** With the date held still, day-to-day cold goes along with 13% of the dust (6 to 20%). When the season itself may count as cold, 22% (17 to 27%). The app shows the second, because heating is seasonal. It is the more generous one, and it can include other winter things.
- **Smog day** means a day's average above 25 µg/m³, the EU limit from 2030.
- **2025 was kept for one scoring.** Every setting was fixed on 2024. Running the pipeline again repeats the same sum, it doesn't tune anything.
- **SQLite in the app** instead of Delta, so it opens with plain Python.
- **Prefect runs on this computer only**, with its usage reports switched off.

## Results

See README.md and SKILLS.md. All numbers come from `data/results/*.json`.
