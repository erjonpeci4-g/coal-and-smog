# What is inside, and what each part is worth

| Skill | Where | Measured effect |
|---|---|---|
| **Fetching with an untouched raw copy** | [pipeline/fetch.py](pipeline/fetch.py), [pipeline/sources.py](pipeline/sources.py) | 8 sources, about 4,000 files, 131 MB. Each file keeps its address, time and checksum. A changed file is saved beside the old one |
| **Orchestration (Prefect)**: retries, sources side by side, a failed source doesn't stop the run | [pipeline/flow.py](pipeline/flow.py), [run.py](run.py) | Everything worked out again: 6 min 46 s on 4 processes (406 s, clean tables ready). With nothing new: 39 s, plus about 80 s for Prefect to start. With KOSTT broken on purpose, the run still published ([tests/failed_source.py](tests/failed_source.py)) |
| **Tables with versions (Delta Lake)** | [pipeline/clean.py](pipeline/clean.py) | 4.4 million rows. Only the station whose file changed is built again |
| **Fast cleaning (Polars)** | [pipeline/clean.py](pipeline/clean.py) | 3.4 million readings flagged and all 8 tables built in about 35 s on 4 threads |
| **Clock calibration from the physics of ozone** | `clock_lags` in [pipeline/checks.py](pipeline/checks.py) | Found two clock jumps in the official files. Delay before: 0, 2, 2, 2, 1, 1, 1, 1, 3 hours by year. After: 0 in every year |
| **Data tests that block publishing** | [pipeline/checks.py](pipeline/checks.py) | 10 tests, 9 can block. 301,600 of 3,401,570 readings set aside, each with its reason |
| **Checking against an outside source** | [reference/official_2024.csv](reference/official_2024.csv) | 25 of 25 yearly averages within 6.5% of the official report, typically 2.3%. Plant output: two sources, 29,633 hours, typical gap 0.0 MW |
| **Tracing every number to its row** | [pipeline/publish.py](pipeline/publish.py), [app.py](app.py) | Each hour in the app shows its raw file, row and checksum. A test follows 24 of them back |
| **Same result twice** | [pipeline/publish.py](pipeline/publish.py) | The app's data file comes out identical, byte for byte |
| **Taking the weather out (double machine learning)** | [analysis/effects.py](analysis/effects.py) | Changes the plants' share from 114% (first look) to −8% (−21 to 6%) |
| **Testing the method with a hidden effect** | [analysis/planted.py](analysis/planted.py) | Found 88% of an invented plant effect. The range is wide: below about 14% of the dust it could be missed |
| **Outages as natural experiments** | [analysis/trips.py](analysis/trips.py) | 46 events, compared with 2,000 ordinary moments: 0.3 µg/m³ per 100 MW, chance 35 in 100 |
| **A year kept apart** | [analysis/unseen.py](analysis/unseen.py) | 2025, settings fixed on 2024. Error 5.7 → 3.7 with weather (35% better, 26 to 43%). Plant output adds −0.4% (−5 to 4%) |
| **Honest ranges** | `slope` in [analysis/effects.py](analysis/effects.py) | Whole fortnights are drawn again, because neighbouring hours are not independent |

## Tried and left out

- **Sulphur dioxide as a coal marker.** It should follow the plants and doesn't: 0.05 µg/m³ per 100 MW (−0.22 to 0.29) over five stations. Only Palaj shows a faint link, 0.36 (0.06 to 0.66). The highest average is in Mitrovica, which has no plant. So it can't be used to tell coal from wood here.
- **Wind from the plants.** No clear difference when the wind blew from the nearest plant to the station: fine dust −0.03 µg/m³ per 100 MW (−0.43 to 0.34) against −0.04 (−0.35 to 0.27) otherwise. Sulphur dioxide leans the right way, 0.20 (−0.09 to 0.47) against 0.00, but within chance.
- **LightGBM.** Installed and removed: scikit-learn's version was enough.
- **More threads per model.** One thread took 0.9 s, two took 1.9 s, so four models run side by side with one thread each.
- **Satellite sulphur dioxide (Sentinel-5P).** The open files are several GB a day, too much for this laptop.
- **Docker and a schedule.** The official air data comes out once a year, so one command is enough.

## Where it is still weak

- Weather is from a model on a 25 km grid. In a basin, how high the smoke can rise is the hardest part to get right.
- Fine dust fell from 22 µg/m³ in 2020 to 13 in 2025. Part of it is weather, and I can't rule out changed instruments in 2025, when the clocks changed too. The app shows the counts but doesn't claim a cause.
- The Albanian text was written with a language model and should be read by a native speaker.
