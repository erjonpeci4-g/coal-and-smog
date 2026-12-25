"""Data tests. If one that matters fails, the app keeps its old data.

python -m pipeline.checks             prints the list; the results go to data/results/checks.json
"""
import calendar, json

import polars as pl

from . import clean, fetch, sources

OUT = clean.HERE / 'data' / 'results' / 'checks.json'
BASIN = ['XK0001A', 'XK0002A', 'XK0010A', 'XK0011A', 'XK0012A']


def clock_lags(air, weather, time='utc'):
    """For each year: by how many hours ozone runs behind the day's warmth. The sun does not change its habits, so
    this number must be the same every year. If it jumps, the clock of the readings did. The middle station counts,
    because one slow ozone sensor (Palaj and Dardhishtë in 2025) is not a wrong clock: their dust keeps time."""
    o = air.filter(pl.col('pollutant') == 'o3', pl.col('clean').is_not_null() if time == 'utc' else pl.col('validity') > 0, pl.col('station').is_in(BASIN), pl.col('stamp').dt.month().is_between(4, 9)).select('station', pl.col(time).alias('t'), pl.col('value').alias('v'))
    w = weather.filter(pl.col('place') == 'basin').select('utc', pl.col('temperature_2m').alias('w'))
    out = []
    for lag in range(-4, 7):
        j = o.with_columns((pl.col('t') - pl.duration(hours=lag)).alias('utc')).join(w, on='utc')
        j = j.with_columns(*[pl.col(c) - pl.col(c).mean().over('station', pl.col('t').dt.date()) for c in ('v', 'w')])
        out.append(j.group_by('station', pl.col('t').dt.year().alias('year')).agg(pl.corr('v', 'w').alias('r'), pl.len().alias('n')).with_columns(pl.lit(lag).alias('lag')))
    best = pl.concat(out).filter(pl.col('n') > 1000).sort('r', descending=True).group_by('station', 'year').agg(pl.first('lag'), pl.first('r')).filter(pl.col('r') > 0.5).group_by('year').agg(pl.col('lag').median().floor().cast(pl.Int32)).sort('year')
    return dict(best.select('year', 'lag').iter_rows())


def run():
    air, weather, units, coal, places = (clean.read(n) for n in ('air', 'weather', 'units', 'coal', 'stations'))
    embassy, official = clean.read('embassy'), clean.read('official_month')
    out = []

    def check(name, ok, found, caught='', blocks=True, sq=()):
        """sq: the same name, found and caught in Albanian."""
        out.append(dict(name=name, ok=bool(ok), found=found, caught=caught, blocks=blocks, sq=list(sq)))

    before, after = clock_lags(air, weather, 'stamp'), clock_lags(air, weather)
    usual = sorted(after.values())[len(after) // 2]
    check('All years run on the same clock', all(abs(v - usual) <= 1 for v in after.values()) and max(after) == sources.LAST, f'Ozone follows the sun with the same delay every year, within an hour: {after}',
          f'In the files as published the delay jumps: {before}. The stamps moved back 1 hour in September 2020 and forward 2 hours on 1 January 2025.',
          sq=('Të gjitha vitet ecin me të njëjtën orë', f'Ozoni e ndjek diellin me të njëjtën vonesë çdo vit, brenda një ore: {after}',
              f'Në skedarët e publikuar vonesa kërcen: {before}. Orët u kthyen 1 orë prapa në shtator 2020 dhe kaluan 2 orë përpara më 1 janar 2025.'))

    far = places.filter(pl.col('listed_km_off') > 8)
    check('Every station is in its own town', places['km_off'].max() < 5, f"The furthest is {places['km_off'].max()} km from its town centre",
          f"{far.height} of {places.height} were listed {far['listed_km_off'].min():.0f} to {far['listed_km_off'].max():.0f} km away, because minutes and seconds were written as decimals: {', '.join(far['name'])}",
          sq=('Çdo stacion është në qytetin e vet', f"Më i largëti është {places['km_off'].max()} km nga qendra e qytetit të vet",
              f"{far.height} nga {places.height} ishin shënuar {far['listed_km_off'].min():.0f} deri {far['listed_km_off'].max():.0f} km larg, sepse minutat dhe sekondat ishin shkruar si numra dhjetorë: {', '.join(far['name'])}"))

    e = embassy.filter(pl.col('clean').is_not_null()).group_by(pl.col('utc').dt.date().alias('d')).agg(pl.col('clean').mean().alias('e'), pl.len().alias('n')).filter(pl.col('n') >= 18)
    a = air.filter(pl.col('station') == 'XK0001A', pl.col('pollutant') == 'pm25', pl.col('validity') > 0).group_by(pl.col('stamp').dt.date().alias('d')).agg(pl.col('value').mean().alias('a'), pl.col('flag').first(), pl.len().alias('m')).filter(pl.col('m') >= 18)
    r = a.join(e, on='d').with_columns(pl.col('a', 'e').log1p()).group_by(pl.col('d').dt.year().alias('y')).agg(pl.corr('a', 'e').round(2).alias('r'), pl.col('flag').first(), pl.len().alias('n')).filter(pl.col('n') >= 30).sort('y')
    used, bad = r.filter(pl.col('flag') != 'bad_year'), r.filter(pl.col('flag') == 'bad_year')
    check('Prishtina agrees with the embassy next door', used['r'].min() > 0.7, f"Day by day, the two move together in every year used (lowest correlation {used['r'].min()})",
          f"2016 does not ({', '.join(str(x) for x in bad['r'])}), and it does not follow the weather either. The official year is left out; the embassy's readings stand in from April 2016.",
          sq=('Prishtina përputhet me matësin e ambasadës aty pranë', f"Ditë për ditë, të dy lëvizin bashkë në çdo vit të përdorur (korrelacioni më i ulët {used['r'].min()})",
              f"Viti 2016 jo ({', '.join(str(x) for x in bad['r'])}), dhe nuk e ndjek as motin. Viti zyrtar është lënë jashtë; nga prilli 2016 përdoren matjet e ambasadës."))

    o = pl.read_csv(clean.REF / 'official_2024.csv').drop('pm10_days').unpivot(index='code', variable_name='pollutant', value_name='official')
    m = air.filter(pl.col('stamp').dt.year() == 2024).group_by('station', 'pollutant').agg(pl.col('clean').mean().alias('ours'))
    d = o.join(m, left_on=['code', 'pollutant'], right_on=['station', 'pollutant']).with_columns((pl.col('ours') / pl.col('official') - 1).abs().alias('off'))
    check('Our yearly averages match the official report', d.height == 25 and d['off'].max() < 0.1, f"{d.height} averages for 2024: typically {d['off'].median():.1%} apart, at most {d['off'].max():.1%} (Environmental Protection Agency report, page 33)",
          sq=('Mesataret tona vjetore përputhen me raportin zyrtar', f"{d.height} mesatare për 2024: zakonisht {d['off'].median():.1%} larg, më së shumti {d['off'].max():.1%} (raporti i Agjencisë për Mbrojtjen e Mjedisit, faqja 33)", ''))

    j = units.join(coal, on='utc', suffix='_e')
    gap = (j['mw'] - j['mw_e']).abs()
    check('Two sources agree on plant output', gap.median() < 5 and (gap > 30).mean() < 0.01, f'{j.height:,} hours in both KOSTT and ENTSO-E data: typical gap {gap.median():.1f} MW, more than 30 MW apart in {(gap > 30).sum()}',
          f"{units['date_fixed'].sum()} hours carried the wrong date in KOSTT's sheet: 10 to 13 January 2025 were typed as 2024",
          sq=('Dy burime pajtohen për prodhimin e termocentraleve', f'{j.height:,} orë si te KOSTT ashtu edhe te ENTSO-E: dallimi i zakonshëm {gap.median():.1f} MW, mbi 30 MW në {(gap > 30).sum()} orë',
              f"{units['date_fixed'].sum()} orë kishin datë të gabuar në tabelën e KOSTT-it: 10 deri 13 janar 2025 ishin shkruar si 2024"))

    k = coal.with_columns(pl.col('utc').dt.replace_time_zone('UTC').dt.convert_time_zone('Europe/Belgrade').dt.strftime('%Y-%m').alias('month')).group_by('month').agg(pl.col('mw').mean())
    k = official.join(k, on='month').with_columns(pl.col('month').map_elements(lambda s: 24 * calendar.monthrange(int(s[:4]), int(s[5:]))[1], return_dtype=pl.Int64).alias('h'))
    k = k.with_columns((pl.col('mw') * pl.col('h') / 1000 / pl.col('gwh')).alias('ratio'))
    check('Hourly output adds up to the official months', k['ratio'].is_between(0.85, 1.05).all(), f"{k.height} months: {k['ratio'].min():.0%} to {k['ratio'].max():.0%} of the official total, which also counts what the plants use themselves",
          sq=('Prodhimi për orë mblidhet te muajt zyrtarë', f"{k.height} muaj: {k['ratio'].min():.0%} deri {k['ratio'].max():.0%} e shumës zyrtare, e cila numëron edhe çka harxhojnë vetë termocentralet", ''))

    twice = sum(t.select(pl.struct(c).is_duplicated().sum()).item() for t, c in ((air, ['station', 'pollutant', 'stamp']), (units, ['utc']), (coal, ['utc']), (weather, ['place', 'utc']), (embassy, ['utc'])))
    check('No hour counted twice', twice == 0, f'{twice} repeated hours in five tables',
          sq=('Asnjë orë nuk numërohet dy herë', f'{twice} orë të përsëritura në pesë tabela', ''))

    flags = dict(air.group_by('flag').len().iter_rows())
    left = air.filter(pl.col('clean') > pl.col('pollutant').replace_strict(clean.LIMIT, return_dtype=pl.Float64)).height
    check('No impossible or stuck readings left', left == 0 and air.filter(pl.col('flag') != 'ok', pl.col('clean').is_not_null()).is_empty(), f"{flags['ok']:,} of {air.height:,} readings used",
          f"Set aside: {flags.get('source', 0):,} marked bad by the source, {flags.get('bad_year', 0):,} from the bad year, {flags.get('stuck', 0):,} stuck, {flags.get('impossible', 0):,} impossible (one said 9,999), {flags.get('spike', 0)} lone spikes, {flags.get('pm25_over_pm10', 0)} with more fine dust than total dust, {flags.get('no_such_hour', 0)} in an hour that the clock change skips",
          sq=('Nuk kanë mbetur matje të pamundura ose të ngecura', f"{flags['ok']:,} nga {air.height:,} matje të përdorura",
              f"Të lëna anash: {flags.get('source', 0):,} të shënuara si të këqija nga burimi, {flags.get('bad_year', 0):,} nga viti i keq, {flags.get('stuck', 0):,} të ngecura, {flags.get('impossible', 0):,} të pamundura (njëra thoshte 9,999), {flags.get('spike', 0)} kërcime të vetmuara, {flags.get('pm25_over_pm10', 0)} me më shumë pluhur të imët sesa pluhur gjithsej, {flags.get('no_such_hour', 0)} në orën që e kapërcen ndërrimi i orës"))

    y = air.filter(pl.col('pollutant') == 'pm25', pl.col('stamp').dt.year() == sources.LAST).group_by('station').agg(pl.col('clean').is_not_null().sum().alias('n'))
    full = y.filter(pl.col('n') > 0.75 * 8760).height
    check('The last year is nearly complete', full >= 9, f'{full} of 12 stations have at least three quarters of the hours of {sources.LAST}',
          sq=('Viti i fundit është pothuajse i plotë', f'{full} nga 12 stacione kanë së paku tri të katërtat e orëve të vitit {sources.LAST}', ''))

    r = a.join(e, on='d').filter(pl.col('flag') != 'bad_year').group_by(pl.col('d').dt.year().alias('y')).agg((pl.col('e').mean() / pl.col('a').mean()).round(2).alias('ratio')).sort('y')
    check('The embassy monitor stays level', r['ratio'].max() < 1.6, f"Embassy reading divided by the official one, by year: {dict(r.iter_rows())}", 'It drifts upwards in 2022 and 2023, so it is only used up to 2018', blocks=False,
          sq=('Matësi i ambasadës qëndron i njëjtë', f"Matja e ambasadës e ndarë me atë zyrtare, sipas vitit: {dict(r.iter_rows())}", 'Në 2022 dhe 2023 devijon lart, prandaj përdoret vetëm deri në 2018'))
    return out


def fresh():
    """How new and how complete every source is."""
    log, rows = fetch.newest(), []
    span = {'eea_air': ('air', 'utc'), 'openaq': ('embassy', 'utc'), 'kostt': ('units', 'utc'), 'energy_charts': ('coal', 'utc'), 'weather': ('weather', 'utc'), 'airport': ('airport', 'utc'), 'ask': ('official_month', 'month')}
    for key, s in sources.SOURCES.items():
        mine = [r for (n, _), r in log.items() if n == key]
        t, c = span.get(key, ('stations', None))
        d = clean.read(t)
        rows.append(dict(key=key, **s, files=len(mine), megabytes=round(sum(r['bytes'] for r in mine) / 1e6, 1), fetched=max(r['fetched_at'] for r in mine), rows=d.height, first=str(d[c].min())[:10] if c else '', last=str(d[c].max())[:10] if c else ''))
    return rows


def main():
    result = dict(checks=run(), sources=fresh())
    result['publish'] = all(c['ok'] or not c['blocks'] for c in result['checks'])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, indent=1, ensure_ascii=False), encoding='utf8')
    return result


if __name__ == '__main__':
    r = main()
    for c in r['checks']:
        print('ok  ' if c['ok'] else 'FAIL' if c['blocks'] else 'note', c['name'], '|', c['found'], '|', c['caught'])
    for s in r['sources']:
        print(s['key'], s['files'], 'files', s['megabytes'], 'MB', s['rows'], 'rows', s['first'], s['last'])
