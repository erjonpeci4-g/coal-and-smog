"""Every source: where it is, whose it is, on what terms, and how to ask for all of it."""
import json, re, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import date

from . import fetch

FIRST, LAST = 2015, 2025  # full years with air readings
POLLUTANTS = {'PM2.5': 6001, 'PM10': 5, 'SO2': 1, 'NO2': 8, 'O3': 7}

SOURCES = {
    'eea_air': dict(name='European Environment Agency, hourly air readings', by='Kosovo Hydrometeorological Institute, reported to the EEA',
                    link='https://eeadmz1-downloads-webapp.azurewebsites.net', terms='EEA standard re-use policy, CC BY 4.0'),
    'stations': dict(name='Station list', by='EEA station records, copy kept by the saqgetr project', link='https://github.com/skgrange/saqgetr',
                     terms='EEA data CC BY 4.0; saqgetr GPL-3'),
    'openaq': dict(name='US Embassy monitor in Prishtina, and the live copy of the Prishtina station', by='US Department of State and the Kosovo Hydrometeorological Institute, archived by OpenAQ',
                   link='https://explore.openaq.org/locations/7674', terms='US government work in the public domain; OpenAQ archive open for re-use with credit'),
    'kostt': dict(name='Hourly output of each coal unit', by='KOSTT, the grid operator', link='https://kostt.com/Transparency/BasicMarketDataOnGeneration',
                  terms='Published under the transparency rules; no licence is stated'),
    'energy_charts': dict(name='Hourly coal output', by='Energy-Charts, Fraunhofer ISE, from ENTSO-E', link='https://www.energy-charts.info/charts/power/chart.htm?c=XK',
                          terms='Free for non-commercial and journalistic use with attribution'),
    'weather': dict(name='Hourly weather (ERA5)', by='Open-Meteo and Copernicus Climate Change Service', link='https://open-meteo.com/en/docs/historical-weather-api',
                    terms='CC BY 4.0, free for non-commercial use'),
    'airport': dict(name='Wind and temperature measured at Prishtina airport', by='Iowa Environmental Mesonet', link='https://mesonet.agron.iastate.edu/request/download.phtml?network=XK__ASOS',
                    terms='Free to use, credit asked for'),
    'ask': dict(name='Monthly electricity and coal', by='Kosovo Agency of Statistics', link='https://askdata.rks-gov.net', terms='Open data, source to be named'),
}

# One weather point per town. The five stations around Prishtina and the power plants share one basin and one point.
PLACES = {'basin': (42.66, 21.11), 'drenas': (42.6256, 20.8962), 'mitrovica': (42.8917, 20.8689), 'peja': (42.6658, 20.305),
          'prizren': (42.2194, 20.7281), 'brezovica': (42.1878, 21.0309), 'hani': (42.154, 21.2901), 'gjilan': (42.4778, 21.4606)}
WEATHER = ['temperature_2m', 'relative_humidity_2m', 'precipitation', 'surface_pressure', 'wind_speed_10m', 'wind_direction_10m',
           'wind_speed_100m', 'wind_direction_100m', 'boundary_layer_height']


def is_json(data):
    json.loads(data)


def is_parquet(data):
    if data[:4] != b'PAR1' or data[-4:] != b'PAR1':
        raise ValueError('not a whole Parquet file')


def is_zip(data):
    if data[:2] != b'PK':
        raise ValueError('not an Excel file')


def has_hours(data):
    if b'station,valid' not in data[:200] or data.count(b'\n') < 100:
        raise ValueError('the airport file has almost no rows')


def eea_air(known):
    api = 'https://eeadmz1-downloads-api-appservice.azurewebsites.net/ParquetFile/urls'
    for pollutant, code in POLLUTANTS.items():
        path, _ = fetch.get('eea_air', f'files_{code}.csv', api, body={'countries': ['XK'], 'cities': [], 'pollutants': [pollutant], 'dataset': 2, 'source': 'API'}, known=known)
        for url in sorted(x for x in path.read_text('utf-8-sig').split() if x.startswith('http')):
            yield fetch.get('eea_air', url.rsplit('/', 1)[1], url, gap=0.3, known=known, check=is_parquet)


def stations(known):
    yield fetch.get('stations', 'sites_table.csv.gz', 'http://aq-data.ricardo-aea.com/R_data/saqgetr/helper_tables/sites_table.csv.gz', known=known)


def openaq(known):
    """One small file per day in a public bucket, so eight at a time. 7674 and 2536 are the embassy, 7931 the Prishtina station."""
    bucket = 'https://openaq-data-archive.s3.amazonaws.com/'
    keys = []
    for place in (2536, 7674, 7931):
        token = ''
        while token is not None:
            page, _ = fetch.get('openaq', f'list_{place}_{len(keys)}.xml', f'{bucket}?list-type=2&prefix=records/csv.gz/locationid={place}/' + token, gap=0.1, known=known)
            text = page.read_text(encoding='utf8')
            keys += re.findall(r'<Key>([^<]+\.csv\.gz)</Key>', text)
            more = re.search(r'<NextContinuationToken>([^<]+)<', text)
            token = '&continuation-token=' + urllib.parse.quote(more[1], safe='') if more else None
    with ThreadPoolExecutor(8) as pool:
        yield from pool.map(lambda k: fetch.get('openaq', k.rsplit('/', 1)[1], bucket + k, gap=0.03, final=True, known=known, timeout=30), keys)


def kostt(known):
    base = 'https://kostt.com/Content/ViewFiles/Transparency/BasicMarketDataOnGeneration/'
    yield fetch.get('kostt', 'units.xlsx', base + 'Prodhimi%20aktual%20gjenerimi%20faktik%20i%20energjise%20elektrike.xlsx', known=known, check=is_zip)


def energy_charts(known, today=None):
    today = today or date.today()
    year, month = 2021, 8  # the first month with coal output
    while (year, month) <= (today.year, today.month):
        name = f'month_{year}_{month:02}.json'
        old = (today.year - year) * 12 + today.month - month > 3  # late corrections happen, so recent months are asked for again
        yield fetch.get('energy_charts', name, f'https://www.energy-charts.info/charts/power/data/xk/{name}', final=old, known=known, check=is_json)
        year, month = (year, month + 1) if month < 12 else (year + 1, 1)


def weather(known):
    for place, (lat, lon) in PLACES.items():
        for year in range(FIRST, LAST + 1):
            url = (f'https://archive-api.open-meteo.com/v1/archive?latitude={lat}&longitude={lon}&start_date={year}-01-01&end_date={year}-12-31'
                   f'&hourly={",".join(WEATHER)}&models=era5&wind_speed_unit=ms')
            yield fetch.get('weather', f'{place}_{year}.json', url, gap=2.5, final=True, known=known, check=is_json)


def airport(known):
    for year in range(FIRST, LAST + 1):
        url = ('https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py?station=BKPR&data=tmpf&data=drct&data=sknt&data=vsby'
               f'&year1={year}&month1=1&day1=1&year2={year + 1}&month2=1&day2=1&tz=Etc/UTC&format=onlycomma&latlon=no&missing=M&report_type=3&report_type=4')
        yield fetch.get('airport', f'bkpr_{year}.csv', url, gap=3, timeout=180, final=True, known=known, check=has_hours)


def ask(known):
    base = 'https://askdata.rks-gov.net/api/v1/en/ASKdata/Energy/Monthly%20indicators/'
    for table in ('tab01.px', 'tab02.px'):
        yield fetch.get('ask', table + '.meta.json', base + table, gap=5, known=known, check=is_json)
        yield fetch.get('ask', table + '.json', base + table, body={'query': [], 'response': {'format': 'json-stat2'}}, gap=5, known=known, check=is_json)


ALL = dict(eea_air=eea_air, stations=stations, openaq=openaq, kostt=kostt, energy_charts=energy_charts, weather=weather, airport=airport, ask=ask)
