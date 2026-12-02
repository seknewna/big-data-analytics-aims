# Where to find big data

This page lists datasets you can use for labs, assignments and your capstone project. For each one, you will find its approximate size and format, how to get access, and the chapters it fits best. Sizes and conditions change over time, so always read the provider's licence and terms of use before you start.

!!! tip "How to choose a dataset"
    A good dataset for an assignment is:

    1. big enough that plain pandas struggles with it;
    2. free and legal to use;
    3. documented, so you know what each column means;
    4. connected to a question someone actually cares about.

    Start with a small piece (one month, one country, one year). Once your code works, scale up.

**How to get access:** 🟢 free download · 🟡 free, but you must register · 🔵 stored in the cloud, read it directly or query it online · 🔴 you must apply or sign a data agreement

## Africa and Rwanda

| Dataset | What it contains | Size and format | Access | Chapters |
|---|---|---|---|---|
| [NISR Microdata Portal](https://microdata.statistics.gov.rw/) | Rwanda's national surveys: EICV (household living conditions), Labour Force Survey, census samples, DHS, agricultural surveys | MB to GB per survey; Stata/SPSS/CSV | 🟡/🔴 public-use files after registration; some need a request | Ch 2, 13, 14; capstone |
| [The DHS Program](https://dhsprogram.com/) | Demographic & Health Surveys for Rwanda and 90+ countries, many rounds; GPS cluster coordinates (displaced) | GB across countries/rounds | 🟡 registration + project description | Ch 10, 13, 14 |
| [Digital Earth Africa](https://www.digitalearthafrica.org/) | Analysis-ready Sentinel-1/2, Landsat, water observations, cropland, for the whole continent | Petabytes; COG + STAC on AWS `af-south-1` | 🔵 open | Ch 10; capstone |
| [CHIRPS rainfall](https://www.chc.ucsb.edu/data/chirps) | Daily/pentadal/monthly rainfall, 0.05°, 1981 to present, quasi-global | ~1 GB per year (daily NetCDF) | 🟢 | Ch 6, 10; A4 |
| [WorldPop](https://www.worldpop.org/) | Gridded population (100 m) by age/sex for every country | GB per country series; GeoTIFF | 🟢 | Ch 10; A4 |
| [Google Open Buildings](https://sites.research.google/open-buildings/) | Building footprints for Africa and beyond (polygons, confidence); temporal versions | Tens of GB for Africa; CSV / also in Earth Engine | 🟢 | Ch 10; A4 |
| [Microsoft Global ML Building Footprints](https://github.com/microsoft/GlobalMLBuildingFootprints) | Building footprints worldwide | Large; GeoJSON lines | 🟢 | Ch 10 |
| [OpenStreetMap (Geofabrik Africa extracts)](https://download.geofabrik.de/africa.html) | Roads, buildings, POIs for Rwanda and every African country | Rwanda ~100 MB PBF; Africa ~6+ GB | 🟢 | Ch 10, 11 (road graphs) |
| [Humanitarian Data Exchange (HDX)](https://data.humdata.org/group/rwa) | Hundreds of Rwanda datasets: boundaries, health facilities, schools, Meta high-resolution population, relative wealth index | Varies | 🟢 | Ch 10, 13 |
| [geoBoundaries](https://www.geoboundaries.org/) | Administrative boundaries (country, province, district, sector) | Small; GeoJSON/Shapefile | 🟢 | All geospatial labs |
| [iSDAsoil](https://www.isda-africa.com/isdasoil/) | Soil properties for Africa at 30 m resolution | Large rasters; COG on AWS | 🔵 | Ch 10 |
| [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/) | Active fire detections (MODIS/VIIRS), near real-time | Millions of points/year | 🟡 map key | Ch 9 (near-real-time), 10 |
| [Mozilla Common Voice](https://commonvoice.mozilla.org/en/datasets) | Crowd-sourced speech; Kinyarwanda is one of the largest languages (thousands of hours), plus Swahili, Luganda and others | Tens of GB per language | 🟡 | Ch 11; capstone (speech/NLP) |
| [Wikimedia dumps: rwwiki, swwiki](https://dumps.wikimedia.org/) | Full text and link tables of Kinyarwanda and Swahili Wikipedia | MB to GB; XML/SQL | 🟢 | Ch 5, 11 |
| [Masakhane datasets](https://github.com/masakhane-io) | African-language NLP datasets (NER, MT, news classification, sentiment) | Small to medium | 🟢 | Ch 11 |
| [World Bank Open Data](https://data.worldbank.org/) and [Microdata Library](https://microdata.worldbank.org/) | Indicators for all countries; survey microdata (LSMS etc.) | Varies | 🟢/🟡 | Ch 6, 14 |
| [African Development Bank statistics (Africa Information Highway)](https://www.afdb.org/en/knowledge/statistics) | National statistics portals for African countries | Varies | 🟢 | Ch 6 |
| [FAOSTAT](https://www.fao.org/faostat/) | Agriculture production, trade, food security for all countries since 1961 | Bulk CSV, GB | 🟢 | Ch 6, 14 |
| [ACLED](https://acleddata.com/) | Political violence and protest events across Africa, geocoded | Millions of events | 🟡 registration, terms of use | Ch 10, 14 |
| [Afrobarometer](https://www.afrobarometer.org/data/) | Public attitude surveys across 30+ African countries | Medium | 🟢 | Ch 13, 14 |
| [Ookla Open Data](https://github.com/teamookla/ookla-open-data) | Global fixed and mobile internet speed tiles, quarterly | GB per quarter; Parquet on AWS | 🔵 | Ch 3, 6, 10 (internet access in Africa) |
| [ERA5 (Copernicus Climate Data Store)](https://cds.climate.copernicus.eu/) | Hourly global reanalysis: temperature, wind, humidity, 1940 to present | Petabytes; NetCDF/GRIB | 🟡 | Ch 10 |
| [OpenAQ](https://openaq.org/) | Air quality measurements, including low-cost sensors in African cities (Kigali among them) | Large; API and AWS archive | 🟢/🔵 | Ch 9, 10 |

!!! note "Data held by Rwandan institutions"
    Many valuable Rwandan datasets are available only through official requests or partnerships: weather station data from Meteo Rwanda, health data from RBC/HMIS through DHIS2, telecom statistics from RURA, and financial statistics from BNR. They make excellent capstone projects if AIMS or a partner institution can get them under a data-sharing agreement. Plan early for the time this takes, ethics approval, and data protection (Chapter 13).

## Classic big data from around the world

| Dataset | What it contains | Size and format | Access | Chapters |
|---|---|---|---|---|
| [NYC TLC Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | Every yellow/green taxi and ride-hail trip in New York since 2009 | ~3 billion rows; monthly Parquet (50 to 500 MB each) | 🟢 | Ch 1 to 8, 14 (course workhorse); A1, A2, optional ML |
| [Wikipedia pageviews](https://dumps.wikimedia.org/other/pageviews/) | Hourly views of every page, every language, since 2015 | ~50 MB compressed per hour; TB overall | 🟢 | Ch 8; A2 |
| [Wikimedia EventStreams](https://stream.wikimedia.org/?doc) | Live stream of all Wikipedia edits | Dozens of events/second; SSE JSON | 🟢 | Ch 9; A3 |
| [GH Archive](https://www.gharchive.org/) | Every public GitHub event, hourly, since 2011 | ~1 to 3 GB/day; JSON.gz; also BigQuery | 🟢/🔵 | Ch 8, 11 |
| [GDELT](https://www.gdeltproject.org/) | Global news events and tone, updated every 15 minutes | TB; CSV; BigQuery | 🟢/🔵 | Ch 8, 9, 11 |
| [Common Crawl](https://commoncrawl.org/) | Petabyte-scale web crawl (WARC, WAT, WET text) | ~hundreds of TB per crawl; S3 | 🔵 | Ch 11 (sample a few segments) |
| [Amazon Reviews 2023 (McAuley Lab)](https://amazon-reviews-2023.github.io/) | ~570 million reviews with metadata | Hundreds of GB; JSONL | 🟢 | Ch 11, 14; optional ML |
| [MovieLens](https://grouplens.org/datasets/movielens/) | Movie ratings (25M and 32M versions) | ~1 GB; CSV | 🟢 | Ch 14 (ALS) |
| [Yelp Open Dataset](https://www.yelp.com/dataset) | Businesses, reviews, users, check-ins | ~9 GB; JSON | 🟡 | Ch 11, 14 |
| [Stack Exchange data dump](https://archive.org/details/stackexchange) | All posts, comments, votes of Stack Overflow and other sites | ~100 GB; XML | 🟢 | Ch 8, 11 |
| [NOAA GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily) | Daily weather from 100,000+ stations, including African stations | ~GB; CSV/Parquet on AWS | 🟢/🔵 | Ch 6, 10 |
| [OpenSky Network](https://opensky-network.org/) | Aircraft position data | Very large | 🔴 research access | Ch 9, 10 |
| [SNAP network datasets](https://snap.stanford.edu/data/) | Social, web, road, citation graphs up to billions of edges | MB to GB; edge lists | 🟢 | Ch 11 |
| [Criteo 1TB Click Logs](https://ailab.criteo.com/criteo-1tb-click-logs-dataset/) | 4 billion ad impressions with labels | ~1 TB | 🟢 | Ch 14 (advanced) |
| [Hugging Face Datasets](https://huggingface.co/datasets) | Thousands of text, audio, image datasets, many streamable in Parquet | Varies | 🟢 | Ch 11 |
| [AWS Registry of Open Data](https://registry.opendata.aws/) | Catalogue of 300+ public datasets in S3 (satellite, genomics, climate) | Varies | 🔵 | All |
| [Google BigQuery public datasets](https://cloud.google.com/bigquery/public-data) | Query TB-scale data (GDELT, GitHub, NOAA, Wikipedia) with SQL | Varies | 🔵 free sandbox quota | Ch 12 |
| [Kaggle Datasets](https://www.kaggle.com/datasets) | Community datasets, incl. PaySim mobile money fraud simulation | Varies | 🟡 | Ch 11, 14 |

## Data you can collect through APIs

These services answer requests from your programs (Chapter 4). Always read the documentation for the current limits and terms, and send a clear User-Agent.

| API | What you can get | Key needed? | Chapters |
|---|---|---|---|
| [World Bank Indicators API](https://datahelpdesk.worldbank.org/knowledgebase/topics/125589) | Thousands of development indicators for every country, by year | No | 4, 6 |
| [Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api) | Historical and forecast weather for any point on Earth, hourly or daily | No, for non-commercial use | 4, 9, 10 |
| [NASA POWER](https://power.larc.nasa.gov/) | Daily solar radiation, temperature, rainfall and humidity for any location, designed for agriculture and energy | No | 4, 10 |
| [Wikimedia APIs](https://www.mediawiki.org/wiki/API:Main_page) | Article lists, page text, links and page views for every Wikipedia, including Kinyarwanda and Swahili | No (a User-Agent is required) | 4, 8, 11 |
| [GDELT DOC API](https://blog.gdeltproject.org/gdelt-doc-2-0-api-debuts/) | Search world news coverage by keyword, country and time | No | 4, 9, 11 |
| [HDX (CKAN) API](https://data.humdata.org/faqs/devs) | Search and download the humanitarian datasets on HDX, including hundreds about Rwanda | No, for public data | 4, 10 |
| [OpenStreetMap Overpass API](https://wiki.openstreetmap.org/wiki/Overpass_API) | Map features (roads, schools, clinics, markets) for an area you choose | No (fair use limits apply) | 4, 10, 11 |
| [UN SDG API](https://unstats.un.org/sdgapi/swagger/) | Sustainable Development Goal indicators by country and year | No | 4, 6 |
| [OpenAQ API](https://docs.openaq.org/) | Air quality measurements from stations and low-cost sensors | Yes, free | 4, 9 |
| [GitHub REST API](https://docs.github.com/en/rest) | Repositories, contributors and activity | Optional token (much higher limits with one) | 4, 11 |
| [Digital Earth Africa STAC API](https://explorer.digitalearth.africa/stac) | Search for satellite images over Africa by place, date and cloud cover | No | 10 |

## Websites made for practising web scraping

Practise on these sites, built for learners, before you scrape a real website:

- [books.toscrape.com](https://books.toscrape.com/): a fake bookshop with 1,000 books over 50 pages (used in Chapter 4).
- [quotes.toscrape.com](https://quotes.toscrape.com/): quotes with authors and tags, including a version built with JavaScript at `/js/` and one behind a login form.
- [webscraper.io test sites](https://webscraper.io/test-sites): fake shops with menus, "load more" buttons and endless scrolling.
- [httpbin.org](https://httpbin.org/): returns whatever status code or delay you ask for, to test your retry and timeout code.

## Simulated data, for when real data is too sensitive

When the real data contains personal information, you can generate realistic fake data instead:

- **PaySim** (on Kaggle): simulated mobile money transactions, based on a real African mobile money service. Useful for fraud detection and network patterns.
- **Faker** plus a small generator of your own: millions of realistic records (names, districts, times) for streaming labs.
- **Synthea**: simulated patient health records.

Here is a small generator of fake mobile money payments:

```python
import random
import time
from faker import Faker

fake = Faker()
districts = ["Gasabo", "Kicukiro", "Nyarugenge", "Huye", "Musanze", "Rubavu", "Nyagatare", "Rusizi"]

def momo_event():
    """Return one fake mobile money payment as a dictionary."""
    return {
        "txn_id": fake.uuid4(),                                 # a random unique ID
        "sender": fake.msisdn()[:10],                           # a fake phone number
        "receiver": fake.msisdn()[:10],
        "district": random.choice(districts),
        "amount": round(random.lognormvariate(8.5, 1.2)),       # mostly small amounts, a few large ones
        "ts": time.time(),                                      # the time of the payment
    }

print(momo_event())
```

Call `momo_event()` in a loop and send each result to Kafka or a file to simulate a live stream (Chapter 9).

## Which dataset for which assignment?

| Assignment | Main dataset | Other good choices |
|---|---|---|
| Lab 4 (collecting data) | World Bank and Open-Meteo APIs, books.toscrape.com | NASA POWER; Wikimedia APIs; Overpass |
| [A1 File formats and fast tools](../assignments/a1-formats-engines.md) | New York taxi trips, 12 months | Ookla speed tiles; NOAA GHCN-Daily weather |
| [A2 MapReduce and Spark](../assignments/a2-spark.md) | Wikipedia page views | GH Archive; GDELT |
| [A3 Streaming](../assignments/a3-streaming.md) | Live Wikipedia edits (EventStreams) | Simulated mobile money through Kafka; NASA FIRMS fires |
| [A4 Geospatial data for Rwanda](../assignments/a4-geospatial.md) | CHIRPS, Open Buildings and WorldPop for Rwanda | Digital Earth Africa NDVI; OpenStreetMap roads and health facilities |
| [Optional machine learning exercise](../assignments/optional-ml.md) | New York taxi trips or Amazon Reviews 2023 | PaySim fraud; MovieLens 32M |
| [Capstone](../assignments/capstone.md) | Your choice; African data encouraged | Any combination of the above |
