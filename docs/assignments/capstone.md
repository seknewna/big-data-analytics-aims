# Capstone project

**Groups of 2 or 3 · 45% of the final grade · Presented on day 15**

## Purpose

Take a real problem and real big data through the whole journey: collect, store, process, analyse, share your results, and handle the data responsibly. Projects that matter to Rwanda or Africa are strongly encouraged.

## What every project must include

1. **Truly big data.** At least one dataset that is big for the tools you use. As a guide: more than 10 GB of raw data, more than 50 million records, or a live stream. Alternatively, combine several medium-sized datasets in a way that needs scalable joins.
2. **At least two tools from the course.** For example Spark with Delta Lake, DuckDB with H3, Dask with xarray, or Structured Streaming with Kafka.
3. **A pipeline others can re-run,** not only notebooks, with at least a few tests and data quality checks (Chapter 12).
4. **A short ethics and data protection note** (Chapter 13).
5. **Evidence about scale:** running times, query plans, memory use, and what would need to change if the data were 10 times bigger.

**Encouraged:** data you collected yourself. Downloading a ready-made file is fine, but projects that gather data through an API or careful web scraping (Chapter 4), with code that can do it again, are very welcome.

## Project ideas

| Idea | Data | Methods |
|---|---|---|
| Monitoring crops in Rwanda's Eastern Province | Digital Earth Africa Sentinel-2 vegetation index (NDVI), CHIRPS rainfall | STAC, xarray and Dask, comparing each season with normal |
| How far people live from health facilities | OpenStreetMap roads, health facility locations (HDX), WorldPop | Road networks, shortest paths at scale, H3 |
| Internet speed and living standards across Africa | Ookla speed tiles, WorldPop, DHS indicators | Spatial joins in DuckDB or Spark, regression |
| Exploring the Kinyarwanda speech dataset | Mozilla Common Voice (Kinyarwanda) | Processing large audio metadata, checking balance across ages and genders |
| Monitoring African news | GDELT events, filtered to Africa | Spark, text analysis, streaming every 15 minutes |
| Spotting mobile money fraud | PaySim simulated transactions, scaled up | Streaming features, network patterns |
| Air quality in African cities | OpenAQ measurements, ERA5 weather | Time series analysis, streaming |
| Rwanda's weather, district by district | Open-Meteo historical weather API for every district centre, CHIRPS rainfall | Collecting data through an API at scale, comparing two rainfall sources |
| Gaps in Wikipedia for African languages | Wikimedia dumps and page views (rw, sw, yo, ha, zu and others) | Spark, network analysis, text similarity |

## Timeline

| Day | Milestone | What to hand in |
|---|---|---|
| 3 | Groups formed | Your group members and a first idea |
| 6 | Proposal | One page: your question, your data (with access confirmed), the tools you will use, the risks |
| 10 | Data check-in | Data loaded into your bronze and silver layers; a short notebook describing the data |
| 14 | Clinic | A 5-minute progress update, with feedback from the instructor and tutors |
| 15 | Final | Repository, a 6 to 8 page report, and an 8-minute presentation plus 2 minutes of questions |

Three weeks is not long. Choose a dataset you can **download and open by day 6**. A modest question answered well is better than an ambitious one left unfinished.

## How the capstone is marked

| Criterion | Weight |
|---|---|
| Why the problem matters, and how clear the question is | 10% |
| Data engineering: loading, storage design, pipeline, tests | 20% |
| Quality of the analysis, and how well it is checked | 25% |
| Evidence and reasoning about scale | 15% |
| Ethics, privacy and data protection | 10% |
| Report and presentation | 15% |
| Each member's contribution (peer feedback and Git history) | 5% |
