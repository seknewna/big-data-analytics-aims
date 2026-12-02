# A4: Geospatial data for Rwanda

**Chapter:** 10 · **Data:** CHIRPS daily rainfall, Google Open Buildings (Rwanda), WorldPop population, geoBoundaries districts and sectors · **Time needed:** about 8 hours · **Choice assignment:** released day 10, due day 13 (choose A4 **or** [A3](a3-streaming.md))

## Goal

Combine raster data (rainfall, population) and vector data (buildings, districts) to produce indicators that could help decision-makers in Rwanda, at district level and on an H3 hexagon grid.

## Tasks

1. **Normal rainfall (25%).** With xarray and Dask, compute the Season A (September to December) and Season B (March to May) rainfall totals for each year (at least 10 years) and each district. Map the long-term average and the coefficient of variation (how much rainfall changes from year to year).
2. **Drought years (15%).** For each district and season, compute how far each year was from normal, in standard deviations. Find the three worst seasons in your record and check whether they match known events. Cite your sources.
3. **Buildings (25%).** Count the Open Buildings (confidence of at least 0.75) in each H3 cell at resolution 7, with DuckDB or Spark, together with the total built area. Join this with WorldPop population added up to the same cells.
4. **A combined indicator (20%).** Build an indicator that combines how many people live in an area with how variable its rainfall is. Explain why you chose that formula. Map it on the H3 grid and summarise it by district.
5. **Performance and limitations (15%).** Report running times and memory use, and explain your chunk sizes. Discuss data quality: buildings the model missed or invented, the assumptions behind the population model, and how accurate CHIRPS is in mountainous areas.

## Tips

- Cut the rasters to Rwanda's bounding box as early as possible: everything after that becomes much smaller.
- Use EPSG:32735 for any area calculation.
- If your internet is slow, use the CHIRPS monthly files instead of the daily ones for task 1.
