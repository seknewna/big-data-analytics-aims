# 10. Maps and satellite data

!!! abstract "What you will learn"
    - The two kinds of map data, vector and raster, and the file formats used for big map data.
    - Why joining points to areas ("which district is this clinic in?") is slow at scale.
    - How the H3 hexagon grid turns map problems into fast table joins.
    - How to process large climate and satellite data with xarray and Dask.
    - Which tools add map features to DuckDB and Spark.

Map data, also called **geospatial** data, is among the most useful big data for Africa. Agriculture, climate adaptation, access to health care, city planning and disaster response all depend on it.

## 10.1 Vector and raster data

| | Vector | Raster |
|---|---|---|
| What it is | Points, lines and shapes, each with information attached | A grid of cells (pixels), each holding a value |
| Examples | Health facilities (points), roads (lines), district borders (shapes), buildings | Rainfall (CHIRPS), satellite images (Sentinel-2), population grids (WorldPop), elevation |
| File formats for big data | **GeoParquet**, FlatGeobuf | **Cloud-Optimised GeoTIFF (COG)**, **Zarr**, NetCDF |
| Python tools | GeoPandas, Shapely, DuckDB spatial, Apache Sedona | rasterio, rioxarray, xarray with Dask |

A simple way to remember: a vector map is like a drawing made of lines, a raster map is like a photo made of pixels.

### Coordinate systems: a common trap

Positions are usually stored as latitude and longitude, in **degrees** (the system called EPSG:4326). That is fine for storing locations, but **wrong for measuring distances and areas**. One degree of longitude is about 111 km at the equator but much less near the poles.

To measure in metres in Rwanda, convert to the UTM zone 35 South system (EPSG:32735). Converting from one system to another is called **projecting**.

## 10.2 GeoPandas basics

GeoPandas is pandas with a special `geometry` column that holds shapes.

```python
import geopandas as gpd

# Rwanda's district borders (for example from geoBoundaries or HDX)
districts = gpd.read_file("data/rwa_adm2.geojson").to_crs(32735)   # project to metres
districts["area_km2"] = districts.area / 1e6                        # m² to km²
print(districts[["shapeName", "area_km2"]].sort_values("area_km2").head())

# Health facilities as points
facilities = gpd.read_file("data/rwa_health_facilities.geojson").to_crs(32735)

# Spatial join: for each facility, find the district it lies within
joined = gpd.sjoin(facilities, districts[["shapeName", "geometry"]], predicate="within")
print(joined.groupby("shapeName").size().sort_values())   # facilities per district

districts.to_parquet("data/rwa_adm2.parquet")   # save as GeoParquet: smaller and faster
```

**What `sjoin` does:** a normal join matches rows by equal keys. A **spatial join** matches rows by location. Here, each facility point is matched with the district shape that contains it.

## 10.3 Why spatial joins are slow at scale

A simple approach checks every point against every shape. Rwanda has about 2,000 sectors. With 10 million buildings, that is 10 million × 2,000 = 20 billion "is this point inside this shape?" tests. Each test involves geometry calculations. That is far too slow.

Real systems use a **spatial index** to avoid most of these tests:

- **R-trees** (used by GeoPandas and PostGIS) draw a box around each shape. First they check the boxes, which is very quick. Only points inside a box get the exact, slower test.
- **Grids** (geohash, S2, H3) give each location a **cell ID**. Then the spatial join becomes an ordinary join on cell IDs. Spark, DuckDB and Polars are extremely good at ordinary joins, and they spread them across machines easily.

## 10.4 H3: a world made of hexagons

H3, first developed by Uber, covers the whole Earth with hexagons. There are 16 sizes, called **resolutions**. Each hexagon has a unique ID, and each one sits inside a larger parent hexagon.

| Resolution | Average area of one cell | Good for |
|---|---|---|
| 5 | about 250 km² | Regional climate summaries |
| 7 | about 5 km² | Sector-level analysis in Rwanda |
| 8 | about 0.7 km² | City neighbourhoods |
| 9 | about 0.1 km² | Street blocks |

**Why hexagons and not squares?** In a square grid, some neighbours touch at a side and some only at a corner, so they are at different distances. In a hexagon grid, all six neighbours are at the same distance. This makes smoothing and movement analysis fairer.

```python
import h3   # version 4

kigali = (-1.9441, 30.0619)                     # latitude, longitude
cell = h3.latlng_to_cell(*kigali, 8)            # the resolution-8 hexagon containing Kigali centre
print(cell)                                     # a text ID such as '887a6e...'
print(h3.cell_to_latlng(cell))                  # the centre of that hexagon
print(h3.grid_disk(cell, 1))                    # the cell plus its 6 neighbours
print(h3.cell_to_parent(cell, 5))               # the bigger resolution-5 cell containing it
print(h3.cell_area(cell, unit="km^2"))          # its area
```

### Counting millions of buildings per hexagon with DuckDB

```python
import duckdb

con = duckdb.connect()
con.sql("INSTALL h3 FROM community; LOAD h3;")   # H3 functions for DuckDB
con.sql("INSTALL spatial; LOAD spatial;")        # general map functions

# Google Open Buildings for Rwanda: one row per building with latitude, longitude, area, confidence
con.sql("""
    CREATE TABLE b AS
    SELECT h3_latlng_to_cell(latitude, longitude, 8) AS h8,   -- the hexagon of each building
           area_in_meters,
           confidence
    FROM read_csv_auto('data/open_buildings_rwanda/*.csv.gz')
    WHERE confidence >= 0.75                                 -- keep confident detections only
""")

con.sql("""
    SELECT h8,
           count(*)            AS n_buildings,
           sum(area_in_meters) AS built_m2
    FROM b
    GROUP BY h8                        -- an ordinary GROUP BY: no geometry needed
    ORDER BY n_buildings DESC
    LIMIT 10
""").show()
```

**The trick to notice:** once each building has a hexagon ID, "how many buildings in each area?" is a simple `GROUP BY`. No point-in-shape tests at all.

### H3 in Spark

```python
import h3
import pandas as pd
from pyspark.sql import functions as F, types as T

@F.pandas_udf(T.StringType())
def to_h3(lat: pd.Series, lng: pd.Series) -> pd.Series:
    """Convert batches of coordinates to resolution-8 H3 cell IDs."""
    return pd.Series([h3.latlng_to_cell(a, b, 8) for a, b in zip(lat, lng)])

points = spark.read.parquet("data/points.parquet").withColumn("h8", to_h3("lat", "lng"))
```

On Databricks, H3 functions are built into SQL (for example `h3_longlatash3`). Apache Sedona, below, also provides them.

## 10.5 Map functions in DuckDB and Apache Sedona

When you do need real geometry (exact borders, distances, intersections), use a spatial SQL engine.

```python
con.sql("""
    SELECT d.shapeName, count(*) AS n
    FROM ST_Read('data/rwa_adm2.geojson') AS d          -- read the district shapes
    JOIN 'data/facilities.parquet' AS f
      ON ST_Contains(d.geom, ST_Point(f.lon, f.lat))    -- is the facility inside the district?
    GROUP BY 1
    ORDER BY 2 DESC
""").show()
```

**Apache Sedona** adds map data types, map functions and fast spatial joins to Spark:

```python
from sedona.spark import SedonaContext

config = SedonaContext.builder().config(
    "spark.jars.packages",
    "org.apache.sedona:sedona-spark-shaded-<spark-version>_2.13:<sedona-version>",
).getOrCreate()
sedona = SedonaContext.create(config)

sedona.read.format("geoparquet").load("data/buildings.parquet").createOrReplaceTempView("b")
sedona.read.format("geoparquet").load("data/rwa_adm3.parquet").createOrReplaceTempView("s")

sedona.sql("""
    SELECT s.shapeName, count(*) AS n
    FROM s JOIN b ON ST_Contains(s.geometry, b.geometry)
    GROUP BY s.shapeName
""").show()
```

Sedona automatically splits the map into regions and sends each region to a different machine, so only nearby shapes and points are ever compared.

## 10.6 Large rasters with xarray and Dask

Climate data is a cube of numbers: **time × latitude × longitude**. **xarray** lets you work with such cubes using names (`time`, `latitude`) instead of positions (axis 0, axis 1). When you add `chunks=`, xarray uses Dask (Chapter 6) to process the cube in pieces, so it can be much larger than your memory.

### Example: CHIRPS rainfall over Rwanda

CHIRPS provides daily rainfall estimates at about 5 km resolution, from 1981 to today. The examples use CHIRPS version 2.0 file names. The Climate Hazards Center has been releasing CHIRPS version 3, so check their website and adjust the file names if you use the newer version.

```python
import xarray as xr

# Yearly files of global daily rainfall (about 1 GB each), for example:
# https://data.chc.ucsb.edu/products/CHIRPS-2.0/global_daily/netcdf/p05/chirps-v2.0.2023.days_p05.nc
ds = xr.open_mfdataset(
    "data/chirps/chirps-v2.0.*.days_p05.nc",   # open many files as one cube
    chunks={"time": 365},                      # process one year at a time
    combine="by_coords",
)

# Cut out Rwanda's bounding box. Nothing is read yet: it is lazy.
rw = ds.precip.sel(latitude=slice(-2.9, -1.0), longitude=slice(28.8, 30.95))

monthly = rw.resample(time="MS").sum()                    # total rain in each month
clim = monthly.groupby("time.month").mean("time")         # average January, average February, ...
anom = monthly.groupby("time.month") - clim               # how wet or dry each month was vs normal
season_a = monthly.sel(time=monthly.time.dt.month.isin([9, 10, 11, 12]))   # Season A: Sept to Dec

clim.compute().plot(col="month", col_wrap=4, cmap="Blues")   # now compute and draw 12 small maps
```

**Line by line:**

- `open_mfdataset` opens many files as if they were one dataset.
- `.sel(...slice...)` keeps only Rwanda. Doing this early means the rest of the work is much smaller.
- `resample(time="MS")` groups days into months ("MS" means "month start").
- `groupby("time.month").mean` gives the **climatology**: the normal rainfall for each calendar month.
- Subtracting the climatology gives the **anomaly**: positive means wetter than normal, negative means drier.
- Nothing is actually computed until `.compute()`.

### From pixels to districts

```python
import pandas as pd
import rioxarray  # adds the .rio tools to xarray

# Yearly totals, labelled with their coordinate system so they can be clipped to shapes
annual = (rw.resample(time="YS").sum()
            .rio.write_crs(4326)
            .rio.set_spatial_dims(x_dim="longitude", y_dim="latitude"))

districts4326 = districts.to_crs(4326)       # the shapes must use the same system as the raster

rows = []
for _, d in districts4326.iterrows():
    clipped = annual.rio.clip([d.geometry], all_touched=True)   # keep pixels inside this district
    mean_rain = clipped.mean(["latitude", "longitude"]).to_series()
    rows.append(mean_rain.rename(d.shapeName))

district_rain = pd.concat(rows, axis=1)      # a table: one row per year, one column per district
```

`all_touched=True` includes every pixel the border touches. Without it, small districts might end up with very few pixels.

### Satellite images: COGs and STAC

Modern satellite archives (Sentinel-2, Landsat, Digital Earth Africa) store images as **Cloud-Optimised GeoTIFFs** in cloud storage, and list them in a searchable catalogue called **STAC** (SpatioTemporal Asset Catalog). You search the catalogue for the place and dates you want, then download only the pixels you need.

```python
# pip install pystac-client odc-stac
from pystac_client import Client
import odc.stac

catalog = Client.open("https://explorer.digitalearth.africa/stac")

items = catalog.search(
    collections=["s2_l2a"],                         # Sentinel-2 surface reflectance
    bbox=[30.0, -2.0, 30.2, -1.9],                  # a small area near Kigali
    datetime="2024-06-01/2024-08-31",               # the dry season
    query={"eo:cloud_cover": {"lt": 20}},           # less than 20% cloud
).item_collection()

cube = odc.stac.load(items, bands=["red", "nir"], resolution=10,
                     chunks={"x": 2048, "y": 2048})  # lazy, in Dask chunks

# NDVI measures how green the vegetation is: close to 0 = bare, close to 1 = dense
ndvi = (cube.nir - cube.red) / (cube.nir + cube.red)
ndvi.median("time").compute().plot(cmap="RdYlGn", vmin=0, vmax=0.8)
```

**About NDVI:** healthy plants reflect a lot of near-infrared light (`nir`) and absorb red light. So the formula is high for green vegetation and low for bare soil or buildings. Taking the median over time removes leftover clouds.

!!! info "Access"
    Digital Earth Africa's data is free and stored in Amazon's Cape Town region (`af-south-1`). Some readers need the setting `AWS_NO_SIGN_REQUEST=YES`. Check the Digital Earth Africa documentation for current addresses and collection names.

## Lab 10: Rainfall, buildings and people in Rwanda

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab10_geospatial.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab10_geospatial.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

1. Download CHIRPS daily data for 2015 to 2024 (or the monthly files if your internet is slow). Compute the Season A (September to December) and Season B (March to May) rainfall totals for each district and each year.
2. Find the driest Season B of the decade for each district.
3. Count Google Open Buildings per H3 cell at resolution 7. Join this with WorldPop population added up to the same cells. Compute buildings per 1,000 people.
4. Draw maps of the results. *Hint: `h3.cell_to_boundary` gives the corners of each hexagon, which you can turn into shapes for GeoPandas.*
5. Write a one-page note: which areas have both many people and very variable rainfall?

## Check yourself

1. Why should you not calculate areas in EPSG:4326?
2. Explain how H3 turns a spatial join into an ordinary join. What precision do you lose?
3. Why are COGs with STAC better for cloud work than downloading whole satellite images?

??? success "Answer to question 2"
    Each point and each area is given the ID of the hexagon it falls in. Matching then only compares IDs, which is an ordinary equality join. You lose precision at the edges: a hexagon can straddle a border, so points near a border may be assigned to the wrong area. Smaller hexagons reduce this error but create more cells.

## Further reading

- Rey, Arribas-Bel and Wolf. *Geographic Data Science with Python* (free online).
- H3 documentation: [h3geo.org](https://h3geo.org/)
- xarray tutorial: [tutorial.xarray.dev](https://tutorial.xarray.dev/)
- Digital Earth Africa: [digitalearthafrica.org](https://www.digitalearthafrica.org/)
- Funk et al. (2015). *The climate hazards infrared precipitation with stations: a new environmental record for monitoring extremes*. Scientific Data.
