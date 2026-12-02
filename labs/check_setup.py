"""Check that your computer is ready for the course. Run:  python labs/check_setup.py

It checks Python, the course packages, Java, a tiny Spark job, the lab data folder, and disk space.
Send a screenshot of the result to a tutor if anything says FAIL.
"""
import importlib
import shutil
import subprocess
import sys

ok = True

def report(passed, message, fix=""):
    global ok
    ok = ok and passed
    print(("  OK    " if passed else "  FAIL  ") + message + ("" if passed or not fix else f"\n        -> {fix}"))

print("Checking your setup for Big Data Analytics with Python\n")

report(sys.version_info >= (3, 10), f"Python {sys.version.split()[0]}", "install Python 3.10 or newer (3.12 recommended)")

packages = ["numpy", "pandas", "pyarrow", "polars", "duckdb", "dask", "pyspark", "matplotlib", "requests",
            "bs4", "geopandas", "h3", "xarray", "rioxarray", "networkx", "sklearn", "deltalake", "pytest"]
missing = []
for name in packages:
    try:
        importlib.import_module(name)
    except Exception:
        missing.append(name)
report(not missing, "course packages installed" if not missing else f"missing packages: {', '.join(missing)}",
       "run: pip install -r requirements.txt   (or: conda env create -f environment.yml)")

java = shutil.which("java")
if java:
    out = subprocess.run([java, "-version"], capture_output=True, text=True).stderr
    first = next((l for l in out.splitlines() if "version" in l), out.splitlines()[0] if out else "")
    report(any(v in first for v in ('"17', '"21', '"22', '"23', '"24', '"25', " 17", " 21")),
           f"Java found: {first.strip()}", "Spark needs Java 17 or 21: see 'Setting up your computer'")
else:
    report(False, "Java not found", "Spark needs Java 17 or 21: see 'Setting up your computer'")

if "pyspark" not in missing and java:
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.master("local[*]").appName("check").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        total = spark.range(1_000_000).selectExpr("sum(id) AS s").first().s
        spark.stop()
        report(total == 499999500000, "a small Spark job ran correctly")
    except Exception as error:
        report(False, f"Spark could not start: {str(error).splitlines()[0]}", "check JAVA_HOME, or use Docker or Colab")

try:
    import bda
    folder = bda.data_dir()
    found = sorted(p.name for p in folder.glob("yellow_tripdata_*.parquet"))
    report(bool(found), f"lab data folder: {folder} ({len(found)} taxi files)",
           "run: python labs/download_data.py   (or copy the folder from the shared drive)")
    free_gb = shutil.disk_usage(folder).free / 1e9
    report(free_gb > 10, f"free disk space: {free_gb:.0f} GB", "free up at least 10 GB for lab data and outputs")
except Exception as error:
    report(False, f"could not check the data folder: {error}", "run this script from the course repository folder")

print("\nAll good: you are ready for day 1!" if ok else "\nSome checks failed. Fix them, or switch to Docker or Colab for now.")
