"""Download the data for the in-class labs.

Usage:
    python labs/download_data.py              # everything the labs need (about 1.5 GB)
    python labs/download_data.py --small      # only January taxi trips and the zone table (about 50 MB)

Files go into labs/data/, or into the folder named by the BDA_DATA environment variable.
Files you already have are skipped, so you can run it again after an interruption.

For a class: the instructor runs this once, copies the folder to a shared drive or USB sticks,
and students point BDA_DATA at their copy. Then nobody needs to download anything in class.
"""
import argparse
import bda

parser = argparse.ArgumentParser()
parser.add_argument("--small", action="store_true", help="only January taxi trips and the zone table")
args = parser.parse_args()

if args.small:
    bda.taxi(["2024-01"])
    bda.taxi_zones()
    print("Done. Data folder:", bda.data_dir())
else:
    bda.all_lab_data()
