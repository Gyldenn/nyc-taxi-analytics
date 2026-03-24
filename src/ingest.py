"""Download NYC TLC Yellow Taxi trip data and taxi zone lookup.

Data source:
  https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Files downloaded:
  - yellow_tripdata_2024-01.parquet  (~150 MB, ~3M trips)
  - taxi_zone_lookup.csv             (265 rows, zone metadata)
"""
import urllib.request
from pathlib import Path

ROOT = Path(__file__).parent.parent
RAW_DIR = ROOT / "data" / "raw"
LOOKUP_DIR = ROOT / "data" / "lookup"

TRIP_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_2024-01.parquet"
)
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

TRIP_FILE = RAW_DIR / "yellow_tripdata_2024-01.parquet"
ZONE_FILE = LOOKUP_DIR / "taxi_zone_lookup.csv"


def _download(url: str, dest: Path) -> None:
    if dest.exists():
        print(f"  [skip] {dest.name} already present")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"  [fetch] {url}")
    print(f"          -> {dest}")
    urllib.request.urlretrieve(url, dest)
    size_mb = dest.stat().st_size / 1_000_000
    print(f"  [done]  {size_mb:.1f} MB saved")


def ingest() -> None:
    """Download all raw source files if not already present."""
    print("--- Ingestion ---")
    _download(ZONE_URL, ZONE_FILE)
    _download(TRIP_URL, TRIP_FILE)
