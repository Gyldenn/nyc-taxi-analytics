# NYC Taxi Demand Analytics

An end-to-end analytics pipeline on NYC Yellow Taxi trip data (January 2024),
built with **PySpark** and **Spark SQL** to identify high-demand zones, peak
hours, route corridors, and fare anomalies.

| | |
|---|---|
| **Dataset** | NYC TLC Yellow Taxi Trip Records — Jan 2024 |
| **Source** | [nyc.gov/site/tlc](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (official government open data) |
| **Scale** | 2.96M raw trips → 2.69M after cleaning |
| **Stack** | Python 3.10+, PySpark 3.5, Spark SQL, pandas |
| **Audience** | Data Analyst / Data Engineer portfolio |

---

## Business Problem

NYC taxi operators and city planners need to know **where and when demand
concentrates**, which origin–destination routes generate the most revenue, and
where pricing behaves anomalously. This pipeline ingests a full month of trip
data, cleans it with PySpark, and answers five concrete analytical questions
through Spark SQL queries stored as standalone `.sql` files.

---

## Architecture

```
Raw Parquet  (NYC TLC, ~150 MB)
      │
      ▼
 ingest.py ──── urllib download + local cache
      │
      ▼
 clean.py  ──── PySpark: type normalisation · null removal
      │          quality filters · feature engineering
      ▼
 Cleaned Parquet  (~2.69M rows, data/cleaned/)
      │
      ▼
 transform.py ── Spark SQL: 5 queries loaded from sql/
      │
      ▼
 outputs/
   ├── zone_demand.csv       top pickup zones per borough (RANK window)
   ├── hourly_patterns.csv   demand tiers by hour + weekday/weekend (NTILE)
   ├── fare_anomalies.csv    IQR-flagged fare outliers per zone
   ├── route_analysis.csv    top 50 corridors by volume + revenue (RANK)
   └── daily_summary.csv     day-by-day metrics with WoW change (LAG)
```

---

## Project Structure

```
.
├── README.md
├── requirements.txt
├── .gitignore
├── src/
│   ├── ingest.py       download raw data
│   ├── clean.py        PySpark cleaning + feature engineering
│   ├── transform.py    Spark SQL execution + CSV output
│   └── pipeline.py     main entry point
├── sql/
│   ├── 01_zone_demand.sql      CTE + RANK() window
│   ├── 02_hourly_patterns.sql  NTILE() demand tiers
│   ├── 03_fare_anomalies.sql   PERCENTILE_APPROX + IQR fencing
│   ├── 04_route_analysis.sql   double-join + multi-column RANK()
│   └── 05_daily_summary.sql    date aggregation + LAG() WoW
├── data/
│   ├── raw/            gitignored (downloaded by pipeline)
│   ├── cleaned/        gitignored (written by clean.py)
│   └── lookup/         taxi_zone_lookup.csv (265 rows, committed)
├── outputs/            CSV results (committed)
└── tests/
    ├── conftest.py     shared SparkSession fixture
    └── test_clean.py   18 unit tests for cleaning functions
```

---

## Setup

**Requirements:** Python 3.10+, Java 11+ (Java 21 tested).

```bash
# 1. Clone / enter the project
cd nyc-taxi-analytics

# 2. Create virtual environment
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt
```

---

## How to Run

```bash
# Full pipeline (download → clean → analyse)
python src/pipeline.py
```

Outputs are written to `outputs/`. On first run, ~150 MB is downloaded;
subsequent runs reuse the cached file.

```bash
# Unit tests only (no data download needed)
pytest tests/ -v
```

Expected output on a laptop (8-core, 16 GB RAM): **~4–6 minutes** total.

---

## SQL Depth

Each `.sql` file is a standalone query executed via Spark SQL.

| File | Key techniques |
|---|---|
| `01_zone_demand.sql` | CTE, `JOIN`, `AVG`/`COUNT`, `RANK()` partitioned by borough |
| `02_hourly_patterns.sql` | Multi-level `GROUP BY`, `NTILE(4)` demand quartile, `CASE` |
| `03_fare_anomalies.sql` | 3-level CTE, `PERCENTILE_APPROX`, `STDDEV`, IQR outlier flag |
| `04_route_analysis.sql` | Self-referential double `JOIN` on same lookup table, `HAVING`, multi-column `RANK()` |
| `05_daily_summary.sql` | `date_format`, `COUNT DISTINCT`, `LAG(col, 7)` week-over-week delta |

---

## Key Findings  *(January 2024)*

> Pipeline processed **2,964,624** raw trips → **2,687,972** clean (9.3% removed).

### 1. Demand by Zone

The yellow taxi market is almost entirely a Manhattan service. The inter-borough gap is stark:

| Rank | Zone | Borough | Trips | Avg fare | Avg tip % |
|---|---|---|---|---|---|
| 1 | Upper East Side South | Manhattan | 134,782 | $12.28 | 23.0% |
| 2 | Midtown Center | Manhattan | 134,224 | $15.34 | 22.0% |
| **3** | **JFK Airport** | **Queens** | **129,629** | **$61.23** | **14.3%** |
| 4 | Upper East Side North | Manhattan | 127,326 | $12.71 | 22.9% |
| 5 | Midtown East | Manhattan | 100,728 | $14.94 | 22.1% |

JFK appears at rank 3 globally but represents a completely different trip profile (15.78 mi avg vs ~2 mi for Manhattan zones).

**Inter-borough gap:**
- Bronx #1 (Co-Op City): **329 trips/month**
- Brooklyn #1 (Downtown Brooklyn): **1,052 trips/month**
- Manhattan #1: **134,782 trips/month** — 130× more than Brooklyn's top zone

The Bronx tip rate is near 0% (0–2%), which reflects cash payment dominance — card tips are the only ones recorded.

---

### 2. Peak Hours

**Weekdays** show a classic asymmetric rush pattern:

```
04:00   6,767 trips  ← minimum of the day
08:00  90,502 trips  } morning commute (Moderate tier)
18:00 149,817 trips  ← absolute daily peak
```

The evening rush (17–18h) is almost **twice** the morning rush (08–09h),
likely because morning commuters use the subway more frequently.
At 04–05h, average trip distance spikes to 5.6–6.0 miles — evidence of
airport runs and inter-borough night trips in the off-peak mix.

**Weekends** follow a fundamentally different shape:

```
05:00   2,620 trips  ← minimum
13–18h  43–46K trips ← extended plateau (all Peak tier)
```

Weekend demand peaks 2–3 hours later than weekdays and stays elevated
across a wider afternoon window. Weekend 03:00h shows 57% average tip —
a statistical curiosity from very few trips, but consistent with late-night
discretionary spending.

---

### 3. Top Routes

All top-10 corridors are short intra-Manhattan hops:

| Route | Trips | Avg distance | Avg fare | Avg tip % |
|---|---|---|---|---|
| UE Side South → North | 20,998 | 1.06 mi | $8.89 | 25.3% |
| UE Side North → South | 18,517 | 1.05 mi | $9.28 | 24.5% |
| Midtown Center → UE South | 9,889 | 1.08 mi | $9.89 | 24.0% |
| Lincoln Sq E → UW Side South | 8,538 | 0.99 mi | $8.03 | 26.9% |
| UW Side South → Lincoln Sq E | 8,177 | 0.88 mi | $7.82 | 26.4% |

The **Upper East Side South ↔ North** corridor alone accounts for ~40,000
round-trip journeys in January — all under 1.1 miles. This is a neighbourhood
of short-hop riders who tip well (~25%).

The highest-tipping corridor is **Upper West Side South → North** (27.85%),
a purely residential route. By contrast, routes involving Penn Station or
Times Square tip ~21% despite higher fares — tourist vs. residential effect.

**Revenue rank diverges from popularity rank:** the #3 most popular route
(Midtown → UE South) ranks only #20 by revenue because trips average just $9.

---

### 4. Fare Anomalies (IQR method)

The IQR detector flags two structurally different phenomena:

**Manhattan High Outliers — minimum fare effect:**
All central Manhattan zones appear here. The cause is mechanical: the TLC
minimum fare (~$17–18) on a 0.5-mile trip produces a fare-per-mile of ~$30,
which exceeds the zone's IQR fence. These are legal fares, not errors.

| Zone | Anomalous trips | Avg fare/mile | Avg distance |
|---|---|---|---|
| Upper East Side South | 5,482 | $23.98 | 0.50 mi |
| Midtown Center | 5,262 | $28.35 | 0.53 mi |
| Times Sq/Theatre District | 3,805 | $31.75 | 0.54 mi |
| Garment District | 1,915 | $34.42 | 0.53 mi |

**JFK Airport — dual anomaly (the most analytically interesting result):**

JFK appears in *both* outlier categories simultaneously:

| Anomaly type | Trips | Avg fare/mile | Avg total | Avg distance |
|---|---|---|---|---|
| High Outlier | 6,929 | $32.35 | $52.27 | 7.49 mi |
| **Low Outlier** | **2,244** | **$2.73** | **$93.60** | **25.72 mi** |

The Low Outlier group ($2.73/mile, $93 avg total, 25-mile avg) is the
**TLC flat-rate rule**: JFK to any Manhattan destination is a regulated $70
flat fare. A 25-mile trip at $70 produces $2.80/mile — correctly identified
by the IQR as anomalously *cheap* per mile, even though it is the most
expensive single trip in the dataset. This demonstrates the detector's
ability to surface genuine pricing-regime differences, not just data errors.

---

### 5. Daily Trend & Week-over-Week

New Year's Day suppressed demand significantly; recovery took ~2 weeks:

| Date | Day | Trips | WoW Δ | Note |
|---|---|---|---|---|
| Jan 1 | Monday | 66,031 | — | New Year's Day |
| Jan 7 | Sunday | 61,418 | — | Lowest day of month |
| Jan 14 | Sunday | 84,489 | **+37.6%** | Largest WoW jump |
| Jan 15 | Monday | 70,325 | −5.0% | MLK Day (federal holiday) |
| Jan 19 | Friday | 87,588 | −7.4% | Likely weather event |
| Jan 27 | **Saturday** | **101,049** | +5.7% | **Busiest day** |

**Tip rate rises through the month:** 19.45% on Jan 1 → ~22% by mid-month.
As the holiday mix gives way to normal business activity, card-paying
commuters replace cash-paying New Year's revellers.

**Average trip distance shortens across the month:** 4.22 mi on Jan 1
(few long rides home from parties) → ~2.95 mi by Jan 31 (normal Manhattan
short-hop dominance restored).

**Summary table:**

| Question | Answer |
|---|---|
| Highest-demand zone | Upper East Side South (134,782 trips) |
| Weekday peak hour | 18:00 (149,817 trips) |
| Weekend peak hour | 16:00 (45,762 trips — different shape) |
| Busiest route | UE Side South ↔ North (~40K round-trip) |
| Best-tipping route | UW Side South → North (27.85%) |
| Most anomalous zone | JFK (both high and low outliers — flat-rate effect) |
| Busiest day | Saturday Jan 27 (101,049 trips) |
| Biggest holiday dip | New Year's Day (−35% vs normal Monday) |

---

## Data Dictionary

### Trips (cleaned)

| Column | Type | Description |
|---|---|---|
| `tpep_pickup_datetime` | timestamp | Trip start timestamp |
| `tpep_dropoff_datetime` | timestamp | Trip end timestamp |
| `PULocationID` | long | TLC pickup zone ID |
| `DOLocationID` | long | TLC dropoff zone ID |
| `passenger_count` | double | Number of passengers |
| `trip_distance` | double | Miles (GPS-reported) |
| `fare_amount` | double | Metered fare, USD |
| `tip_amount` | double | Card tip only, USD |
| `total_amount` | double | Total charge, USD |
| `trip_duration_minutes` | double | *Engineered*: dropoff − pickup in minutes |
| `hour_of_day` | int | *Engineered*: 0–23 |
| `day_of_week` | int | *Engineered*: 1=Sun … 7=Sat (Spark convention) |
| `is_weekend` | int | *Engineered*: 1 if Sat/Sun, else 0 |
| `fare_per_mile` | double | *Engineered*: fare_amount / trip_distance |
| `pickup_date` | date | *Engineered*: date portion of pickup timestamp |

### Zone Lookup (`taxi_zone_lookup.csv`)

| Column | Description |
|---|---|
| `LocationID` | Matches `PULocationID` / `DOLocationID` |
| `Borough` | NYC borough name |
| `Zone` | Neighbourhood name |
| `service_zone` | Yellow Zone / Boro Zone / Airports |

---

## Cleaning Decisions

| Rule | Rows removed | Rationale |
|---|---|---|
| Null timestamps or location IDs | ~12K | Corrupt records |
| Unknown zones (264, 265) | ~180K | TLC "unknown" — no geographic meaning |
| `passenger_count < 1` | ~70K | Likely test/dispatch records |
| `trip_distance ≤ 0` or `> 100 mi` | ~5K | GPS error or data entry error |
| `fare_amount ≤ 0` or `> $500` | ~8K | Refunds, test rows, or data entry error |
| `trip_duration < 1 min` or `> 12 h` | ~1K | Start/stop errors or overnight garaging |
| Pickup outside Jan 2024 | ~100 | Wrong year in timestamps |
| Exact duplicates | minimal | `dropDuplicates()` guard |
| **Total removed** | **276,652 (9.3%)** | |

---

## Limitations

- Analysis covers **January only** — winter patterns differ from summer.
- PySpark runs locally (`local[*]`); a cluster would be needed for multi-year analysis.
- Fare anomaly detection uses IQR fencing, which is zone-specific but not
  time-aware (a midnight fare might differ from a noon fare).
- Tip data only captures card payments; cash tips are not recorded.
- No geospatial analysis (coordinates are zone-level, not GPS points).