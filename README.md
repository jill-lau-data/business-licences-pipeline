# City of Vancouver Business Licences — Data Engineering Pipeline

An end-to-end data engineering pipeline built with Python, Pandas, PyArrow, SQLite, and Matplotlib using the **Medallion Architecture (Bronze → Silver → Gold)** on the City of Vancouver Business Licences dataset.

## Data Source
- **Dataset Portal:** [City of Vancouver Open Data — Business Licences](https://opendata.vancouver.ca/explore/assets/business-licences/)
- **API Console:** [Open Data API v2.1 Console](https://opendata.vancouver.ca/explore/assets/business-licences/api/)
- **Ingestion Endpoint:** `https://opendata.vancouver.ca/api/explore/v2.1/catalog/datasets/business-licences/exports/json`
  *(Uses the `/exports/json` bulk export endpoint instead of `/records` to bypass the 10,000-record API limit and extract the full dataset in a single request.)*

## Architecture Overview

```text
City of Vancouver Open Data API (/exports/json)
        │
        ▼
[01_bronze_ingestion.ipynb]
  └── Bronze Layer: Raw JSON (Hive-partitioned by extract_date)
      • 208,007 records | 143.90 MB
        │
        ▼
[02_silver_transformation.ipynb]
  └── Silver Layer: Cleansed & Validated Parquet
      • Schema standardization, postal code formatting, geo-extraction
      • PK deduplication (licencersn) & Data Quality flagging
      • 208,007 records | 9.75 MB (~93% storage reduction)
        │
        ▼
[03_gold_modeling.ipynb]
  └── Gold Layer: Analytical Star Schema (1 Fact + 4 Dimensions)
      • Deterministic surrogate keys & PK/FK referential integrity checks
      • SQLite analytical validation & Matplotlib reporting
```
> **Note:** All record counts, DQ metrics, and charts in this README reflect the dataset snapshot extracted on **2026-11-29**.

## Repository Structure

```text
.
├── 01_bronze_ingestion.ipynb        # Resilient API extraction to raw JSON
├── 02_silver_transformation.ipynb   # Cleaning, typing, deduplication, and DQ checks
├── 03_gold_modeling.ipynb           # Star Schema modeling, integrity assertions, SQL & charts
├── bronze/
│   └── extract_date=YYYY-MM-DD/
│       └── business_licences_raw.json
├── silver/
│   └── extract_date=YYYY-MM-DD/
│       └── business_licences_silver.parquet
├── gold/
│   ├── fact_business_licence.parquet
│   ├── dim_business.parquet
│   ├── dim_location.parquet
│   ├── dim_status.parquet
│   └── dim_date.parquet
├── images/
│   ├── gold_star_schema.png
│   └── 2025_licences_by_local_area.png
├── requirements.txt
└── README.md
```

## Pipeline Layers & Technical Details

### 1. Bronze Layer ([01_bronze_ingestion.ipynb](01_bronze_ingestion.ipynb))

* **Full Export Extraction:** Queries the `/exports/json` endpoint to retrieve the full dataset (208,007 records) and bypass the 10,000-record pagination limit of the `/records` API.
* **Resilient HTTP Handling:** Uses a `requests.Session` configured with exponential backoff retries (`HTTP 429` and `5xx`) and a tuple timeout `(15s connect, 180s read)`. Fails fast on error to avoid writing partial files.
* **Partitioning:** Saves the unmodified JSON payload into Hive-style partitions (`bronze/extract_date=YYYY-MM-DD/`) to preserve historical snapshots and allow safe reruns without duplicating data.

### 2. Silver Layer ([02_silver_transformation.ipynb](02_silver_transformation.ipynb))

* **Dynamic Partition Loading:** Automatically locates the latest Bronze partition using `glob` and aligns the Silver output partition date to prevent cross-midnight mismatches.
* **Schema & Format Standardization:**
  * Converts date/timestamp columns (`issueddate`, `expireddate`, `extractdate`) to proper datetime types.
  * Casts integer identifiers (`licencersn`, `folderyear`, `licencerevisionnumber`) to nullable `Int64`.
  * Standardizes Canadian postal codes to `A1A 1A1` format using regex validation (invalid/missing entries set to `pd.NA`).
  * Flattens `geo_point_2d` into `latitude` and `longitude` float columns and drops raw nested geometry fields (`geom`, `geo_point_2d`).
* **Primary Key Validation:** Confirms `licencersn` is 100% unique with zero nulls across all 208,007 rows, with defensive deduplication keeping the latest `extractdate`/`issueddate`.
* **Storage Optimization:** Saves the cleaned dataset as Parquet (`pyarrow`), reducing file size from **143.90 MB** (JSON) to **9.75 MB** (~93% compression).

#### Data Quality Checks (Flag, Don't Drop)

Rather than silently dropping edge-case records, anomalies are flagged so downstream analysts can filter or audit them as needed:

| Check | Rule | Passed | Failed | Total |
| :--- | :--- | ---: | ---: | ---: |
| `dq_valid_date_range` | `expireddate >= issueddate` (where both exist) | 207,911 | 96 | 208,007 |
| `dq_non_negative_metrics` | `feepaid >= 0` and `numberofemployees >= 0` | 208,006 | 1 | 208,007 |

### 3. Gold Layer ([03_gold_modeling.ipynb](03_gold_modeling.ipynb))

Models the Silver dataset into a Kimball-style **Star Schema** optimized for BI and SQL analytics, with programmatic `assert` checks verifying PK uniqueness, zero row fan-out, and 100% FK referential integrity before saving to Parquet.

![Gold Star Schema](images/gold_star_schema.png)

#### Gold Table Summary

| Table | Type | Grain / PK | Rows | Key Attributes |
| :--- | :--- | :--- | ---: | :--- |
| `fact_business_licence` | Fact | `licencersn` | 208,007 | Degenerate dims (`licencenumber`, `licencerevisionnumber`, `folderyear`), 5 FKs, measures (`feepaid`, `numberofemployees`), 2 DQ flags |
| `dim_business` | Dimension | `business_key` | 72,215 | `businessname`, `businesstradename`, `businesstype`, `businesssubtype` |
| `dim_location` | Dimension | `location_key` | 25 | `localarea` (nulls standardized to `Unknown`) |
| `dim_status` | Dimension | `status_key` | 5 | `status`, `status_group` (`Active`, `Cancelled or Expired`, `Pending`) |
| `dim_date` | Role-Playing Dim | `date_key` | 1,134 | `full_date`, `year`, `quarter`, `month`, `month_name` (joined via `issued_date_key` & `expired_date_key`) |

## Key Design Decisions & Assumptions

1. **Primary Key (`licencersn`) vs. Lifecycle Key (`licencenumber`):**
   `licencersn` uniquely identifies every licence record and revision in the dataset, making it the natural primary key for the fact table. `licencenumber` can repeat across revisions and is retained as a **Degenerate Dimension** alongside `licencerevisionnumber` and `folderyear` to support licence lifecycle tracking without unnecessary joins.

2. **Deterministic Surrogate Keys:**
   Because the source dataset does not provide a unified company ID, `dim_business` is built from unique combinations of business attributes. All dimensions are explicitly sorted before assigning integer surrogate keys so reruns produce consistent keys.

3. **Silver vs. Gold Scope (Use-Case Driven):**
   Detailed street-level address columns (`unit`, `house`, `street`, `postalcode`) and coordinates (`latitude`, `longitude`) are cleaned and preserved in the Silver layer as the Single Source of Truth. They are intentionally excluded from the current Gold Star Schema to keep `dim_location` compact (25 rows) for local-area reporting; they can easily be promoted to a street-level `dim_address` if geospatial mapping is needed later.

4. **2025 Licence Year Assumption (`folderyear = 25`):**
   To analyze 2025 business licences, the SQL query filters on `f.folderyear = 25` rather than `YEAR(issueddate) = 2025`. In Vancouver's licensing system, `folderyear` represents the official licence year—annual renewals for 2025 are frequently issued in late 2024, and `Cancelled` or `Pending` records often have a null `issueddate`. Filtering on `folderyear` ensures all 2025 licences (active, cancelled, and pending) are accurately captured.

## Analytical Results (2025 Business Licences)

The Gold Parquet tables are loaded into an in-memory SQLite database to validate the Star Schema and aggregate 2025 business licences by local area.

![2025 Licences by Local Area](images/2025_licences_by_local_area.png)

> *Note: The chart and highlights focus on Active and Inactive (Cancelled or Expired) licences, excluding Pending applications.*

### Key Highlights

- **Downtown** leads with **12,594 active licences (84.9%)** and **2,238 inactive (15.1%)**, nearly 3x the volume of the second-largest neighbourhood, **Fairview** (4,169 active / 648 inactive), followed by **Kitsilano** (3,557 active / 492 inactive) and **Mount Pleasant** (3,391 active / 525 inactive).
- **Out of Town** ranks 5th in active licences (**3,334 active / 444 inactive**), representing businesses headquartered outside Vancouver that hold licences to operate within city limits.
- **UBC** records only **10 active (76.9%)** and **3 inactive (23.1%)** licences because the university campus lies outside City of Vancouver municipal jurisdiction (Electoral Area A).

## How to Run

1. **Install dependencies:**

   ```bash
   pip install -r requirements.txt
   ```

2. **Execute the notebooks in order:**
   1. `01_bronze_ingestion.ipynb`
   2. `02_silver_transformation.ipynb`
   3. `03_gold_modeling.ipynb`

All output directories (`bronze/`, `silver/`, `gold/`, `images/`) are created automatically at runtime.
