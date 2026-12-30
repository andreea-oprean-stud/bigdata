# Technical Report
## Big Data Platform for Satellite Pass Prediction Using NORAD Catalog Data and REST APIs

**Course:** Big Data
**Institution:** Babeș-Bolyai University (UBB)
**Team Members:** _<Member 1>, <Member 2>, <Member 3>, <Member 4>_

---

## Abstract

> _150–250 words. Summarize the problem, the approach (REST ingestion, SGP4 propagation, Apache Spark, partitioned Parquet, Streamlit), the main quantitative results (prediction accuracy, compression ratio, throughput) and the conclusion._

---

## Table of Contents

1. [Introduction](#1-introduction)
2. [Background and Related Work](#2-background-and-related-work)
3. [Requirements and System Design](#3-requirements-and-system-design)
4. [Implementation](#4-implementation)
5. [Experimental Setup and Evaluation](#5-experimental-setup-and-evaluation)
6. [Discussion](#6-discussion)
7. [Conclusion and Future Work](#7-conclusion-and-future-work)
8. [References](#references)
9. [Appendices](#appendices)

_List of Figures and List of Tables: add after the content is finalized._

---

## 1. Introduction

The International Space Station (ISS) completes [about 16 orbits each day](https://www.nasa.gov/spot-the-station/), but only some bring it above the horizon in Bucharest. The platform uses public orbital data to predict these **satellite passes** for a chosen location and to study the distribution of objects in Earth orbit.

### 1.1 Context and Motivation

A ground station needs pass times and antenna directions. Visual observers also need lighting information: the ISS can enter Earth's shadow and fade from view while radio contact remains possible.

On 17 November 2026, the [European Space Agency (ESA)](https://sdup.esoc.esa.int/discosweb/statistics/) reported about 47,620 regularly tracked objects. Studying this population requires more than pass schedules. To compare debris counts across altitude bands, for example, analysts need historical positions linked to timestamps and catalog identifiers.

### 1.2 Problem Statement and Research Question

Sampling every 15 minutes can miss a pass that starts at 18:02 and ends at 18:09. Sampling every minute produces 15 times as many records. The table shows estimated daily volumes, not benchmark results.

| Objects tracked | One sample every 15 minutes | One sample every minute |
| ---: | ---: | ---: |
| 200 | 19,200 | 288,000 |
| 1,000 | 96,000 | 1,440,000 |
| 10,000 | 960,000 | 14,400,000 |

> **How can a scalable big data pipeline use satellite orbital data to predict passes over a selected location while efficiently processing large volumes of historical records?**

The platform calculates passes on demand and stores historical positions relative to Earth. Switching from Bucharest to Cluj-Napoca changes the pass schedule without requiring a new historical dataset.

### 1.3 Objectives and Expected Outcomes

1. **Predict passes and visibility.** Report Acquisition of Signal (AOS), peak elevation time (reported as Time of Closest Approach, TCA), Loss of Signal (LOS) and duration. Mark potentially visible segments on a sky chart.
2. **Explore the Satellite Catalog (SATCAT).** Link records by NORAD number and filter objects by type, orbit regime and owner in Streamlit.
3. **Analyze orbital histories.** Query partitioned Parquet files with Apache Spark and support benchmarks with at least one million synthetic records.
4. **Check predictions.** Compare coordinates and pass times with Skyfield and, when available, positions and viewing angles with N2YO.
5. **Measure performance.** Track ingestion throughput and query latency. Compare file sizes and write times for uncompressed CSV and Parquet with Snappy or Gzip compression.

### 1.4 Scope and Limitations

Predictions exclude local obstructions, weather, apparent brightness and radio link quality. Cached orbital elements support offline use, but a maneuver can make older elements unreliable.

Historical positions are model estimates, not telemetry. Repeated samples of one object count as separate records. Synthetic benchmarks measure processing costs on a single Spark host, not prediction accuracy or multi-node scaling.

### 1.5 Report Outline

Section 2 reviews the background and related work. Sections 3 and 4 describe the design and implementation. Sections 5 to 7 cover evaluation, discussion and future work.

---

## 2. Background and Related Work

### 2.1 Orbital Mechanics Fundamentals

Orbit altitude and shape influence how a satellite moves across an observer's sky. The platform uses four broad regimes for catalog filtering and historical analysis.

| Regime | Orbital characteristics | Implication for observation |
| :--- | :--- | :--- |
| Low Earth orbit (LEO) | Typically below 2,000 km, including the ISS. | A satellite can cross the sky in minutes, so timing matters for short passes. |
| Medium Earth orbit (MEO) | Between LEO and the geosynchronous region, including many navigation satellites. | A satellite generally remains above the horizon longer than a LEO satellite. |
| Geostationary orbit (GEO) | An equatorial, circular, prograde orbit about 35,786 km above Earth with a period of one sidereal day. | The satellite appears fixed in the sky and may remain above the horizon throughout the prediction window. |
| High or highly elliptical orbit (HEO) | The project groups very high orbits and orbits with a large difference between apogee (highest point) and perigee (lowest point). | A satellite in an elliptical orbit moves slowest near apogee, which can extend coverage over a region. |

These labels are analytical categories. For example, the platform uses an altitude band to identify GEO candidates; altitude alone cannot establish that a satellite is stationary relative to the ground.

A [Two-Line Element set (TLE)](https://celestrak.org/NORAD/documentation/tle-fmt.php) describes an orbit at a reference time called the **epoch**. The first line contains the catalog number, epoch and drag term. The second describes the orbit's shape, orientation, satellite phase and mean motion. Both lines end with a checksum.

The same satellite position serves two purposes. For a **map**, the engine rotates the position from the True Equator, Mean Equinox (TEME) frame into the Earth-Centered, Earth-Fixed (ECEF) frame using Greenwich Mean Sidereal Time (GMST). It then computes geodetic latitude, longitude and altitude on the World Geodetic System 1984 (WGS84) ellipsoid. For a **sky chart**, it subtracts the observer's ECEF position and expresses the difference in the local East-North-Up (ENU) frame. This gives azimuth (compass direction), elevation (angle above the horizon) and slant range (straight-line distance).

### 2.2 SGP4 Propagation Model

**Simplified General Perturbations 4 (SGP4)** predicts position and velocity at a requested time. TLEs contain mean orbital elements fitted for this model. Treating them as an unperturbed Keplerian orbit would discard part of the model used to produce them. [Vallado et al. (2006)](https://celestrak.org/publications/AIAA/2006-6753/) document the propagation algorithm and provide reference implementations and test cases.

SGP4 accounts for Earth's non-spherical gravity through the J2, J3 and J4 terms and approximates atmospheric drag using the TLE's B* term. Its deep-space branch also models perturbations from the Moon and Sun. Prediction uncertainty generally grows with distance from the epoch, particularly after a maneuver or a change in atmospheric drag.

For a complete pass, the application finds the rising and setting crossings of **0° elevation** and the highest point between them. The default **10° threshold** filters passes by their peak elevation; it does not move the start and end times to 10°. A pass qualifies as potentially visual if, at any sampled instant above the horizon, the satellite is sunlit and the Sun is at least 6° below the observer's horizon.

### 2.3 Big Data Technologies

Apache Spark distributes work across partitions. [Zaharia et al. (2012)](https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia) introduced the **Resilient Distributed Dataset (RDD)**, a fault-tolerant collection of records that Spark can process in parallel. The platform uses PySpark DataFrames and [Spark SQL](https://spark.apache.org/docs/latest/sql-programming-guide.html) instead of manipulating RDDs directly. Named, typed columns allow Spark to plan filters and aggregations such as counting debris samples in each 50 km altitude band.

[Apache Parquet](https://parquet.apache.org/docs/overview/) stores values by column. Consider a query for the mean altitude of LEO debris. The directory layout lets Spark skip other `orbit_regime` and `object_type` partitions. Within the selected files, Spark can read `altitude_km` without loading names, timestamps or velocities. These two optimizations are known as **partition pruning** and **column pruning**.

The storage benchmark writes the same records as uncompressed comma-separated values (CSV) and as Parquet with Snappy or Gzip compression. Snappy prioritizes speed, while Gzip typically trades more processing time for smaller files. Measuring both file size and write time makes that trade-off observable for this dataset.

### 2.4 Data Sources

The NORAD catalog number connects three complementary sources. For example, identifier `25544` links the ISS catalog entry to its orbital elements and to predictions requested from N2YO.

| Source | Data used by the platform | Access and update constraints |
| :--- | :--- | :--- |
| [CelesTrak General Perturbations (GP)](https://celestrak.org/NORAD/documentation/gp-data-formats.php) | TLE text for a single object or a group of satellites. | Public access without an API key. The feed updates every two hours. The legacy TLE format cannot represent CelesTrak's six-digit catalog numbers. |
| [CelesTrak SATCAT](https://celestrak.org/satcat/satcat-format.php) | CSV metadata including object type, owner, launch date, apogee and perigee. | Public catalog updated once or twice per day. An entry can remain in the catalog after the object has left orbit. |
| [N2YO REST API](https://www.n2yo.com/api/) | JSON predictions of positions, visual passes and radio passes. | Requires an API key. The published hourly limits are 1,000 position requests and 100 requests for each pass endpoint. |

[CelesTrak's usage policy](https://celestrak.org/usage-policy.php) asks clients to download data only once per update. The application normally reuses CelesTrak files for 24 hours after their last modification. The orbital engine checks freshness separately by comparing the TLE epoch with the prediction time. A newly downloaded file can therefore contain old elements.

N2YO is optional: the platform computes passes locally. When live reference positions are unavailable, the comparator adds random perturbations to local predictions to exercise the reporting workflow. Errors against this simulated baseline do not establish real-world accuracy.

### 2.5 Existing Tools and Alternatives

[Heavens-Above](https://www.heavens-above.com/) provides location-specific pass schedules and sky charts. N2YO exposes similar predictions through a programmable interface. This project combines local pass computation with a queryable history, so a user can examine a single ISS pass and then investigate how altitude or illumination varies across many objects.

[Skyfield](https://rhodesmill.org/skyfield/earth-satellites.html) provides a useful comparison for coordinate transformations and pass timing. The tests give both implementations the same TLE, observer and time window. Because both use SGP4, agreement checks how the software converts positions and finds events, not whether the input orbit matches the satellite's actual trajectory.

For smaller tables, pandas is sufficient and remains useful for catalog cleaning and dashboard output. [Dask DataFrame](https://docs.dask.org/en/stable/dataframe.html) offers parallel processing with a pandas-style interface. Spark was selected for its integrated SQL engine and [Parquet partition discovery](https://spark.apache.org/docs/latest/sql-data-sources-parquet.html). [MongoDB time series collections](https://www.mongodb.com/docs/manual/core/timeseries-collections/) would suit a service receiving individual measurements continuously. The present workload writes batches and aggregates selected columns, so partitioned files meet its needs without a separate database service.

---

## 3. Requirements and System Design

### 3.1 Functional and Non-Functional Requirements
The platform is divided into five essential functional areas:

| Area | Functional requirements |
| :--- | :--- |
| Data ingestion | Retrieve TLE and SATCAT data from CelesTrak and positions/pass data from N2YO. Cache responses for 24 hours and support offline sample data. |
| Data quality | Validate TLE structure, NORAD identifiers, checksums, orbital periods, missing values and duplicate catalog identifiers. |
| Orbital computation | Propagate TLE data using SGP4 and transform TEME positions into geodetic and observer-centred coordinates. |
| Pass prediction | Calculate AOS, TCA, LOS, azimuth, elevation, duration, range and visual/radio pass classification. |
| Big data analytics | Generate and store millions of synthetic or real observations in partitioned Parquet storage and execute Spark SQL analyses. |
| Presentation | Provide real-time tracking, orbital maps, pass tables, sky-radar charts, catalog filtering and benchmark views. |
| Validation | Compare local SGP4 values with live N2YO positions or the independent Skyfield implementation. |

The principal non-functional requirements are:

- **Scalability:** Generate at least 1,000,000 historical records while processing data in configurable chunks.
- **Usability:** Supply a Streamlit interface and CLI commands requiring no manual invocation of internal Spark or SGP4 classes.
- **Resilience:** Continue operating when REST services or API keys are unavailable through cache and fallback mechanisms.
- **Performance:** Prefer vectorized generation and Arrow-based Spark interchange to reduce Python/Spark overhead.
- **Portability:** Support Windows and other environments, including automatic selection of a Java 17+ installation for recent Spark versions.
- **Data integrity:** Preserve a canonical schema and reject malformed TLE pairs and invalid SATCAT identifiers.
- **Accuracy:** Target less than 0.1° latitude/longitude MAE and less than 2 km altitude error against available reference data.
- **Responsiveness:** Refresh live dashboard metrics independently from the heavier orbital maps and analytical views.


### 3.2 Architecture Overview
The system follows a modular, multi-tier architecture:

1. **Ingestion tier:** CelesTrak supplies GP/TLE and SATCAT data, while N2YO supplies optional real-time position and pass information.
2. **Quality and caching tier:** Raw responses are stored in `data/raw/` and validated before use.
3. **Orbital engine:** SGP4 propagates the TLE state vectors. The resulting TEME coordinates are converted to ECEF, geodetic and ENU coordinates.
4. **Pass prediction layer:** Elevation samples are used to detect horizon crossings. SciPy root finding refines AOS and LOS, while bounded minimization determines TCA.
5. **Big data tier:** Apache Spark generates and ingests synthetic or real orbital histories. Records are written to partitioned Parquet storage.
6. **Analytics tier:** Spark SQL performs distribution, debris-density, fleet and velocity analyses.
7. **Presentation tier:** Streamlit displays interactive data tables and Plotly, Folium and polar sky visualizations.
8. **Validation tier:** Residual calculations compare local predictions with N2YO or Skyfield reference values.

The implementation is described by [app.py](D:/BIG%20DATA/bigdata/app.py), [SGP4 engine](D:/BIG%20DATA/bigdata/src/orbital_engine/sgp4_engine.py), [Spark pipeline](D:/BIG%20DATA/bigdata/src/big_data_pipeline/) and [validation module](D:/BIG%20DATA/bigdata/src/validation/comparator.py).

### 3.3 Component Design

| Component | Responsibility |
| :--- | :--- |
| `CelesTrakClient` | Retrieves TLE and SATCAT data, manages 24-hour caches and falls back to bundled sample data. |
| `N2YOClient` | Provides live positions and pass endpoints, enforces a minimum call interval and operates in offline mode without a key. |
| `DataQualityValidator` | Checks TLE lengths, line prefixes, NORAD identifier consistency, checksums and SATCAT data quality. |
| `SGP4Engine` | Propagates TLE state vectors, calculates geodetic and topocentric coordinates and assesses TLE freshness. |
| `PassPredictor` | Searches for horizon passes and refines AOS, TCA and LOS with numerical methods. |
| `SolarCalculator` | Determines solar sub-point, observer solar elevation, satellite eclipse status and visual-pass suitability. |
| `OrbitRegimeClassifier` | Standardizes objects as LEO, MEO, GEO, HEO or UNKNOWN using apogee, perigee or altitude. |
| `HistoricalOrbitalGenerator` | Creates vectorized synthetic records or propagates real CelesTrak constellations into the lake. |
| `ParquetLakeManager` | Writes, reads, partitions and inspects the Parquet lake. It includes a PyArrow fallback for Windows Hadoop limitations. |
| `SparkOrbitalAnalytics` | Executes Spark SQL aggregations and compares full-lake scans with partition-pruned queries. |
| `ScalabilityBenchmark` | Measures CSV/Parquet storage efficiency and processing throughput at different record counts. |
| `OrbitalValidator` | Calculates MAE and RMSE residuals against N2YO or generated reference values. |

### 3.4 Data Models and Schema Design
The canonical Parquet schema is defined in `ORBITAL_RECORD_SCHEMA` and contains identity, object classification, timestamp, orbital position, velocity, coverage and solar-light fields.

| Field | Type | Purpose |
| :--- | :--- | :--- |
| `record_id` | String | Unique record identifier |
| `norad_id` | Integer | NORAD catalog identifier |
| `object_name` | String | Satellite or object name |
| `object_type` | String | PAYLOAD, DEBRIS or ROCKET BODY |
| `orbit_regime` | String | LEO, MEO, GEO or HEO |
| `owner` | String | Operator or nation |
| `timestamp` | Timestamp | Observation time in UTC |
| `epoch_year` | Integer | Year of the observation |
| `latitude`, `longitude` | Double | Sub-satellite position |
| `altitude_km` | Double | Ellipsoidal altitude |
| `velocity_km_s` | Double | Orbital velocity magnitude |
| `footprint_radius_km` | Double | Approximate visible surface coverage radius |
| `is_sunlit` | Boolean | Satellite eclipse/illumination state |
| `solar_elevation_subpoint` | Double | Solar elevation at the sub-satellite position |

SATCAT records are cleaned into snake-case fields, including `norad_id`, `object_name`, `object_type`, `owner`, `launch_date`, `period_min`, `inclination_deg`, `apogee_km` and `perigee_km`. The lake is physically partitioned by `orbit_regime` and `object_type`, allowing Spark to prune irrelevant directories during aggregation.

### 3.5 Technology Selection and Justification

| Technology | Rationale |
| :--- | :--- |
| Python | Single ecosystem for REST ingestion, scientific computation, Spark orchestration and dashboard development. |
| Apache Spark/PySpark | Supports large-scale DataFrames, partition pruning and Spark SQL. The application uses `local[*]` for single-host parallelism. |
| Apache Parquet | Provides schema enforcement, column pruning and much higher storage efficiency than CSV. |
| SGP4 | The standard propagation model for NORAD TLE elements and significantly faster than numerical orbit integration. |
| NumPy/SciPy | Supports vectorized sample generation and precise root finding for pass event timing. |
| CelesTrak/N2YO REST APIs | Provide complementary catalog, TLE and real-time tracking data. |
| Streamlit | Keeps the interface closely integrated with Python classes and Spark results. |
| Plotly/Folium | Provide a 3D globe, ground-track map and interactive pass charts. |
| Skyfield | Used independently in unit tests to verify coordinate and pass-event calculations. |

Spark was selected instead of Pandas for the lake and analytical components because DataFrames scale beyond the memory of one NumPy/Pandas object and provide partition-aware SQL. Pandas remains appropriate for the small intermediate datasets exchanged with Spark and for dashboard rendering.
---

## 4. Implementation

### 4.1 Data Ingestion and Quality (`src/data_ingestion/`)

The CelesTrak client implements a cache-first retrieval strategy. It first checks a timestamped file, fetches live GP/TLE or SATCAT data when expired and finally uses stale cache or bundled sample data. N2YO endpoints are used only when a valid API key is configured; otherwise the application remains in SGP4 offline mode.

TLE validation requires:

- 69-character line lengths
- `"1 "` and `"2 "` line prefixes
- Matching NORAD identifiers
- Correct modulo-10 checksums
- Valid structure accepted by `sgp4.Satrec`

SATCAT values are renamed and normalized, null primary identifiers are removed and duplicate NORAD entries are eliminated. Orbit regimes are assigned through a shared classification implementation so that SATCAT cleaning, synthetic ingestion and SGP4 engine output use identical rules.

The REST fallback hierarchy is:

1. Valid 24-hour cache
2. Live REST response
3. Bundled sample TLE/SATCAT data
4. Stale cache

This prevents API outages or missing credentials from stopping pass prediction.

### 4.2 Orbital Calculation Engine (`src/orbital_engine/`)

`SGP4Engine` creates a `Satrec` object from a two-line element pair and propagates it at requested UTC timestamps.

For each timestamp, the engine:

1. Computes the TEME position and velocity.
2. Rotates TEME coordinates to ECEF using GMST.
3. Converts ECEF coordinates to geodetic latitude, longitude and altitude using Bowring's method.
4. Computes the observer ECEF position.
5. Transforms the satellite-observer vector into East, North and Up components.
6. Returns azimuth, elevation and slant range.

Pass prediction samples elevation at one-minute coarse intervals by default. An elevation of at least `0°` defines the geometric above-horizon state. SciPy's Brent method refines horizon crossings to approximately 0.1 seconds, and bounded scalar minimization determines the maximum elevation.

For geostationary-like objects that never descend below the horizon, the pass predictor reports a window-clipped pass with truncated AOS and LOS fields.

The solar module calculates:

- Solar sub-point and declination
- Solar elevation at the observer
- Civil, nautical and astronomical twilight state
- Umbra eclipse status
- Naked-eye visual-pass eligibility


### 4.3 Big Data Pipeline (`src/big_data_pipeline/`)

The Spark session is configured as a local cluster using `local[*]`. It sets:

- 2 GB driver memory
- Four shuffle partitions
- Four-way default parallelism
- Arrow-enabled PySpark conversion
- Disabled Spark UI
- A fixed local bind address

The historical generator supports both synthetic and real datasets.

Synthetic records are vectorized with NumPy using:

- 70% LEO, 15% MEO, 12% GEO and 3% HEO distributions
- 55% payload, 35% debris and 10% rocket-body distributions
- Realistic altitude ranges
- Velocity calculated from $v=\sqrt{GM/(R+h)}$
- A 30-day randomized timestamp window
- Randomized solar status and ownership

Real datasets obtain a CelesTrak constellation, join each satellite with SATCAT metadata and propagate every object across the requested history using SGP4.

Generated records are streamed into Spark in chunks rather than constructed as one large in-memory DataFrame. The resulting lake uses Hive-style partition directories:

```text
orbit_regime=<regime>/object_type=<type>/part-....parquet
```

The implementation has a PyArrow fallback for Windows environments where the Spark Hadoop filesystem is unavailable. This fallback converts a DataFrame to pandas, writes a partitioned PyArrow dataset and reads it back into Spark using the canonical schema.

The analytical component provides:

- Regime/object-type distribution
- Debris density in 50 km altitude shells
- Fleet ownership aggregation
- Altitude/velocity sampling
- Solar illumination ratio
- Custom SQL execution
- Partition-pruning latency comparison

The benchmark module writes results to `data/benchmarks/` and measures CSV, Snappy and Gzip storage footprints plus Spark ingestion and SQL latency.

### 4.4 Dashboard and Integration (`app.py`, `src/utils/`, `run_cli.py`)
The Streamlit application is organized into five tabs:

1. **Real-Time Tracking:** Live telemetry, 3D Plotly orbit, 2D Folium ground track and coverage footprint.
2. **Pass Predictor:** Pass summary table, AOS/TCA/LOS details, polar sky radar and elevation profile.
3. **SATCAT Explorer:** Catalog filtering by object type, orbit regime and owner.
4. **Spark Data Lake:** Lake population controls, synthetic/real ingestion, Spark metrics and distributed analytics.
5. **Validation:** Local SGP4 residual measurements and live or offline reference comparison.

The sidebar permits a preset or custom ground station and selection of a popular satellite or arbitrary NORAD identifier. The N2YO key and current Spark lake state are also displayed.

The dashboard updates the live metrics every two seconds using a Streamlit fragment while keeping the heavier maps isolated. Spark analytical queries are cached for five minutes and refreshed when the lake file signature changes.

The CLI exposes equivalent operations:

- `--predict`
- `--generate`
- `--ingest-real`
- `--benchmark`
- `--stats`

### 4.5 Validation Module (`src/validation/`)

The comparator first obtains a valid TLE and propagates local coordinates for the requested sample period. If an N2YO key is available and the endpoint returns position samples, it computes residuals directly against those values.

The validation metrics include latitude MAE/RMSE, longitude MAE/RMSE, altitude MAE/RMSE, elevation MAE/RMSE and azimuth MAE/RMSE. Longitude and azimuth differences are wrapped across the 180° and 360° seams.

When no live reference is available, the validator uses a perturbed SGP4 reference model for offline testing. This fallback is explicitly identified as a synthetic baseline and is not used as evidence for real-world N2YO accuracy.

Orbital unit tests also compare the implementation against Skyfield at 24 hourly sample positions and against Skyfield-derived pass events. The pass tests require sub-second or few-second agreement depending on the measured event.

### 4.6 Development Environment and Deployment

The primary dependencies are:

- PySpark 3.5 or newer
- Streamlit 1.30 or newer
- `sgp4`, Skyfield and SciPy
- Pandas, PyArrow and NumPy
- Requests and `python-dotenv`
- Plotly, Folium and `streamlit-folium`

The application requires:

- Python 3.10 or newer
- Java 17 or newer for recent PySpark releases
- Local disk storage for cached data and the Parquet lake
- Optional N2YO API credentials

Local deployment is:

```bash
pip install -r requirements.txt
streamlit run app.py
```

The dashboard is available at `http://localhost:8501`. Alternative terminal operations are available through [run_cli.py](D:/BIG%20DATA/bigdata/run_cli.py), for example:

```bash
python run_cli.py --predict --satellite 25544 --observer "Bucharest, Romania" --days 3
python run_cli.py --generate 100000
python run_cli.py --benchmark
python run_cli.py --stats
```

---

## 5. Experimental Setup and Evaluation

This section reports the checked-in benchmark snapshots in `data/benchmarks/` and the automated test run performed for this report. The benchmarks use synthetic data and a single local Spark process; they do not establish multi-node scaling or real-world orbit prediction accuracy.

### 5.1 Experimental Environment

The tests were run on Windows 11 with Python 3.15.2, PySpark 4.3.0, Java 27.0.1.1, 12 logical CPU cores and approximately 16 GB of RAM. The benchmark JSON files do not record their run date, host, or software versions, so this environment describes the test run and cannot be confirmed as the original benchmark environment. Spark is configured with `local[*]`, a 2 GB driver-memory setting and four shuffle partitions.

### 5.2 Datasets

The scaling snapshot contains synthetic datasets of 20,000, 50,000, 100,000 and 250,000 records. The storage snapshot compares 50,000 generated records. Synthetic generation assigns records using configured weights of 70% LEO, 15% MEO, 12% GEO and 3% HEO, and 55% payload, 35% debris and 10% rocket body; these are generation parameters, not observed real-catalog proportions. Real CelesTrak TLE/SATCAT ingestion is implemented, but the benchmark snapshots do not measure it.

### 5.3 Evaluation Methodology

The scaling benchmark reports total pipeline throughput as record count divided by generation time plus DataFrame creation and Parquet write time. It also records Spark aggregation and debris-filter query latency. The storage benchmark compares CSV with regime/type-partitioned Parquet using Snappy and Gzip, recording file size and write time. The orbital tests compare coordinates and pass events with Skyfield; the validation comparator reports MAE/RMSE against N2YO when available and otherwise uses a perturbed local SGP4 baseline. The project targets latitude/longitude MAE below 0.1° and altitude MAE below 2 km. The comparator's `validation_passed` flag checks latitude and altitude, but not longitude. Offline-baseline residuals are not evidence of real-world prediction accuracy.

### 5.4 Pass Prediction Accuracy Results

No N2YO residual report or measured error-versus-TLE-age series is saved with the benchmark artifacts, so numerical real-world accuracy results cannot be reported. The offline validation fallback perturbs local predictions and is intended to exercise the comparison workflow, not to establish accuracy. The automated orbital tests independently compare the same ISS TLE against Skyfield at eight times across a day and compare pass events; the tests require coordinate agreement within their specified tolerances and AOS/TCA/LOS timing within two seconds.

| Metric | Criterion | Archived measurement |
| :--- | :--- | :--- |
| Latitude MAE | < 0.1° | Not archived |
| Longitude MAE | < 0.1° | Not archived |
| Altitude MAE | < 2 km | Not archived |

### 5.5 Storage Efficiency Results

The saved 50,000-record comparison shows materially smaller Parquet files than CSV. Snappy writes fastest among the Parquet options in this run; Gzip provides the smallest output.

| Format | Size (MB) | Compression ratio vs. CSV | Write time (s) |
| :--- | ---: | ---: | ---: |
| Raw CSV | 7.68 | 1.00× | 2.13 |
| Parquet (Snappy) | 5.00 | 1.54× | 0.93 |
| Parquet (Gzip) | 3.68 | 2.09× | 1.24 |

Snappy reduces the CSV footprint by 35.0%; Gzip reduces it by approximately 52.1%. These are results for this generated dataset and partition layout, not universal compression guarantees.

### 5.6 Scalability and Throughput Results

Throughput remains near 5.5 thousand records/s across the measured range, with no evidence here of multi-node scaling. The recorded times include synthetic record generation and DataFrame creation/Parquet ingestion, but exclude the separately timed SQL queries.

| Records | Pipeline time (s) | Throughput (records/s) |
| :--- | :--- | :--- |
| 20,000 | 3.740 | 5,347 |
| 50,000 | 8.930 | 5,599 |
| 100,000 | 18.110 | 5,521 |
| 250,000 | 45.292 | 5,519 |

Across these same points, the regime aggregation query took 0.50–1.23 s and the debris altitude-bin query took 0.50–1.16 s. The checked-in run reaches 250,000 records; it does not substantiate the earlier 1-million-record benchmark target.

### 5.7 Analytical Query Results

The analytics module implements regime/object-type counts and mean altitude/velocity, debris counts in configurable altitude bins (50 km by default), owner totals, velocity-versus-altitude sampling and sunlit ratios by regime. The scaling snapshot records execution times for a regime aggregation and a debris altitude-bin query, but does not retain their result rows. Therefore, it supports latency reporting but not a defensible numerical claim about debris-density peaks, fleet rankings or observed real-catalog distributions.

### 5.8 Software Testing

All 30 tests discovered under `tests/` passed in 46.4 seconds in an isolated temporary data directory. Coverage includes TLE checksum and SATCAT cleaning, SGP4/geodetic/topocentric calculations, Skyfield coordinate and pass comparisons, pass-segmentation and TLE-freshness edge cases, Spark Parquet persistence and analytics, real-constellation ingestion, and validation residual handling. This is a single-machine test result, not a production-load test.

---

## 6. Discussion

### 6.1 Interpretation of Results

The implementation demonstrates a complete local workflow: orbital elements can be propagated into location-specific pass predictions, while historical records can be queried with Spark and stored in partitioned Parquet. The measured storage results favor Parquet over CSV for this sample, and throughput is stable across the tested 20,000–250,000 record range. These results support the feasibility of the proposed workflow at the tested scale, but do not prove million-record performance, multi-node scalability, or real-world pass accuracy.

### 6.2 Design Trade-offs and Lessons Learned

Partitioned Parquet and Spark SQL suit repeated grouped and filtered queries, while the CSV baseline remains useful for transparent comparison. Snappy is the faster write choice in the saved storage run (0.93 s versus 1.24 s for Gzip); Gzip saves a further 1.32 MB at the cost of additional write time. The local `local[*]` Spark configuration avoids cluster setup and uses available local parallelism, but results remain bounded by one host. Chunked writes are used by normal dataset generation to limit batch size; the scaling benchmark itself builds each measured scale point as one generated chunk and one Pandas DataFrame, so it does not measure the chunked path at every scale. Separating the two performance claims is important when interpreting its throughput.

### 6.3 Risks Encountered and Mitigations

| Risk | Impact | Mitigation Applied |
| :--- | :--- | :--- |
| API rate limits / outages | Live catalog updates or N2YO comparisons may be unavailable; cached TLEs may be stale. | CelesTrak file cache with a 24-hour TTL, bundled sample fallback, and N2YO as an optional reference. |
| UI rendering bottlenecks | Large result sets can increase query and chart rendering latency. | Use Spark-side aggregation and bounded/sampled outputs where implemented; the dashboard remains a local application. |
| Spark memory overhead | Large single-host DataFrames can exhaust driver or JVM memory. | Normal synthetic generation writes configurable chunks; Arrow is enabled and shuffle partitions are configured. The saved benchmark does not include memory measurements. |
| TLE aging | Propagation error can grow as elements age, especially for LEO objects. | The engine reports orbit-dependent TLE freshness and the comparator can compare against N2YO when available; no error-versus-age experiment is archived. |
| JVM/Python compatibility | A mismatched Java runtime or Spark worker interpreter can prevent startup. | Spark binds driver and worker Python to the active interpreter; on Windows the manager searches for Java 17+ when needed. The tests passed on the environment listed in Section 5.1. |

### 6.4 Limitations

Most performance evidence here comes from synthetic data whose distributions are imposed by the generator rather than sampled from the full NORAD catalog. Spark runs in local mode, the largest archived scale point is 250,000 records, and the benchmark snapshots omit hardware/runtime provenance. The stored results contain no analytical result rows or real N2YO residuals. Pass predictions depend on TLE epoch and quality, and the system does not model local obstructions, weather, apparent brightness or radio-link quality. External data freshness is limited by service availability and cache age.

---

## 7. Conclusion and Future Work

_Closes the report by answering the research question and pointing to next steps._

### 7.1 Summary of Contributions
_Recap of what was built and achieved._

### 7.2 Future Work
_Multi-node Spark cluster, streaming ingestion (Kafka/Structured Streaming), conjunction/collision analysis, ML-based TLE error correction, cloud deployment._

---

## References

_Academic and technical sources, e.g. Vallado et al., "Revisiting Spacetrack Report #3"; CelesTrak and N2YO API documentation; Apache Spark and Parquet documentation._

1. _<Reference 1>_
2. _<Reference 2>_

---

## Appendices

### Appendix A: Team Contributions and Work Packages
_Member responsibilities and project timeline._

### Appendix B: Full Data Schemas
_Complete Parquet record schema and SATCAT field definitions._

### Appendix C: Installation and Usage Guide
_Setup, CLI commands and dashboard launch._

### Appendix D: Mathematical Derivations
_Topocentric transforms, Bowring geodetic algorithm, eclipse model, footprint radius formula._

### Appendix E: Extended Benchmark Data
_Raw JSON outputs and additional charts._

### Appendix F: Source Code Structure
_Repository tree and module map._
