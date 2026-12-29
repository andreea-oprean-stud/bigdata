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

_Introduces the topic, motivates the work and states exactly what the project sets out to achieve._

### 1.1 Context and Motivation
_Why satellite tracking matters: the growing number of cataloged objects (45,000+) in LEO/MEO/GEO/HEO, space situational awareness, observation scheduling, ground station planning and debris collision avoidance._

### 1.2 Problem Statement and Research Question
_State the core question:_
> **How can a scalable big data pipeline use satellite orbital data to predict passes over a selected location while efficiently processing large volumes of historical records?**

### 1.3 Objectives and Expected Outcomes
_List the concrete deliverables: pass prediction (AOS/TCA/LOS), visual vs. radio pass classification, SATCAT metadata explorer, massive Spark ingestion, storage and scalability benchmarking._

### 1.4 Scope and Limitations
_What is in scope and what is explicitly excluded (e.g. synthetic historical data, single-node Spark, offline fallback mode)._

### 1.5 Report Outline
_A short roadmap of the remaining sections._

---

## 2. Background and Related Work

_Gives the reader the theory and context needed to follow the design and results, and positions the project against existing solutions._

### 2.1 Orbital Mechanics Fundamentals
_Orbit regimes (LEO, MEO, GEO, HEO), the TLE format, and the reference frames used (TEME, ECEF, geodetic, topocentric ENU)._

### 2.2 SGP4 Propagation Model
_What SGP4 models (J2–J4 oblateness, atmospheric drag, lunar-solar perturbations) and why it is the right fit for TLE data._

### 2.3 Big Data Technologies
_Apache Spark (RDD/DataFrame/Spark SQL), columnar storage with Parquet, partitioning, compression codecs (Snappy, Gzip)._

### 2.4 Data Sources
_CelesTrak GP/SATCAT and N2YO REST APIs: data formats, access limits, update frequency and reliability._

### 2.5 Existing Tools and Alternatives
_Comparison with existing trackers (e.g. Heavens-Above, N2YO) and alternative processing/storage options (Dask, Pandas, MongoDB)._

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

_Presents how the system was measured and what the measurements show. This is the evidence section that answers the research question._

### 5.1 Experimental Environment
_Hardware, OS, and Python/Spark/Java versions._

### 5.2 Datasets
_Live TLEs, SATCAT catalog and synthetic historical records: volumes and distribution across regimes and object types._

### 5.3 Evaluation Methodology
_Metrics and acceptance criteria: positional error (MAE/RMSE), records/sec, compression ratio, test coverage._

### 5.4 Pass Prediction Accuracy Results
_Residuals vs. N2YO and reference ephemeris; effect of TLE age on accuracy._

| Metric | Target | Measured |
| :--- | :--- | :--- |
| Latitude/Longitude MAE | < 0.1° | _TBD_ |
| Altitude error | < 2 km | _TBD_ |

### 5.5 Storage Efficiency Results
_Raw CSV vs. Snappy Parquet vs. Gzip Parquet (source: `data/benchmarks/storage_efficiency.json`)._

| Format | Relative Size | Compression Ratio |
| :--- | :--- | :--- |
| Raw CSV | ~100% | 1x |
| Parquet (Snappy) | ~18% | ~5.5x |
| Parquet (Gzip) | ~12% | ~8.3x |

### 5.6 Scalability and Throughput Results
_Records/sec across scale points (source: `data/benchmarks/scaling_benchmark.json`); charts and discussion of scaling behaviour._

| Records | Time (s) | Throughput (records/s) |
| :--- | :--- | :--- |
| _TBD_ | _TBD_ | _TBD_ |

### 5.7 Analytical Query Results
_Debris altitude density in 50 km shells, velocity–altitude Keplerian profile, constellation/ownership breakdown._

### 5.8 Software Testing
_Unit test suites (`test_data_quality`, `test_orbital_engine`, `test_spark_pipeline`, `test_validation`), what each covers and the results._

---

## 6. Discussion

_Interprets the results, reflects on the decisions made and is honest about weaknesses._

### 6.1 Interpretation of Results
_What the results say about the research question._

### 6.2 Design Trade-offs and Lessons Learned
_Engineering decisions, what worked and what did not._

### 6.3 Risks Encountered and Mitigations

| Risk | Impact | Mitigation Applied |
| :--- | :--- | :--- |
| API rate limits / outages | _TBD_ | Throttling, 24h cache, offline fallback |
| UI rendering bottlenecks | _TBD_ | Server-side aggregation, sampling |
| Spark memory overhead | _TBD_ | Chunked generation, Arrow, tuned shuffle partitions |
| TLE aging | _TBD_ | Age detection, validation comparator |
| JVM/Python compatibility | _TBD_ | Explicit env binding, startup checks |

### 6.4 Limitations
_Synthetic historical data, single-node Spark, SGP4 accuracy decay with TLE age, dependence on external APIs._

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
