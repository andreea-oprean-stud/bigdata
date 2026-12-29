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

_Defines what the system must do and presents the architecture and the reasoning behind the technology choices._

### 3.1 Functional and Non-Functional Requirements
_Required features, plus scalability, accuracy, resilience and usability targets._

### 3.2 Architecture Overview
_The multi-tier design (ingestion, orbital engine, big data/storage, validation, presentation) with the architecture diagram (`arhitectura.png`) and data flow description._

### 3.3 Component Design
_Main classes and responsibilities: `CelesTrakClient`, `N2YOClient`, `DataQualityValidator`, `SGP4Engine`, `PassPredictor`, `SolarCalculator`, `ParquetLakeManager`, `SparkOrbitalAnalytics`, `ScalabilityBenchmark`, `OrbitalValidator`._

### 3.4 Data Models and Schema Design
_Canonical Parquet orbital record schema (`ORBITAL_RECORD_SCHEMA`), SATCAT metadata model, partition keys (`orbit_regime`, `object_type`)._

### 3.5 Technology Selection and Justification
_Technology stack table and trade-off analysis: Spark vs. Dask/Pandas, Parquet vs. CSV/NoSQL, SGP4 vs. numerical integrators, Streamlit vs. Dash/React._

---

## 4. Implementation

_Describes how each part of the design was built, module by module, with the key algorithms and engineering decisions._

### 4.1 Data Ingestion and Quality (`src/data_ingestion/`)
_REST clients, rate limiting, TTL file cache, TLE checksum validation, SATCAT ETL, offline sample-data fallback._

### 4.2 Orbital Calculation Engine (`src/orbital_engine/`)
_SGP4 propagation, TEME→ECEF→geodetic→ENU transforms, pass detection (AOS/TCA/LOS), solar position, eclipse and twilight visibility logic, orbit regime classification._

### 4.3 Big Data Pipeline (`src/big_data_pipeline/`)
_Spark session management, historical record generator (chunking, Arrow optimization), dual-partitioned Parquet lake, Spark SQL analytics, benchmarking module._

### 4.4 Dashboard and Integration (`app.py`, `src/utils/`, `run_cli.py`)
_Streamlit tabs, 3D Plotly globe, Folium ground tracks, polar sky radar, CLI runner, and how the modules are wired together._

### 4.5 Validation Module (`src/validation/`)
_Comparator that checks local SGP4 output against N2YO and reference ephemeris using MAE/RMSE residuals._

### 4.6 Development Environment and Deployment
_Dependencies, Java/Python requirements, configuration (`config.py`, `.env`), setup and run instructions._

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
