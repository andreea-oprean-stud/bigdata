# Deployment and Execution Steps

These steps run the Streamlit dashboard and Apache Spark on one Windows machine using PowerShell.

## 1. Local deployment

Install Git, Python 3.10 or newer and JDK 17. Set `JAVA_HOME` to the JDK installation directory, not its `bin` folder, and add `%JAVA_HOME%\bin` to `Path`. Open a new PowerShell window and verify the tools:

```powershell
git --version
python --version
java -version
```

For a fresh checkout, clone the `dev-all` branch. If you already have the repository, skip this step and open its root directory, the folder containing [app.py](../app.py) and [requirements.txt](../requirements.txt).

```powershell
git clone --branch dev-all https://github.com/andreea-oprean-stud/bigdata.git
Set-Location .\bigdata
```

Run all remaining commands from the repository root, **not** from `docu`. Create the virtual environment and install dependencies once:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r .\requirements.txt
.\.venv\Scripts\python.exe -m pip check
```

## 2. Configure each PowerShell session

```powershell
.\.venv\Scripts\Activate.ps1
$env:PYTHONUTF8 = "1"
$env:DATA_DIR = Join-Path $env:LOCALAPPDATA "SatellitePassDemo"
```

UTF-8 prevents Windows console errors when the CLI prints symbols. `DATA_DIR` keeps demo files outside the repository. The application creates the directories automatically. If activation is blocked, use `.\.venv\Scripts\python.exe` instead of `python` in the commands below.

[config.py](../config.py) also reads an optional `.env` file in the repository root. The defaults are:

| Setting | Default | Purpose |
| :--- | :--- | :--- |
| `DATA_DIR` | `data` | Root for cached data, Parquet files and benchmarks. The session setting above overrides this. |
| `SPARK_MASTER` | `local[*]` | Run Spark on the available local cores. |
| `SPARK_DRIVER_MEMORY` | `2g` | Memory allocated to the Spark driver. |
| `N2YO_API_KEY` | Unset | Enable comparisons with the [N2YO API](https://www.n2yo.com/api/). |

CelesTrak supplies orbital elements without a key. If the service is unavailable, the application can use cached or bundled data. Check the element date before relying on a prediction. For live N2YO comparisons, set `N2YO_API_KEY` in `.env` before startup or enter it in the dashboard sidebar. Never commit credentials.

## 3. Start and verify the dashboard

```powershell
python -m streamlit run .\app.py --server.address localhost --server.port 8501
```

Open [http://localhost:8501](http://localhost:8501) manually. The project runs Streamlit in headless mode. Keep the terminal open while using the dashboard.

1. In **Mission Control**, select **Bucharest, Romania** and **ISS (ZARYA)** (NORAD `25544`).
2. In **Real-Time Tracking & 3D/2D Orbit**, check that the position and altitude appear.
3. Open **Pass Predictor & Sky Radar**, select three days and a minimum elevation of 10 degrees, then click **Calculate Upcoming Passes**. Times are in UTC. Select a pass to inspect its trajectory, or extend the window if none qualify.
4. Filter catalog entries in **NORAD SATCAT Explorer**. An empty **Spark Big Data Lake & Analytics** tab is normal on first use. After loading a dataset in [section 4](#4-run-the-command-line-interface), refresh the page to see the charts.
5. In **Validation & Reference Engine**, check the reference source. `SGP4 Reference Model` is a simulated comparison, not independent evidence of accuracy.

Stop the server with **Ctrl+C**. To use the CLI while the dashboard is open, repeat [section 2](#2-configure-each-powershell-session) in a second PowerShell window at the repository root.

## 4. Run the command-line interface

Use [run_cli.py](../run_cli.py) to list the options and predict ISS passes without starting Streamlit:

```powershell
python .\run_cli.py --help
python .\run_cli.py --predict --satellite 25544 --observer "Bucharest, Romania" --days 3 --min-elevation 10
```

**Both `--generate` and `--ingest-real` replace the current Parquet dataset.** The dashboard's population buttons do the same. Check `DATA_DIR` before writing and choose one of the following examples.

**Synthetic demo:** generate 10,000 records, then confirm that `Total Records` is `10,000` and the file count is nonzero.

```powershell
python .\run_cli.py --generate 10000
python .\run_cli.py --stats
```

**CelesTrak history:** use SGP4 to reconstruct positions for up to five space stations over the previous 24 hours at 15-minute intervals. These are calculated positions, not recorded telemetry.

```powershell
python .\run_cli.py --ingest-real --group stations --max-sats 5 --hours 24 --step-min 15
python .\run_cli.py --stats
```

**Benchmarks:** compare CSV with Snappy and Gzip Parquet, then measure throughput and query latency at 20,000, 50,000 and 100,000 records.

```powershell
python .\run_cli.py --benchmark
```

Under `DATA_DIR`, `raw` contains cached inputs, `parquet_lake` contains the partitioned dataset, and `benchmarks` contains `storage_efficiency.json` and `scaling_benchmark.json`.

## 5. MongoDB ingestion

The [standalone ingestion job](../src/data_ingestion/main.py) **requires a running MongoDB-compatible server** and stops if it cannot connect. The dashboard and the `--ingest-real` command store orbital history in Parquet instead.

For a local MongoDB instance listening on port 27017, run:

```powershell
$env:MONGO_URI = "mongodb://127.0.0.1:27017"
python -m src.data_ingestion.main
```

Check the log for a successful connection and writes to the `orbital_warehouse` database. The job stores catalog and orbital data in `satellites` and adds `telemetry_positions` when N2YO returns positions.

## 6. Run the automated tests

The Spark tests replace the lake with test records. In a **separate PowerShell window**, repeat [section 2](#2-configure-each-powershell-session), then use a fresh temporary data directory:

```powershell
$env:DATA_DIR = Join-Path $env:TEMP ("satellite-tests-" + [guid]::NewGuid())
python -m unittest discover -s .\tests -v
```

The suite covers data quality, orbital calculations, validation and Spark processing. A successful run ends with `OK`. Close the test window to leave the demo configuration unchanged.
