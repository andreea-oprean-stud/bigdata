"""
Orbital Engine <-> Unified Lakehouse I/O.

Silver zone: validated TLE catalog (one row per NORAD object, newest epoch wins). The orbital engine
             builds every SGP4Engine from this table, never directly from a REST response.
Gold zone:   persisted pass predictions, hive-partitioned by norad_id / observer_key so they can be
             queried with Spark SQL (spark.read.parquet(PASS_GOLD_DIR)) or PyArrow.
"""

import json
import os
import shutil
import uuid
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from config import TLE_SILVER_DIR, PASS_GOLD_DIR, TLE_LAKE_TTL_HOURS
from src.data_ingestion.data_quality import DataQualityValidator
from src.orbital_engine.sgp4_engine import SGP4Engine, to_utc

logger = logging.getLogger(__name__)

TLE_SILVER_SCHEMA = pa.schema([
    pa.field("norad_id", pa.int64(), nullable=False),
    pa.field("name", pa.string()),
    pa.field("line1", pa.string(), nullable=False),
    pa.field("line2", pa.string(), nullable=False),
    pa.field("epoch_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("mean_motion_rev_day", pa.float64()),
    pa.field("orbit_class", pa.string()),
    pa.field("source", pa.string()),
    # Last time the upstream source was checked for this object (drives the TTL refresh)
    pa.field("last_ingested_utc", pa.timestamp("us", tz="UTC"), nullable=False),
])

PASS_TIME_COLUMNS = ("aos_time_utc", "tca_time_utc", "los_time_utc")

TleFetcher = Callable[[int], Optional[Dict[str, Any]]]


class TLESilverStore:
    """Validated TLE catalog in the lake's silver zone; the single TLE source for the orbital engine."""

    def __init__(self, silver_dir: Path = TLE_SILVER_DIR, ttl_hours: float = TLE_LAKE_TTL_HOURS):
        self.silver_dir = Path(silver_dir)
        self.ttl = timedelta(hours=ttl_hours)

    @property
    def table_path(self) -> Path:
        return self.silver_dir / "tle_catalog.parquet"

    def read_table(self, norad_id: Optional[int] = None) -> pd.DataFrame:
        if not self.table_path.exists():
            return TLE_SILVER_SCHEMA.empty_table().to_pandas()
        filters = [("norad_id", "=", int(norad_id))] if norad_id is not None else None
        return pq.read_table(self.table_path, filters=filters).to_pandas()

    def upsert(self, tle_records: Iterable[Dict[str, Any]], source: str = "celestrak") -> int:
        """
        Validates and lands TLE records into silver. Invalid TLEs (checksum/format/SGP4 init) are rejected.
        Keeps the newest epoch per NORAD ID. Returns the number of accepted records.
        """
        now = datetime.now(timezone.utc)
        rows = [r for r in (self._to_silver_row(rec, source, now) for rec in tle_records) if r is not None]
        if not rows:
            return 0

        incoming = pd.DataFrame(rows)
        existing = self.read_table()
        merged = incoming if existing.empty else pd.concat([existing, incoming], ignore_index=True)
        merged = (
            merged.sort_values(["norad_id", "epoch_utc", "last_ingested_utc"])
            .drop_duplicates("norad_id", keep="last")
            .reset_index(drop=True)
        )
        # Even if the source returned an older/identical element set, it was checked now
        merged.loc[merged["norad_id"].isin(incoming["norad_id"]), "last_ingested_utc"] = now

        table = pa.Table.from_pandas(merged, schema=TLE_SILVER_SCHEMA, preserve_index=False)
        self.silver_dir.mkdir(parents=True, exist_ok=True)
        tmp_path = self.silver_dir / f"_tmp-{uuid.uuid4().hex}.parquet"
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, self.table_path)
        return len(rows)

    def get_tle(self, norad_id: int) -> Optional[Dict[str, Any]]:
        """Returns the silver TLE record for `norad_id`, or None if it was never ingested."""
        df = self.read_table(norad_id)
        if df.empty:
            return None
        record = df.iloc[-1].to_dict()
        record["norad_id"] = int(record["norad_id"])
        return record

    def is_fresh(self, record: Dict[str, Any]) -> bool:
        last = pd.Timestamp(record["last_ingested_utc"]).to_pydatetime()
        return datetime.now(timezone.utc) - to_utc(last) < self.ttl

    def get_or_ingest_tle(self, norad_id: int, fetcher: Optional[TleFetcher] = None) -> Optional[Dict[str, Any]]:
        """
        Serves the TLE from silver. If missing or older than the TTL, `fetcher` (e.g. a CelesTrak client)
        is used to land a fresh copy into silver first; the result is always read back from the lake.
        """
        record = self.get_tle(norad_id)
        if fetcher is not None and (record is None or not self.is_fresh(record)):
            try:
                fetched = fetcher(int(norad_id))
            except Exception as exc:
                logger.warning(f"TLE fetch for NORAD {norad_id} failed: {exc}")
                fetched = None
            if fetched:
                self.upsert([fetched], source=fetched.get("source", "celestrak"))
                record = self.get_tle(norad_id)
        return record

    def load_engine(self, norad_id: int, fetcher: Optional[TleFetcher] = None) -> Optional[SGP4Engine]:
        record = self.get_or_ingest_tle(norad_id, fetcher)
        return self.engine_from_record(record) if record else None

    @staticmethod
    def engine_from_record(record: Dict[str, Any]) -> SGP4Engine:
        return SGP4Engine(record["line1"], record["line2"], name=record.get("name") or f"SAT-{record['norad_id']}")

    @staticmethod
    def _to_silver_row(rec: Dict[str, Any], source: str, now: datetime) -> Optional[Dict[str, Any]]:
        line1 = str(rec.get("line1", "")).strip()
        line2 = str(rec.get("line2", "")).strip()
        valid, msg = DataQualityValidator.validate_tle_pair(line1, line2)
        if not valid:
            logger.warning(f"Rejected TLE for {rec.get('name', rec.get('norad_id'))} from silver: {msg}")
            return None
        try:
            engine = SGP4Engine(line1, line2)
        except ValueError as exc:
            logger.warning(f"Rejected TLE for {rec.get('name', rec.get('norad_id'))} from silver: {exc}")
            return None

        return {
            "norad_id": engine.norad_id,
            "name": str(rec.get("name") or f"OBJECT {engine.norad_id}").strip(),
            "line1": line1,
            "line2": line2,
            "epoch_utc": engine.tle_epoch,
            "mean_motion_rev_day": engine.mean_motion_rev_per_day,
            "orbit_class": engine.orbit_class,
            "source": source,
            "last_ingested_utc": now,
        }


class PassGoldStore:
    """Pass predictions in the lake's gold zone, partitioned by norad_id / observer_key."""

    def __init__(self, gold_dir: Path = PASS_GOLD_DIR):
        self.gold_dir = Path(gold_dir)

    @staticmethod
    def observer_key(obs_lat: float, obs_lon: float, obs_alt_m: float = 0.0) -> str:
        return f"{obs_lat:.4f}_{obs_lon:.4f}_{obs_alt_m:.0f}m"

    def partition_dir(self, norad_id: int, observer_key: str) -> Path:
        return self.gold_dir / f"norad_id={int(norad_id)}" / f"observer_key={observer_key}"

    def save_passes(
        self,
        passes: List[Dict[str, Any]],
        norad_id: int,
        obs_lat: float,
        obs_lon: float,
        obs_alt_m: float = 0.0,
        observer_name: Optional[str] = None,
        computed_at: Optional[datetime] = None,
    ) -> Path:
        """
        Replaces the stored predictions of this satellite/observer pair with `passes` (idempotent re-runs).
        Trajectories are kept as JSON so the UI can re-render sky charts from the lake.
        """
        computed_at = to_utc(computed_at) if computed_at else datetime.now(timezone.utc)
        rows = []
        for p in passes:
            row = {k: v for k, v in p.items() if k != "trajectory"}
            row["trajectory_json"] = json.dumps(p.get("trajectory", []))
            for col in PASS_TIME_COLUMNS:
                row[col] = pd.Timestamp(p[col], tz="UTC")
            row.update(
                observer_name=observer_name or "",
                observer_lat=float(obs_lat),
                observer_lon=float(obs_lon),
                observer_alt_m=float(obs_alt_m),
                computed_at_utc=computed_at,
            )
            rows.append(row)

        target = self.partition_dir(norad_id, self.observer_key(obs_lat, obs_lon, obs_alt_m))
        # Underscore-prefixed staging dirs are ignored by Spark/PyArrow dataset discovery
        staging = self.gold_dir / f"_staging-{uuid.uuid4().hex}"
        staging.mkdir(parents=True)
        if rows:
            table = pa.Table.from_pandas(pd.DataFrame(rows), preserve_index=False)
            pq.write_table(table, staging / "part-0.parquet", compression="snappy")

        if target.exists():
            shutil.rmtree(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(staging, target)
        return target

    def load_passes(self, norad_id: Optional[int] = None, observer_key: Optional[str] = None) -> pd.DataFrame:
        if not self.gold_dir.exists() or not any(self.gold_dir.glob("norad_id=*/observer_key=*/*.parquet")):
            return pd.DataFrame()
        dataset = ds.dataset(str(self.gold_dir), format="parquet", partitioning="hive")
        expr = None
        if norad_id is not None:
            expr = ds.field("norad_id") == int(norad_id)
        if observer_key is not None:
            key_expr = ds.field("observer_key") == observer_key
            expr = key_expr if expr is None else expr & key_expr
        return dataset.to_table(filter=expr).to_pandas()
