"""
Massive Orbital Historical Record Generator.
Generates large-scale high-precision orbital records across diverse satellite constellations
and debris populations for Big Data analysis and Spark benchmarks.
"""

import math
import uuid
import time
import logging
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Optional
import pandas as pd
import numpy as np

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    BooleanType,
    TimestampType,
)

from src.big_data_pipeline.spark_manager import SparkSessionManager
from src.big_data_pipeline.parquet_lake import ParquetLakeManager, ORBITAL_RECORD_SCHEMA
from src.orbital_engine.sgp4_engine import SGP4Engine, EARTH_RADIUS_KM
from src.orbital_engine.solar_calculator import SolarCalculator
from src.data_ingestion.celestrak_client import CelesTrakClient
from src.data_ingestion.sample_data_loader import SAMPLE_TLES, get_sample_satcat_records

logger = logging.getLogger(__name__)


class HistoricalOrbitalGenerator:
    """Generates massive synthetic and propagated historical satellite positions."""

    def __init__(self):
        self.spark = SparkSessionManager.get_spark_session()
        self.lake = ParquetLakeManager()

    @staticmethod
    def _generate_synthetic_chunk(
        chunk_size: int,
        start_time_ts: float,
        seed_offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Generates a realistic vectorized chunk of orbital position records."""
        np.random.seed(42 + seed_offset)

        # Regimes and Object types distribution
        regimes = ["LEO", "MEO", "GEO", "HEO"]
        regime_weights = [0.70, 0.15, 0.12, 0.03]
        obj_types = ["PAYLOAD", "DEBRIS", "ROCKET BODY"]
        type_weights = [0.55, 0.35, 0.10]
        owners = ["US", "CIS", "PRC", "ESA", "IND", "JPN", "OTHER"]
        owner_weights = [0.35, 0.25, 0.15, 0.10, 0.05, 0.05, 0.05]

        chosen_regimes = np.random.choice(regimes, size=chunk_size, p=regime_weights)
        chosen_types = np.random.choice(obj_types, size=chunk_size, p=type_weights)
        chosen_owners = np.random.choice(owners, size=chunk_size, p=owner_weights)

        # Pre-assign satellite IDs
        cat_ids = np.random.randint(10000, 60000, size=chunk_size)

        # Realistic altitudes (km) based on regime
        altitudes = np.zeros(chunk_size)
        leo_mask = chosen_regimes == "LEO"
        meo_mask = chosen_regimes == "MEO"
        geo_mask = chosen_regimes == "GEO"
        heo_mask = chosen_regimes == "HEO"

        altitudes[leo_mask] = np.random.uniform(300, 1500, size=np.sum(leo_mask))
        altitudes[meo_mask] = np.random.uniform(19000, 24000, size=np.sum(meo_mask))
        altitudes[geo_mask] = np.random.normal(35786, 20, size=np.sum(geo_mask))
        altitudes[heo_mask] = np.random.uniform(1000, 40000, size=np.sum(heo_mask))

        # Orbital velocities v = sqrt(GM / (R + h)) in km/s (GM_earth = 398600.4418)
        GM = 398600.4418
        velocities = np.sqrt(GM / (EARTH_RADIUS_KM + altitudes))
        # Add small eccentricity perturbation
        velocities += np.random.normal(0, 0.05, size=chunk_size)

        # Latitudes and Longitudes
        # Latitudes follow inclination distribution (clustered around 51.6, 98.0, 53.0)
        lats = np.random.uniform(-80, 80, size=chunk_size)
        lons = np.random.uniform(-180, 180, size=chunk_size)

        # Timestamps over a 30-day window
        time_offsets = np.random.uniform(0, 30 * 86400, size=chunk_size)
        record_timestamps = [datetime.fromtimestamp(start_time_ts + to, tz=timezone.utc) for to in time_offsets]

        # Footprint radius: R * acos(R / (R + h))
        footprints = EARTH_RADIUS_KM * np.arccos(EARTH_RADIUS_KM / (EARTH_RADIUS_KM + np.maximum(altitudes, 1.0)))

        # Solar status
        sunlit_prob = np.where(chosen_regimes == "GEO", 0.99, 0.65)
        is_sunlit = np.random.rand(chunk_size) < sunlit_prob

        records = []
        for i in range(chunk_size):
            ts = record_timestamps[i]
            records.append({
                "record_id": str(uuid.uuid4()),
                "norad_id": int(cat_ids[i]),
                "object_name": f"{chosen_types[i]}-{cat_ids[i]}",
                "object_type": str(chosen_types[i]),
                "orbit_regime": str(chosen_regimes[i]),
                "owner": str(chosen_owners[i]),
                "timestamp": ts,
                "epoch_year": int(ts.year),
                "latitude": float(round(lats[i], 4)),
                "longitude": float(round(lons[i], 4)),
                "altitude_km": float(round(altitudes[i], 2)),
                "velocity_km_s": float(round(velocities[i], 3)),
                "footprint_radius_km": float(round(footprints[i], 1)),
                "is_sunlit": bool(is_sunlit[i]),
                "solar_elevation_subpoint": float(round(np.random.uniform(-90, 90), 2)),
            })

        return records

    def generate_and_save_dataset(
        self,
        total_records: int = 100000,
        chunk_size: int = 25000,
        write_mode: str = "overwrite",
    ) -> Dict[str, Any]:
        """
        Generates `total_records` orbital observations and streams them chunk-by-chunk
        to the partitioned Parquet Lake. Returns execution performance summary.
        """
        start_wall_time = time.time()
        logger.info(f"Starting chunked generation of {total_records:,} orbital records...")

        now_ts = datetime.now(timezone.utc).timestamp()
        num_chunks = max(1, math.ceil(total_records / chunk_size))

        gen_time = 0.0
        spark_write_time = 0.0
        generated_count = 0

        for c in range(num_chunks):
            current_batch_size = min(chunk_size, total_records - generated_count)
            if current_batch_size <= 0:
                break

            t_gen0 = time.time()
            chunk = self._generate_synthetic_chunk(
                current_batch_size, start_time_ts=now_ts, seed_offset=c * 100
            )
            gen_time += time.time() - t_gen0

            t_sp0 = time.time()
            pdf = pd.DataFrame(chunk)
            df: DataFrame = self.spark.createDataFrame(pdf, schema=ORBITAL_RECORD_SCHEMA)
            mode = write_mode if c == 0 else "append"
            self.lake.write_dataframe(df, mode=mode)
            spark_write_time += time.time() - t_sp0

            generated_count += len(chunk)

        total_elapsed = time.time() - start_wall_time
        stats = self.lake.get_lake_stats()

        summary = {
            "data_source": "synthetic",
            "requested_records": total_records,
            "generated_records": generated_count,
            "generation_time_sec": round(gen_time, 2),
            "spark_write_time_sec": round(spark_write_time, 2),
            "total_time_sec": round(total_elapsed, 2),
            "throughput_records_per_sec": int(generated_count / max(0.001, total_elapsed)),
            "lake_size_mb": stats["total_size_mb"],
            "parquet_files": stats["file_count"],
        }
        logger.info(f"Historical generation complete: {summary}")
        return summary

    @staticmethod
    def _classify_orbit_regime(altitude_km: float, apogee_km: Optional[float] = None, perigee_km: Optional[float] = None) -> str:
        """Classifies an object into LEO, MEO, GEO, or HEO based on orbital altitude/eccentricity."""
        if apogee_km is not None and perigee_km is not None and apogee_km > 0 and perigee_km > 0:
            if (apogee_km - perigee_km) > 10000 and perigee_km < 5000:
                return "HEO"
            mean_alt = 0.5 * (apogee_km + perigee_km)
        else:
            mean_alt = altitude_km

        if mean_alt < 2000:
            return "LEO"
        if 34000 <= mean_alt <= 37500:
            return "GEO"
        if mean_alt > 37500:
            return "HEO"
        return "MEO"

    @staticmethod
    def _normalize_object_type(raw_type: Optional[str]) -> str:
        """Normalizes SATCAT OBJECT_TYPE values into PAYLOAD, DEBRIS, or ROCKET BODY."""
        if not raw_type:
            return "PAYLOAD"
        val = str(raw_type).strip().upper()
        if val in ("DEB", "DEBRIS"):
            return "DEBRIS"
        if val in ("R/B", "ROCKET BODY"):
            return "ROCKET BODY"
        return "PAYLOAD"

    def ingest_real_constellation_history(
        self,
        group_key: str = "active",
        max_satellites: int = 200,
        hours_back: int = 24,
        step_minutes: int = 15,
        chunk_size: int = 25000,
        write_mode: str = "overwrite",
    ) -> Dict[str, Any]:
        """
        Ingests real orbital trajectories by propagating CelesTrak TLEs with SGP4,
        joining with SATCAT metadata (object_type, owner, apogee/perigee), and writing
        the resulting records into the partitioned Parquet Lake via PySpark.
        """
        start_wall_time = time.time()
        client = CelesTrakClient()
        tles = client.get_group_tles(group_key)[:max_satellites]
        satcat_df = client.get_satcat_catalog()

        satcat_lookup: Dict[int, Dict[str, Any]] = {}
        if satcat_df is not None and not satcat_df.empty and "norad_id" in satcat_df.columns:
            for _, row in satcat_df.iterrows():
                try:
                    nid = int(row["norad_id"])
                    satcat_lookup[nid] = row.to_dict()
                except (ValueError, TypeError):
                    continue

        now_dt = datetime.now(timezone.utc)
        num_steps = max(1, int((hours_back * 60) / max(1, step_minutes)))
        timestamps = [now_dt - timedelta(minutes=step_minutes * i) for i in range(num_steps)]

        t_prop0 = time.time()
        batch_records: List[Dict[str, Any]] = []
        total_written = 0
        sats_processed = 0
        chunk_idx = 0
        spark_write_time = 0.0

        def _flush_batch(records_to_flush: List[Dict[str, Any]]) -> None:
            nonlocal chunk_idx, spark_write_time, total_written
            if not records_to_flush:
                return
            t_sp0 = time.time()
            pdf = pd.DataFrame(records_to_flush)
            df: DataFrame = self.spark.createDataFrame(pdf, schema=ORBITAL_RECORD_SCHEMA)
            mode = write_mode if chunk_idx == 0 else "append"
            self.lake.write_dataframe(df, mode=mode)
            spark_write_time += time.time() - t_sp0
            total_written += len(records_to_flush)
            chunk_idx += 1

        for tle in tles:
            try:
                engine = SGP4Engine(tle["line1"], tle["line2"], name=tle.get("name", "SAT"))
            except Exception as exc:
                logger.debug(f"Skipping invalid TLE {tle.get('norad_id')}: {exc}")
                continue

            nid = int(tle.get("norad_id") or 0)
            meta = satcat_lookup.get(nid, {})
            obj_type = self._normalize_object_type(meta.get("object_type"))
            owner = str(meta.get("owner") or "UNKNOWN")[:16]
            apogee = meta.get("apogee_km")
            perigee = meta.get("perigee_km")
            sat_name = str(meta.get("object_name") or tle.get("name") or f"OBJECT {nid}")

            sat_had_point = False
            for dt in timestamps:
                pos = engine.get_geodetic_position(dt)
                if "error" in pos:
                    continue

                alt_km = float(pos["altitude_km"])
                if not math.isfinite(alt_km) or alt_km < 80 or alt_km > 100000:
                    continue

                regime = self._classify_orbit_regime(alt_km, apogee_km=apogee, perigee_km=perigee)
                lat = float(pos["latitude"])
                lon = float(pos["longitude"])
                sunlit = bool(SolarCalculator.is_satellite_sunlit(lat, lon, alt_km, dt))
                solar_elev = float(round(SolarCalculator.get_solar_elevation(lat, lon, dt), 2))

                batch_records.append({
                    "record_id": str(uuid.uuid4()),
                    "norad_id": nid,
                    "object_name": sat_name,
                    "object_type": obj_type,
                    "orbit_regime": regime,
                    "owner": owner,
                    "timestamp": dt,
                    "epoch_year": int(dt.year),
                    "latitude": lat,
                    "longitude": lon,
                    "altitude_km": alt_km,
                    "velocity_km_s": float(pos["velocity_km_s"]),
                    "footprint_radius_km": float(pos["footprint_radius_km"]),
                    "is_sunlit": sunlit,
                    "solar_elevation_subpoint": solar_elev,
                })
                sat_had_point = True

                if len(batch_records) >= chunk_size:
                    _flush_batch(batch_records)
                    batch_records = []

            if sat_had_point:
                sats_processed += 1

        _flush_batch(batch_records)

        prop_time = (time.time() - t_prop0) - spark_write_time
        total_elapsed = time.time() - start_wall_time
        stats = self.lake.get_lake_stats()

        summary = {
            "data_source": "real_celestrak_sgp4",
            "group_key": group_key,
            "satellites_processed": sats_processed,
            "generated_records": total_written,
            "generation_time_sec": round(max(0.0, prop_time), 2),
            "spark_write_time_sec": round(spark_write_time, 2),
            "total_time_sec": round(total_elapsed, 2),
            "throughput_records_per_sec": int(total_written / max(0.001, total_elapsed)),
            "lake_size_mb": stats["total_size_mb"],
            "parquet_files": stats["file_count"],
        }
        logger.info(f"Real CelesTrak+SGP4 ingestion complete: {summary}")
        return summary
