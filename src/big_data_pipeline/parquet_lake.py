"""
Partitioned Parquet Data Lake Manager.
Handles writing, partitioning, and querying large orbital position datasets.
"""

import os
import uuid
import shutil
import logging
from pathlib import Path
from typing import Dict, List, Any, Optional
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    BooleanType,
    TimestampType,
)

from config import PARQUET_LAKE_DIR
from src.big_data_pipeline.spark_manager import SparkSessionManager

logger = logging.getLogger(__name__)

# Cache whether Spark's native Hadoop LocalFileSystem works on this host
_USE_PYARROW_FALLBACK = False

# Canonical Orbital Position Schema
ORBITAL_RECORD_SCHEMA = StructType([
    StructField("record_id", StringType(), False),
    StructField("norad_id", IntegerType(), False),
    StructField("object_name", StringType(), False),
    StructField("object_type", StringType(), False),  # PAYLOAD, DEBRIS, ROCKET BODY
    StructField("orbit_regime", StringType(), False),  # LEO, MEO, GEO, HEO
    StructField("owner", StringType(), True),
    StructField("timestamp", TimestampType(), False),
    StructField("epoch_year", IntegerType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("altitude_km", DoubleType(), False),
    StructField("velocity_km_s", DoubleType(), False),
    StructField("footprint_radius_km", DoubleType(), False),
    StructField("is_sunlit", BooleanType(), False),
    StructField("solar_elevation_subpoint", DoubleType(), True),
])


def _is_windows_hadoop_error(exc: Exception) -> bool:
    """Detects Hadoop NativeIO$Windows / FileUtil errors when winutils.exe is absent on Windows."""
    msg = str(exc)
    return (
        "NativeIO$Windows" in msg
        or "UnsatisfiedLinkError" in msg
        or "winutils" in msg.lower()
        or "Unable to clear output directory" in msg
    )


def _clear_parquet_files(target_dir: Path) -> None:
    """Removes existing Parquet and marker files, ignoring OneDrive-locked empty dirs."""
    if not target_dir.exists():
        return
    for pattern in ("*.parquet", "*.crc", "_SUCCESS"):
        for f in target_dir.rglob(pattern):
            try:
                f.unlink()
            except OSError:
                pass
    shutil.rmtree(target_dir, ignore_errors=True)


def write_parquet_partitioned(
    df: DataFrame,
    target_dir: Path,
    mode: str = "overwrite",
    partition_cols: Optional[List[str]] = None,
    compression: str = "snappy",
) -> Path:
    """
    Writes a Spark DataFrame to a partitioned Parquet directory.
    Uses Spark's native writer first; falls back to PyArrow on Windows if Hadoop NativeIO is unavailable.
    """
    global _USE_PYARROW_FALLBACK
    if partition_cols is None:
        partition_cols = ["orbit_regime", "object_type"]
    target_dir = Path(target_dir)

    if mode == "overwrite":
        _clear_parquet_files(target_dir)

    if not _USE_PYARROW_FALLBACK:
        try:
            (
                df.write.mode(mode)
                .option("compression", compression)
                .partitionBy(*partition_cols)
                .parquet(str(target_dir))
            )
            return target_dir
        except Exception as exc:
            if not _is_windows_hadoop_error(exc):
                raise
            _USE_PYARROW_FALLBACK = True
            logger.warning("Hadoop NativeIO unavailable on Windows; using PyArrow partitioned Parquet writer.")

    if mode == "overwrite":
        _clear_parquet_files(target_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()
    if "timestamp" in pdf.columns:
        pdf["timestamp"] = pd.to_datetime(pdf["timestamp"], utc=True)

    table = pa.Table.from_pandas(pdf, preserve_index=False)
    pq.write_to_dataset(
        table,
        root_path=str(target_dir),
        partition_cols=partition_cols,
        compression=compression,
        basename_template=f"part-{uuid.uuid4().hex}-{{i}}.parquet",
    )
    return target_dir


def read_parquet_dir(
    spark: SparkSession,
    target_dir: Path,
    schema: Optional[StructType] = ORBITAL_RECORD_SCHEMA,
) -> DataFrame:
    """
    Reads a partitioned Parquet directory into a Spark DataFrame.
    Uses Spark's native reader first; falls back to PyArrow on Windows if Hadoop NativeIO is unavailable.
    """
    global _USE_PYARROW_FALLBACK
    target_dir = Path(target_dir)
    if not _USE_PYARROW_FALLBACK:
        try:
            return spark.read.parquet(str(target_dir))
        except Exception as exc:
            if not _is_windows_hadoop_error(exc):
                raise
            _USE_PYARROW_FALLBACK = True
            logger.warning("Hadoop NativeIO unavailable on Windows; using PyArrow partitioned Parquet reader.")

    dataset = ds.dataset(str(target_dir), format="parquet", partitioning="hive")
    pdf = dataset.to_table().to_pandas()
    if schema is not None:
        expected_cols = [f.name for f in schema.fields]
        pdf = pdf[[c for c in expected_cols if c in pdf.columns]]
        return spark.createDataFrame(pdf, schema=schema)
    return spark.createDataFrame(pdf)


class ParquetLakeManager:
    """Manages Parquet Lake storage with dual partitioning (orbit_regime, object_type)."""

    def __init__(self, lake_dir: Path = PARQUET_LAKE_DIR):
        self.lake_dir = Path(lake_dir)
        self.lake_dir.mkdir(parents=True, exist_ok=True)
        self.spark = SparkSessionManager.get_spark_session()

    def write_dataframe(
        self,
        df: DataFrame,
        mode: str = "overwrite",
        partition_cols: Optional[List[str]] = None,
        compression: str = "snappy",
    ) -> Path:
        """Writes Spark DataFrame to partitioned Parquet lake."""
        if partition_cols is None:
            partition_cols = ["orbit_regime", "object_type"]

        logger.info(f"Writing DataFrame to Parquet Lake at {self.lake_dir} (partitions: {partition_cols})...")
        return write_parquet_partitioned(
            df,
            self.lake_dir,
            mode=mode,
            partition_cols=partition_cols,
            compression=compression,
        )

    def read_lake(self) -> DataFrame:
        """Reads complete Parquet Lake into Spark DataFrame."""
        return read_parquet_dir(self.spark, self.lake_dir, schema=ORBITAL_RECORD_SCHEMA)

    def get_lake_stats(self) -> Dict[str, Any]:
        """Calculates statistics on current Parquet Lake (file size, total records, partitions)."""
        if not self.lake_dir.exists() or not any(self.lake_dir.iterdir()):
            return {
                "exists": False,
                "total_records": 0,
                "total_size_mb": 0.0,
                "partitions": [],
                "file_count": 0,
            }

        total_size = sum(f.stat().st_size for f in self.lake_dir.rglob("*.parquet"))
        file_count = len(list(self.lake_dir.rglob("*.parquet")))
        
        # Discover partition folders
        partition_dirs = [
            str(p.relative_to(self.lake_dir))
            for p in self.lake_dir.glob("*/*")
            if p.is_dir() and "=" in p.name
        ]

        # Count rows fast via PyArrow metadata, falling back to Spark if needed
        try:
            if file_count > 0:
                row_count = ds.dataset(str(self.lake_dir), format="parquet", partitioning="hive").count_rows()
            else:
                row_count = 0
        except Exception:
            try:
                row_count = self.read_lake().count()
            except Exception as e:
                logger.warning(f"Could not count rows in lake: {e}")
                row_count = 0

        return {
            "exists": True,
            "total_records": row_count,
            "total_size_mb": round(total_size / (1024 * 1024), 2),
            "file_count": file_count,
            "partitions": partition_dirs,
            "lake_path": str(self.lake_dir),
        }

    def clear_lake(self):
        """Removes all data from Parquet Lake."""
        if self.lake_dir.exists():
            shutil.rmtree(self.lake_dir)
            self.lake_dir.mkdir(parents=True, exist_ok=True)
