"""
Apache Spark Session Manager.
Configures and initializes a high-performance PySpark Session for local Big Data analytics.
"""

import os
import sys
import re
import logging
from pathlib import Path
from typing import Optional
from pyspark.sql import SparkSession
from config import SPARK_APP_NAME, SPARK_MASTER, SPARK_DRIVER_MEMORY

logger = logging.getLogger(__name__)

# Ensure python executable matches spark worker python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def _ensure_compatible_java_home() -> None:
    """
    On Windows, PySpark 4.x requires Java 17+. If JAVA_HOME is unset or points
    to an older JDK (e.g., Java 8), locate a newer JDK in standard install dirs.
    """
    if os.name != "nt":
        return

    current_home = os.environ.get("JAVA_HOME", "")
    if current_home and Path(current_home).exists():
        m = re.search(r"jdk-(\d+)", Path(current_home).name)
        if m and int(m.group(1)) >= 17:
            return

    search_roots = [
        Path("C:/Program Files/Java"),
        Path("C:/Program Files/Eclipse Adoptium"),
        Path("C:/Program Files/Microsoft"),
    ]
    candidates = []
    for root in search_roots:
        if not root.exists():
            continue
        for entry in root.iterdir():
            if not entry.is_dir() or not (entry / "bin" / "java.exe").exists():
                continue
            m = re.search(r"(\d+)", entry.name)
            major = int(m.group(1)) if m else 0
            if major >= 17:
                candidates.append((major, entry))

    if candidates:
        candidates.sort(key=lambda x: x[0], reverse=True)
        chosen = str(candidates[0][1])
        os.environ["JAVA_HOME"] = chosen
        os.environ["PATH"] = f"{chosen}\\bin;{os.environ.get('PATH', '')}"
        logger.info(f"Auto-configured JAVA_HOME to {chosen}")


_ensure_compatible_java_home()


class SparkSessionManager:
    """Singleton SparkSession manager."""

    _instance: Optional[SparkSession] = None

    @classmethod
    def get_spark_session(cls, app_name: str = SPARK_APP_NAME) -> SparkSession:
        """Returns or creates active SparkSession."""
        if cls._instance is None or cls._instance._jsc is None:
            logger.info("Initializing Apache Spark Session...")
            builder = (
                SparkSession.builder.appName(app_name)
                .master(SPARK_MASTER)
                .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.default.parallelism", "4")
                .config("spark.sql.execution.arrow.pyspark.enabled", "true")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .config("spark.driver.host", "127.0.0.1")
            )
            cls._instance = builder.getOrCreate()
            # Set log level to WARN to reduce clutter
            cls._instance.sparkContext.setLogLevel("WARN")
            logger.info("Apache Spark Session successfully initialized.")
        return cls._instance

    @classmethod
    def stop_session(cls):
        """Stops SparkSession if active."""
        if cls._instance is not None:
            try:
                cls._instance.stop()
            except Exception:
                pass
            cls._instance = None
