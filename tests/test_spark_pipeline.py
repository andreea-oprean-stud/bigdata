"""
Unit Tests for Apache Spark Big Data Pipeline & Analytics.
"""

import unittest
from src.big_data_pipeline.spark_manager import SparkSessionManager
from src.big_data_pipeline.parquet_lake import ParquetLakeManager
from src.big_data_pipeline.historical_generator import HistoricalOrbitalGenerator
from src.big_data_pipeline.analytics import SparkOrbitalAnalytics


class TestSparkPipeline(unittest.TestCase):
    """Tests PySpark session, data generation, partitioned Parquet lake, and analytics queries."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSessionManager.get_spark_session("TestSparkSuite")
        cls.lake = ParquetLakeManager()
        cls.generator = HistoricalOrbitalGenerator()
        # Seed small chunked dataset for tests (verifies multi-chunk append)
        cls.generator.generate_and_save_dataset(total_records=2000, chunk_size=750)
        cls.analytics = SparkOrbitalAnalytics()

    def test_spark_session_active(self):
        """Tests that SparkSession is active and healthy."""
        self.assertIsNotNone(self.spark)
        self.assertIn(self.spark.version.split(".")[0], ("3", "4"))

    def test_parquet_lake_read(self):
        """Tests reading partitioned Parquet lake."""
        df = self.lake.read_lake()
        self.assertGreaterEqual(df.count(), 2000)

    def test_analytics_regime_distribution(self):
        """Tests Spark SQL regime distribution aggregation."""
        df = self.analytics.get_regime_and_type_distribution()
        self.assertFalse(df.empty)
        self.assertIn("orbit_regime", df.columns)
        self.assertIn("count", df.columns)

    def test_analytics_debris_density(self):
        """Tests Spark SQL debris altitude binning query."""
        df = self.analytics.get_debris_altitude_density(bin_size_km=100)
        self.assertFalse(df.empty)
        self.assertIn("altitude_bin_km", df.columns)
        self.assertIn("debris_count", df.columns)

    def test_custom_sql_execution(self):
        """Tests interactive SQL console engine."""
        res = self.analytics.execute_custom_sql("SELECT COUNT(*) as total FROM orbital_records")
        self.assertTrue(res["success"])
        self.assertEqual(len(res["data"]), 1)

    def test_partition_pruning_benchmark(self):
        """Tests partition-pruned Spark SQL query vs full-lake scan."""
        res = self.analytics.get_partition_pruning_benchmark("LEO", "DEBRIS")
        self.assertGreaterEqual(res["full_lake_records"], 2000)
        self.assertGreaterEqual(res["pruned_scan_sec"], 0.0)

    def test_real_constellation_ingestion(self):
        """Tests real CelesTrak TLE + SATCAT + SGP4 ingestion into Parquet Lake."""
        summary = self.generator.ingest_real_constellation_history(
            group_key="stations",
            max_satellites=5,
            hours_back=2,
            step_minutes=30,
        )
        self.assertEqual(summary["data_source"], "real_celestrak_sgp4")
        self.assertGreater(summary["satellites_processed"], 0)
        self.assertGreater(summary["generated_records"], 0)
        # Re-seed synthetic dataset so lake has all regimes/types for any subsequent tests
        self.generator.generate_and_save_dataset(total_records=2000, chunk_size=1000)


if __name__ == "__main__":
    unittest.main()
