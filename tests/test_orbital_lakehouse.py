"""
Unit Tests for the orbital engine's lakehouse I/O (silver TLE catalog, gold pass predictions).
"""

import shutil
import tempfile
import unittest
from pathlib import Path

from src.data_ingestion.data_quality import DataQualityValidator
from src.data_ingestion.sample_data_loader import SAMPLE_TLES
from src.orbital_engine.lakehouse_store import TLESilverStore, PassGoldStore
from src.orbital_engine.pass_predictor import PassPredictor


def _with_epoch(line1: str, epoch_field: str) -> str:
    """Rewrites the TLE line-1 epoch (cols 19-32) and recomputes the checksum."""
    body = line1[:18] + epoch_field + line1[32:68]
    return body + str(DataQualityValidator.calculate_tle_checksum(body + "0"))


class TestTLESilverStore(unittest.TestCase):

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.store = TLESilverStore(self.tmp / "silver", ttl_hours=24)
        self.iss = dict(SAMPLE_TLES[25544], norad_id=25544)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_rejects_corrupted_tle(self):
        corrupted = dict(self.iss, line1=self.iss["line1"][:20] + "9" + self.iss["line1"][21:])
        self.assertEqual(self.store.upsert([corrupted]), 0)
        self.assertIsNone(self.store.get_tle(25544))

    def test_newest_epoch_wins(self):
        older = dict(self.iss, line1=_with_epoch(self.iss["line1"], "24080.50000000"))
        self.assertEqual(self.store.upsert([self.iss]), 1)
        self.store.upsert([older])
        self.assertEqual(self.store.get_tle(25544)["line1"], self.iss["line1"])
        self.assertEqual(len(self.store.read_table()), 1)

    def test_fetcher_only_used_when_missing_or_expired(self):
        calls = []

        def fetcher(norad_id):
            calls.append(norad_id)
            return self.iss

        record = self.store.get_or_ingest_tle(25544, fetcher)
        self.assertEqual(record["line2"], self.iss["line2"])
        self.store.get_or_ingest_tle(25544, fetcher)
        self.assertEqual(calls, [25544])

        expired_store = TLESilverStore(self.tmp / "silver", ttl_hours=0)
        expired_store.get_or_ingest_tle(25544, fetcher)
        self.assertEqual(calls, [25544, 25544])

    def test_failed_fetch_keeps_lake_record(self):
        self.store.upsert([self.iss])
        expired_store = TLESilverStore(self.tmp / "silver", ttl_hours=0)
        record = expired_store.get_or_ingest_tle(25544, lambda _id: None)
        self.assertEqual(record["line1"], self.iss["line1"])
        self.assertEqual(TLESilverStore.engine_from_record(record).norad_id, 25544)


class TestPassGoldStore(unittest.TestCase):

    OBS = (44.4268, 26.1025, 75.0)

    @classmethod
    def setUpClass(cls):
        record = {"norad_id": 25544, **SAMPLE_TLES[25544]}
        cls.engine = TLESilverStore.engine_from_record(record)
        cls.passes = PassPredictor(cls.engine).predict_passes(
            *cls.OBS, start_dt=cls.engine.tle_epoch, duration_days=1.0, min_elevation_deg=10.0
        )

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.store = PassGoldStore(self.tmp / "gold")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_save_and_load_roundtrip(self):
        self.assertGreater(len(self.passes), 1)
        self.store.save_passes(self.passes, 25544, *self.OBS, observer_name="Bucharest")
        df = self.store.load_passes(25544)
        self.assertEqual(len(df), len(self.passes))
        self.assertEqual(set(df["observer_key"]), {PassGoldStore.observer_key(*self.OBS)})
        self.assertEqual(str(df["aos_time_utc"].dt.tz), "UTC")
        self.assertIn("trajectory_json", df.columns)

    def test_rerun_replaces_only_same_observer(self):
        self.store.save_passes(self.passes, 25544, *self.OBS)
        self.store.save_passes(self.passes, 25544, 51.5074, -0.1278, 25.0)
        self.store.save_passes(self.passes[:1], 25544, *self.OBS)
        df = self.store.load_passes(25544)
        self.assertEqual(len(df[df["observer_key"] == PassGoldStore.observer_key(*self.OBS)]), 1)
        self.assertEqual(len(df), 1 + len(self.passes))

        self.store.save_passes([], 25544, *self.OBS)
        self.assertEqual(len(self.store.load_passes(25544, PassGoldStore.observer_key(*self.OBS))), 0)


if __name__ == "__main__":
    unittest.main()
