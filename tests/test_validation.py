"""
Unit Tests for Validation Engine.
"""

import shutil
import tempfile
import unittest
from pathlib import Path

from src.orbital_engine.lakehouse_store import TLESilverStore
from src.validation.comparator import OrbitalValidator, wrapped_angle_diff_deg


class TestValidation(unittest.TestCase):
    """Tests position validation and error residual evaluation."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.validator = OrbitalValidator(tle_store=TLESilverStore(self.tmp / "silver"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_satellite_position_validation(self):
        """Tests orbital position comparator output."""
        res = self.validator.validate_satellite_positions(
            norad_id=25544,
            obs_lat=44.4268,
            obs_lon=26.1025,
            obs_alt_m=75.0,
            seconds=5,
        )
        self.assertNotIn("error", res)
        self.assertIn("metrics", res)
        self.assertIn("comparison_df", res)
        self.assertTrue(res["metrics"]["validation_passed"])
        self.assertLess(res["metrics"]["mae_latitude_deg"], 0.1)
        self.assertGreaterEqual(res["metrics"]["rmse_latitude_deg"], res["metrics"]["mae_latitude_deg"])
        # The TLE used for validation was landed in (and read from) the silver zone
        self.assertIsNotNone(self.validator.tle_store.get_tle(25544))

    def test_longitude_residual_wraps_across_antimeridian(self):
        self.assertAlmostEqual(wrapped_angle_diff_deg(179.9, -179.9), 0.2, places=6)
        self.assertAlmostEqual(wrapped_angle_diff_deg(359.5, 0.5), 1.0, places=6)
        self.assertAlmostEqual(wrapped_angle_diff_deg(10.0, 30.0), 20.0, places=6)


if __name__ == "__main__":
    unittest.main()
