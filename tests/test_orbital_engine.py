"""
Unit Tests for Orbital Mechanics Engine and Pass Predictor.
"""

import unittest
from datetime import datetime, timezone, timedelta
from src.data_ingestion.sample_data_loader import SAMPLE_TLES
from src.orbital_engine.sgp4_engine import SGP4Engine
from src.orbital_engine.pass_predictor import PassPredictor
from src.orbital_engine.solar_calculator import SolarCalculator


class TestOrbitalEngine(unittest.TestCase):
    """Tests SGP4 propagation accuracy, topocentric coordinate transforms, and pass predictions."""

    def setUp(self):
        iss_tle = SAMPLE_TLES[25544]
        self.engine = SGP4Engine(iss_tle["line1"], iss_tle["line2"], name="ISS")
        self.dt = datetime(2024, 3, 29, 12, 0, 0, tzinfo=timezone.utc)

    def test_geodetic_position(self):
        """Tests geodetic coordinates calculation."""
        pos = self.engine.get_geodetic_position(self.dt)
        self.assertNotIn("error", pos)
        self.assertTrue(-90.0 <= pos["latitude"] <= 90.0)
        self.assertTrue(-180.0 <= pos["longitude"] <= 180.0)
        self.assertTrue(350.0 <= pos["altitude_km"] <= 450.0)
        self.assertTrue(7.0 <= pos["velocity_km_s"] <= 8.0)

    def test_topocentric_coordinates(self):
        """Tests Azimuth, Elevation, Range calculations."""
        topo = self.engine.get_topocentric_coordinates(
            self.dt, obs_lat=44.4268, obs_lon=26.1025, obs_alt_m=75.0
        )
        self.assertTrue(0.0 <= topo["azimuth_deg"] <= 360.0)
        self.assertTrue(-90.0 <= topo["elevation_deg"] <= 90.0)
        self.assertTrue(topo["range_km"] > 0)

    def test_solar_calculator(self):
        """Tests solar elevation and sub-solar calculation."""
        dec, sub_lon = SolarCalculator.get_solar_subpoint(self.dt)
        self.assertTrue(-25.0 <= dec <= 25.0)
        self.assertTrue(-180.0 <= sub_lon <= 180.0)

        # Solar elevation at noon near sub-solar point should be high
        elev = SolarCalculator.get_solar_elevation(dec, sub_lon, self.dt)
        self.assertTrue(elev > 80.0)

    def test_pass_predictor(self):
        """Tests upcoming pass prediction for Bucharest."""
        predictor = PassPredictor(self.engine)
        passes = predictor.predict_passes(
            obs_lat=44.4268,
            obs_lon=26.1025,
            obs_alt_m=75.0,
            start_dt=self.dt,
            duration_days=3.0,
            min_elevation_deg=10.0,
        )
        self.assertIsInstance(passes, list)
        self.assertTrue(len(passes) > 0, "Should find at least 1 pass in 3 days for ISS")

        p0 = passes[0]
        self.assertIn("aos_time_utc", p0)
        self.assertIn("max_elevation_deg", p0)
        self.assertTrue(p0["max_elevation_deg"] >= 10.0)


class TestOrbitalAccuracyVsSkyfield(unittest.TestCase):
    """Cross-checks the orbital engine against Skyfield (independent SGP4 + IAU frame implementation)."""

    OBS = (44.4268, 26.1025, 75.0)

    @classmethod
    def setUpClass(cls):
        from skyfield.api import load, EarthSatellite, wgs84

        cls.wgs84 = wgs84
        cls.ts = load.timescale()
        iss_tle = SAMPLE_TLES[25544]
        cls.engine = SGP4Engine(iss_tle["line1"], iss_tle["line2"], name="ISS")
        cls.sat = EarthSatellite(iss_tle["line1"], iss_tle["line2"], "ISS", cls.ts)
        cls.observer = wgs84.latlon(*cls.OBS)
        cls.start = datetime(2024, 3, 29, 12, 0, 0, tzinfo=timezone.utc)

    def test_geodetic_and_topocentric_match_skyfield(self):
        """Sub-satellite point and Az/El must match at every hour of day (GMST must rotate with Earth)."""
        for hour in range(0, 24, 3):
            dt = self.start + timedelta(hours=hour, minutes=7)
            t = self.ts.from_datetime(dt)
            ref = self.wgs84.geographic_position_of(self.sat.at(t))
            pos = self.engine.get_geodetic_position(dt)
            dlon = (pos["longitude"] - ref.longitude.degrees + 180.0) % 360.0 - 180.0
            self.assertAlmostEqual(pos["latitude"], ref.latitude.degrees, delta=0.01)
            self.assertLess(abs(dlon), 0.01, f"longitude off by {dlon:.3f} deg at {dt}")
            self.assertAlmostEqual(pos["altitude_km"], ref.elevation.km, delta=0.1)

            topo = self.engine.get_topocentric_coordinates(dt, *self.OBS)
            alt, az, dist = (self.sat - self.observer).at(t).altaz()
            daz = (topo["azimuth_deg"] - az.degrees + 180.0) % 360.0 - 180.0
            self.assertAlmostEqual(topo["elevation_deg"], alt.degrees, delta=0.05)
            self.assertLess(abs(daz), 0.1)
            self.assertAlmostEqual(topo["range_km"], dist.km, delta=0.5)

    def test_non_utc_aware_datetime_is_same_instant(self):
        """A timezone-aware non-UTC datetime must be converted to UTC, not reinterpreted."""
        dt_utc = self.start + timedelta(minutes=30)
        dt_local = dt_utc.astimezone(timezone(timedelta(hours=2)))
        self.assertEqual(
            self.engine.get_geodetic_position(dt_utc)["longitude"],
            self.engine.get_geodetic_position(dt_local)["longitude"],
        )
        self.assertEqual(
            SolarCalculator.get_solar_subpoint(dt_utc), SolarCalculator.get_solar_subpoint(dt_local)
        )

    def test_pass_times_match_skyfield_events(self):
        """AOS/TCA/LOS and max elevation must match Skyfield's root-found events within seconds."""
        end = self.start + timedelta(days=2)
        passes = PassPredictor(self.engine).predict_passes(
            *self.OBS, start_dt=self.start, duration_days=2.0, min_elevation_deg=10.0
        )
        times, events = self.sat.find_events(
            self.observer, self.ts.from_datetime(self.start), self.ts.from_datetime(end), altitude_degrees=0.0
        )
        ref_passes, cur = [], {}
        for t, e in zip(times, events):
            if e == 0:
                cur = {"aos": t.utc_datetime()}
            elif e == 1 and cur:
                cur["tca"] = t.utc_datetime()
                cur["el"] = (self.sat - self.observer).at(t).altaz()[0].degrees
            elif e == 2 and "tca" in cur:
                cur["los"] = t.utc_datetime()
                ref_passes.append(cur)
                cur = {}
        ref_passes = [r for r in ref_passes if r["el"] >= 10.0]

        self.assertGreater(len(ref_passes), 0)
        self.assertEqual(len(passes), len(ref_passes))

        def parse(s):
            return datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)

        for mine, ref in zip(passes, ref_passes):
            self.assertLess(abs((parse(mine["aos_time_utc"]) - ref["aos"]).total_seconds()), 2.0)
            self.assertLess(abs((parse(mine["tca_time_utc"]) - ref["tca"]).total_seconds()), 2.0)
            self.assertLess(abs((parse(mine["los_time_utc"]) - ref["los"]).total_seconds()), 2.0)
            self.assertAlmostEqual(mine["max_elevation_deg"], ref["el"], delta=0.1)


class _ScriptedEngine:
    """Fake engine returning scripted elevations per minute offset from T0 (for pass-segmentation edge cases)."""

    name = "FAKE"
    T0 = datetime(2026, 6, 1, tzinfo=timezone.utc)

    def __init__(self, elevation_by_minute, failing_minutes=()):
        self.elevation_by_minute = elevation_by_minute
        self.failing_minutes = set(failing_minutes)

    def _el(self, dt):
        minutes = (dt - self.T0).total_seconds() / 60.0
        lo = int(minutes // 1)
        e0 = self.elevation_by_minute.get(lo, -10.0)
        e1 = self.elevation_by_minute.get(lo + 1, -10.0)
        return e0 + (e1 - e0) * (minutes - lo)

    def get_elevation_deg(self, dt, *args):
        return self._el(dt)

    def get_topocentric_coordinates(self, dt, *args):
        minutes = (dt - self.T0).total_seconds() / 60.0
        if dt.second and int(minutes) in self.failing_minutes:
            return {"azimuth_deg": 0.0, "elevation_deg": -90.0, "range_km": 0.0}
        return {
            "azimuth_deg": 90.0, "elevation_deg": round(self._el(dt), 2), "range_km": 1000.0,
            "sat_lat": 0.0, "sat_lon": 0.0, "sat_alt_km": 400.0,
        }


class TestPassSegmentation(unittest.TestCase):
    """Edge cases in pass detection that previously merged passes or crashed."""

    def test_single_sample_pass_does_not_merge_into_next_pass(self):
        engine = _ScriptedEngine({5: 1.0, 100: 5.0, 101: 30.0, 102: 5.0})
        passes = PassPredictor(engine).predict_passes(
            0.0, 0.0, 0.0, start_dt=_ScriptedEngine.T0, duration_days=0.1, min_elevation_deg=10.0
        )
        self.assertEqual(len(passes), 1)
        aos = datetime.strptime(passes[0]["aos_time_utc"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        # Elevation is linearly scripted from -10 deg at minute 99 to 5 deg at minute 100 -> crosses 0 at 01:39:40
        self.assertLess(abs((aos - datetime(2026, 6, 1, 1, 39, 40, tzinfo=timezone.utc)).total_seconds()), 2.0)
        self.assertLess(passes[0]["duration_seconds"], 4 * 60)

    def test_propagation_failure_inside_pass_does_not_crash(self):
        engine = _ScriptedEngine({1: 20.0, 2: 20.0, 3: 20.0}, failing_minutes=(1, 2))
        passes = PassPredictor(engine).predict_passes(
            0.0, 0.0, 0.0, start_dt=_ScriptedEngine.T0, duration_days=0.01, min_elevation_deg=10.0
        )
        self.assertEqual(len(passes), 1)
        self.assertTrue(all("time_utc" in p for p in passes[0]["trajectory"]))


if __name__ == "__main__":
    unittest.main()
