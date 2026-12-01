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

    def assess_tle_freshness(self, at_dt=None):
        return {"tle_epoch_utc": "2026-06-01 00:00:00", "tle_age_days": 0.0, "tle_status": "FRESH"}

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


class TestSolarEphemeris(unittest.TestCase):
    """Sub-solar point must track the true Sun (equinoxes/solstices), not a day-of-year cosine."""

    # (UTC instant of 2024 equinox/solstice, true solar declination)
    EVENTS = [
        (datetime(2024, 3, 20, 3, 6, tzinfo=timezone.utc), 0.0),
        (datetime(2024, 6, 20, 20, 51, tzinfo=timezone.utc), 23.436),
        (datetime(2024, 9, 22, 12, 44, tzinfo=timezone.utc), 0.0),
        (datetime(2024, 12, 21, 9, 20, tzinfo=timezone.utc), -23.436),
    ]

    def test_declination_at_equinoxes_and_solstices(self):
        for dt, expected_dec in self.EVENTS:
            dec, _ = SolarCalculator.get_solar_subpoint(dt)
            self.assertAlmostEqual(dec, expected_dec, delta=0.05, msg=f"declination at {dt}")

    def test_subsolar_longitude_at_march_equinox(self):
        """At the March equinox the Sun's RA is 0h, so the sub-solar longitude equals -GMST."""
        from skyfield.api import load

        dt = self.EVENTS[0][0]
        gmst_deg = load.timescale().from_datetime(dt).gmst * 15.0
        expected_lon = (-gmst_deg + 180.0) % 360.0 - 180.0
        _, lon = SolarCalculator.get_solar_subpoint(dt)
        self.assertLess(abs((lon - expected_lon + 180.0) % 360.0 - 180.0), 0.1)


class TestTleFreshness(unittest.TestCase):
    """TLE age detection with orbit-dependent thresholds."""

    def setUp(self):
        iss = SAMPLE_TLES[25544]
        geo = SAMPLE_TLES[41866]
        self.leo = SGP4Engine(iss["line1"], iss["line2"], name="ISS")
        self.geo = SGP4Engine(geo["line1"], geo["line2"], name="GOES 16")

    def test_epoch_matches_tle_epoch_field(self):
        # ISS line 1 epoch field: 24089.51680556 -> 2024 day 89.51680556
        expected = datetime(2024, 1, 1, tzinfo=timezone.utc) + timedelta(days=88.51680556)
        self.assertLess(abs((self.leo.tle_epoch - expected).total_seconds()), 0.01)

    def test_leo_and_geo_thresholds(self):
        epoch = self.leo.tle_epoch
        self.assertEqual(self.leo.orbit_class, "LEO")
        self.assertEqual(self.geo.orbit_class, "NON_LEO")
        self.assertEqual(self.leo.assess_tle_freshness(epoch + timedelta(days=1))["tle_status"], "FRESH")
        self.assertEqual(self.leo.assess_tle_freshness(epoch + timedelta(days=5))["tle_status"], "AGING")
        self.assertEqual(self.leo.assess_tle_freshness(epoch - timedelta(days=10))["tle_status"], "STALE")
        self.assertIsNotNone(self.leo.assess_tle_freshness(epoch + timedelta(days=10))["tle_warning"])
        self.assertEqual(self.geo.assess_tle_freshness(self.geo.tle_epoch + timedelta(days=10))["tle_status"], "FRESH")

    def test_pass_records_carry_tle_age(self):
        passes = PassPredictor(self.leo).predict_passes(
            44.4268, 26.1025, 75.0, start_dt=self.leo.tle_epoch + timedelta(days=5), duration_days=1.0
        )
        self.assertGreater(len(passes), 0)
        for p in passes:
            self.assertEqual(p["tle_status"], "AGING")
            self.assertGreater(p["tle_age_days"], 5.0)


class TestOrbitRegimeClassifier(unittest.TestCase):
    """One classifier for SATCAT cleaning, lake ingestion and the SGP4 engine."""

    def test_regimes(self):
        from src.orbital_engine.orbit_regime import classify_orbit_regime

        cases = {
            (420.0, 415.0): "LEO",          # ISS
            (20300.0, 20100.0): "MEO",      # GPS
            (35800.0, 35770.0): "GEO",      # geostationary
            (36600.0, 36500.0): "GEO",      # GEO graveyard (was HEO in the old SATCAT rule)
            (3400.0, 500.0): "LEO",         # mean altitude < 2000 km (was OTHER in the old SATCAT rule)
            (39800.0, 600.0): "HEO",        # Molniya
            (35900.0, 250.0): "HEO",        # GTO
        }
        for (apogee, perigee), expected in cases.items():
            self.assertEqual(classify_orbit_regime(apogee, perigee), expected, f"apogee={apogee}, perigee={perigee}")
        self.assertEqual(classify_orbit_regime(altitude_km=550.0), "LEO")
        self.assertEqual(classify_orbit_regime(float("nan"), None), "UNKNOWN")

    def test_engine_regime_matches_satcat_cleaning(self):
        from src.data_ingestion.sample_data_loader import get_sample_satcat_df

        satcat = get_sample_satcat_df().set_index("norad_id")["orbit_regime"]
        for norad_id, tle in SAMPLE_TLES.items():
            if norad_id in satcat.index:
                engine = SGP4Engine(tle["line1"], tle["line2"], name=tle["name"])
                self.assertEqual(engine.orbit_regime, satcat[norad_id], tle["name"])


class TestGeostationaryPass(unittest.TestCase):
    """An object that never sets is reported as one window-clipped pass with a bounded trajectory."""

    def test_never_setting_object(self):
        geo = SAMPLE_TLES[41866]
        engine = SGP4Engine(geo["line1"], geo["line2"], name="GOES 16")
        # The bundled GOES 16 element set places the satellite near 94 deg E
        passes = PassPredictor(engine).predict_passes(
            30.0, 94.0, 0.0, start_dt=engine.tle_epoch, duration_days=3.0, min_elevation_deg=10.0
        )
        self.assertEqual(len(passes), 1)
        p = passes[0]
        self.assertTrue(p["always_above_horizon"])
        self.assertTrue(p["aos_truncated"] and p["los_truncated"])
        self.assertLessEqual(len(p["trajectory"]), 400)
        self.assertGreaterEqual(p["duration_minutes"], 3 * 24 * 60 - 1)


if __name__ == "__main__":
    unittest.main()
