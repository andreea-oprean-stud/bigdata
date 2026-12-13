"""
Satellite Pass Prediction Engine.
Computes upcoming satellite passes over an observer location,
with high-precision Acquisition of Signal (AOS), Time of Closest Approach (TCA),
Loss of Signal (LOS), compass trajectories, and optical visibility determination.
"""

import math
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Any, Optional, Tuple

from scipy.optimize import brentq, minimize_scalar

from src.orbital_engine.sgp4_engine import SGP4Engine, to_utc
from src.orbital_engine.solar_calculator import SolarCalculator

TRAJECTORY_STEP_SEC = 15
# Caps sky-chart samples for very long passes (e.g. GEO objects that never set)
MAX_TRAJECTORY_SAMPLES = 360


def azimuth_to_compass(az_deg: float) -> str:
    """Converts azimuth degrees (0-360) to 16-point compass direction."""
    directions = [
        "N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE",
        "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"
    ]
    idx = int((az_deg + 11.25) / 22.5) % 16
    return directions[idx]


class PassPredictor:
    """Predicts upcoming satellite passes for a ground observer."""

    def __init__(self, engine: SGP4Engine):
        self.engine = engine

    def predict_passes(
        self,
        obs_lat: float,
        obs_lon: float,
        obs_alt_m: float = 0.0,
        start_dt: Optional[datetime] = None,
        duration_days: float = 3.0,
        min_elevation_deg: float = 10.0,
        coarse_step_sec: int = 60,
    ) -> List[Dict[str, Any]]:
        """
        Calculates all passes above `min_elevation_deg` within `duration_days` from `start_dt`.
        """
        if start_dt is None:
            start_dt = datetime.now(timezone.utc)
        else:
            start_dt = to_utc(start_dt)

        total_seconds = int(duration_days * 86400)
        passes: List[Dict[str, Any]] = []

        in_pass = False
        aos_inside_window = False
        current_pass_points: List[Dict[str, Any]] = []
        pass_index = 1

        t = start_dt
        end_dt = start_dt + timedelta(seconds=total_seconds)

        while t <= end_dt:
            topo = self.engine.get_topocentric_coordinates(t, obs_lat, obs_lon, obs_alt_m)
            el = topo["elevation_deg"]

            if el >= 0.0:
                # Satellite is above physical horizon
                if not in_pass:
                    in_pass = True
                    aos_inside_window = t > start_dt
                sol_info = SolarCalculator.evaluate_pass_visibility(
                    obs_lat, obs_lon, topo["sat_lat"], topo["sat_lon"], topo["sat_alt_km"], t
                )
                current_pass_points.append({
                    "dt": t,
                    "elevation": el,
                    "azimuth": topo["azimuth_deg"],
                    "range_km": topo["range_km"],
                    "sat_lat": topo["sat_lat"],
                    "sat_lon": topo["sat_lon"],
                    "sat_alt_km": topo["sat_alt_km"],
                    **sol_info,
                })
            elif in_pass:
                # Pass completed (any number of samples) -> always close it so it never merges with the next one
                pass_dict = self._format_pass_record(
                    pass_index, current_pass_points, obs_lat, obs_lon, obs_alt_m,
                    min_elevation_deg=min_elevation_deg,
                    coarse_step_sec=coarse_step_sec,
                    refine_aos=aos_inside_window,
                    refine_los=True,
                )
                if pass_dict is not None:
                    passes.append(pass_dict)
                    pass_index += 1

                in_pass = False
                current_pass_points = []

            # Step forward
            t += timedelta(seconds=coarse_step_sec)

        # Handle edge case where last pass extends beyond end_dt (LOS truncated at window end)
        if in_pass:
            pass_dict = self._format_pass_record(
                pass_index, current_pass_points, obs_lat, obs_lon, obs_alt_m,
                min_elevation_deg=min_elevation_deg,
                coarse_step_sec=coarse_step_sec,
                refine_aos=aos_inside_window,
                refine_los=False,
            )
            if pass_dict is not None:
                passes.append(pass_dict)

        return passes

    def _elevation_at(self, dt: datetime, obs_lat: float, obs_lon: float, obs_alt_m: float) -> float:
        return self.engine.get_elevation_deg(dt, obs_lat, obs_lon, obs_alt_m)

    def _find_horizon_crossing(
        self,
        t_above: datetime,
        t_below: datetime,
        obs_lat: float,
        obs_lon: float,
        obs_alt_m: float,
    ) -> datetime:
        """Root-finds the instant (to ~0.1 s) where elevation crosses 0 deg between two coarse samples."""
        span = (t_below - t_above).total_seconds()

        def f(offset_sec: float) -> float:
            return self._elevation_at(t_above + timedelta(seconds=offset_sec), obs_lat, obs_lon, obs_alt_m)

        f_above, f_below = f(0.0), f(span)
        if f_above < 0.0 or f_below >= 0.0:
            return t_above
        root = brentq(f, min(0.0, span), max(0.0, span), xtol=0.1)
        return t_above + timedelta(seconds=root)

    def _find_culmination(
        self,
        tca_guess: datetime,
        lo_dt: datetime,
        hi_dt: datetime,
        obs_lat: float,
        obs_lon: float,
        obs_alt_m: float,
    ) -> Tuple[datetime, float]:
        """Maximizes elevation (to ~0.1 s) within [lo_dt, hi_dt] around the coarse maximum."""
        best_dt = tca_guess
        best_el = self._elevation_at(tca_guess, obs_lat, obs_lon, obs_alt_m)
        span = (hi_dt - lo_dt).total_seconds()
        if span <= 0.1:
            return best_dt, best_el

        res = minimize_scalar(
            lambda s: -self._elevation_at(lo_dt + timedelta(seconds=s), obs_lat, obs_lon, obs_alt_m),
            bounds=(0.0, span),
            method="bounded",
            options={"xatol": 0.1},
        )
        if res.success and -res.fun > best_el:
            best_dt = lo_dt + timedelta(seconds=float(res.x))
            best_el = float(-res.fun)
        return best_dt, best_el

    def _format_pass_record(
        self,
        pass_id: int,
        points: List[Dict[str, Any]],
        obs_lat: float,
        obs_lon: float,
        obs_alt_m: float,
        min_elevation_deg: float = 0.0,
        coarse_step_sec: int = 60,
        refine_aos: bool = True,
        refine_los: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """
        Refines AOS/TCA/LOS timestamps and generates trajectory representation for a pass.
        Returns None if the refined maximum elevation is below `min_elevation_deg`.
        """
        step = timedelta(seconds=coarse_step_sec)
        max_pt = max(points, key=lambda p: p["elevation"])

        aos_dt: datetime = points[0]["dt"]
        los_dt: datetime = points[-1]["dt"]
        if refine_aos:
            aos_dt = self._find_horizon_crossing(aos_dt, aos_dt - step, obs_lat, obs_lon, obs_alt_m)
        if refine_los:
            los_dt = self._find_horizon_crossing(los_dt, los_dt + step, obs_lat, obs_lon, obs_alt_m)

        fine_tca_dt, fine_max_el = self._find_culmination(
            max_pt["dt"],
            max(aos_dt, max_pt["dt"] - step),
            min(los_dt, max_pt["dt"] + step),
            obs_lat, obs_lon, obs_alt_m,
        )
        if fine_max_el < min_elevation_deg:
            return None

        aos_topo = self.engine.get_topocentric_coordinates(aos_dt, obs_lat, obs_lon, obs_alt_m)
        tca_topo = self.engine.get_topocentric_coordinates(fine_tca_dt, obs_lat, obs_lon, obs_alt_m)
        los_topo = self.engine.get_topocentric_coordinates(los_dt, obs_lat, obs_lon, obs_alt_m)

        if "sat_lat" in tca_topo:
            tca_vis = SolarCalculator.evaluate_pass_visibility(
                obs_lat, obs_lon, tca_topo["sat_lat"], tca_topo["sat_lon"], tca_topo["sat_alt_km"], fine_tca_dt
            )
        else:
            tca_vis = max_pt

        duration_sec = int(round((los_dt - aos_dt).total_seconds()))

        # Trajectory for sky charts every 15s (coarser for very long passes), always including the LOS endpoint
        sample_step_sec = max(TRAJECTORY_STEP_SEC, math.ceil(duration_sec / MAX_TRAJECTORY_SAMPLES))
        trajectory_samples = []
        sample_times = []
        cur_t = aos_dt
        while cur_t < los_dt:
            sample_times.append(cur_t)
            cur_t += timedelta(seconds=sample_step_sec)
        sample_times.append(los_dt)
        for cur_t in sample_times:
            tp = self.engine.get_topocentric_coordinates(cur_t, obs_lat, obs_lon, obs_alt_m)
            if "sat_lat" not in tp:
                # SGP4 propagation failed at this instant (e.g. decayed object) -> skip sample
                continue
            vis = SolarCalculator.evaluate_pass_visibility(
                obs_lat, obs_lon, tp["sat_lat"], tp["sat_lon"], tp["sat_alt_km"], cur_t
            )
            trajectory_samples.append({
                "time_utc": cur_t.strftime("%H:%M:%S"),
                "dt_iso": cur_t.isoformat(),
                "azimuth": tp["azimuth_deg"],
                "elevation": max(0.0, tp["elevation_deg"]),
                "range_km": tp["range_km"],
                "is_visual": vis["is_visually_visible"],
            })

        # Check if pass has any visually visible segment
        is_visual_pass = any(p["is_visually_visible"] for p in points)
        freshness = self.engine.assess_tle_freshness(fine_tca_dt)

        return {
            "pass_id": pass_id,
            "satellite_name": self.engine.name,
            "aos_time_utc": aos_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "tca_time_utc": fine_tca_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "los_time_utc": los_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "duration_minutes": round(duration_sec / 60.0, 1),
            "duration_seconds": duration_sec,
            "max_elevation_deg": round(fine_max_el, 1),
            "start_azimuth_deg": round(aos_topo["azimuth_deg"], 1),
            "start_compass": azimuth_to_compass(aos_topo["azimuth_deg"]),
            "max_azimuth_deg": round(tca_topo["azimuth_deg"], 1),
            "max_compass": azimuth_to_compass(tca_topo["azimuth_deg"]),
            "end_azimuth_deg": round(los_topo["azimuth_deg"], 1),
            "end_compass": azimuth_to_compass(los_topo["azimuth_deg"]),
            "is_visual": is_visual_pass,
            "visibility_type": "Visual Pass (Visible to Naked Eye/Binoculars)" if is_visual_pass else "Radio / Daylight Pass",
            "twilight_condition": tca_vis.get("twilight_category", "Daylight"),
            "solar_elevation_at_max": tca_vis.get("solar_elevation_deg", 0.0),
            # AOS/LOS are clipped to the prediction window when the object was already up / still up
            "aos_truncated": not refine_aos,
            "los_truncated": not refine_los,
            "always_above_horizon": not refine_aos and not refine_los,
            "tle_epoch_utc": freshness["tle_epoch_utc"],
            "tle_age_days": freshness["tle_age_days"],
            "tle_status": freshness["tle_status"],
            "trajectory": trajectory_samples,
        }
