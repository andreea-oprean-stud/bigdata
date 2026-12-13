"""
Single source of truth for orbital regime classification (LEO / MEO / GEO / HEO).
Used by SATCAT cleaning, lake ingestion and the SGP4 engine so an object always gets the same regime.
"""

import math
from typing import Optional

ORBIT_REGIMES = ("LEO", "MEO", "GEO", "HEO")
UNKNOWN_REGIME = "UNKNOWN"

LEO_MAX_MEAN_ALT_KM = 2000.0
GEO_MIN_MEAN_ALT_KM = 34000.0
GEO_MAX_MEAN_ALT_KM = 37500.0
# Highly elliptical: large apogee/perigee spread with a low perigee (Molniya, GTO, Tundra-like orbits)
HEO_MIN_APOGEE_PERIGEE_SPREAD_KM = 10000.0
HEO_MAX_PERIGEE_KM = 5000.0


def _valid(value: Optional[float]) -> bool:
    try:
        return value is not None and math.isfinite(float(value)) and float(value) > 0
    except (TypeError, ValueError):
        return False


def classify_orbit_regime(
    apogee_km: Optional[float] = None,
    perigee_km: Optional[float] = None,
    altitude_km: Optional[float] = None,
) -> str:
    """
    Classifies an orbit as LEO, MEO, GEO or HEO.
    Prefers apogee/perigee altitudes (shape of the whole orbit); falls back to an instantaneous
    altitude when they are unknown. Returns 'UNKNOWN' when neither is available.
    """
    if _valid(apogee_km) and _valid(perigee_km):
        apogee, perigee = float(apogee_km), float(perigee_km)
        if (apogee - perigee) > HEO_MIN_APOGEE_PERIGEE_SPREAD_KM and perigee < HEO_MAX_PERIGEE_KM:
            return "HEO"
        mean_alt = 0.5 * (apogee + perigee)
    elif _valid(altitude_km):
        mean_alt = float(altitude_km)
    else:
        return UNKNOWN_REGIME

    if mean_alt < LEO_MAX_MEAN_ALT_KM:
        return "LEO"
    if GEO_MIN_MEAN_ALT_KM <= mean_alt <= GEO_MAX_MEAN_ALT_KM:
        return "GEO"
    if mean_alt > GEO_MAX_MEAN_ALT_KM:
        return "HEO"
    return "MEO"
