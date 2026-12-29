# Member 2: Orbital Calculations — End-to-End Walkthrough

**Role in the project:** SGP4 propagation, observer coordinates, pass prediction, and validation.
**Code:** `src/orbital_engine/` (`sgp4_engine.py`, `pass_predictor.py`, `solar_calculator.py`) and `src/validation/comparator.py`.

---

## 1. Chronological Schema (end to end)

```mermaid
flowchart TD
    A["1. INPUT<br/>TLE = Two-Line Element set (from Member 1)<br/>+ observer latitude / longitude / altitude"] --> B["2. SGP4Engine.__init__<br/>SGP4 = Simplified General Perturbations 4<br/>Satrec.twoline2rv parses the TLE"]
    B --> C["3. propagate at time t<br/>satrec.sgp4(jd, fr), jd = Julian Day<br/>position + velocity in TEME<br/>(True Equator, Mean Equinox frame)"]
    C --> D["4. TEME to ECEF<br/>ECEF = Earth-Centered, Earth-Fixed<br/>rotate by GMST = Greenwich Mean Sidereal Time"]
    D --> E["5. get_geodetic_position<br/>Bowring method on the WGS84 ellipsoid<br/>WGS84 = World Geodetic System 1984<br/>latitude, longitude, altitude, velocity, footprint"]
    D --> F["6. get_topocentric_coordinates<br/>observer ECEF, range vector, ENU<br/>ENU = East-North-Up local frame<br/>azimuth, elevation, slant range"]
    E --> G["7. compute_ground_track<br/>positions every N seconds, for the map"]
    F --> H["8. PassPredictor.predict_passes<br/>scan the time window every 60 s<br/>elevation >= 0 deg opens a pass"]
    H --> I["9. _format_pass_record<br/>AOS = Acquisition of Signal<br/>TCA = Time of Closest Approach (refined to 5 s)<br/>LOS = Loss of Signal<br/>compass directions, 15 s trajectory"]
    E --> J["10. SolarCalculator<br/>solar elevation + is the satellite sunlit?"]
    J --> I
    I --> K["11. Visual pass or Radio pass<br/>Sun <= -6 deg AND satellite sunlit"]
    K --> L["12. OrbitalValidator<br/>compare with N2YO<br/>MAE = Mean Absolute Error<br/>on lat / lon / alt / azimuth / elevation"]
    L --> M["13. OUTPUT to Member 4<br/>Streamlit tabs: telemetry, sky radar, validation"]
    G --> M
    K --> M
```

### Same flow, as a timeline

| Step | What happens | Function | Output |
|---|---|---|---|
| 1 | Receive the TLE (Two-Line Element set) and the observer location | — | 2 text lines, lat/lon/alt |
| 2 | Build the SGP4 (Simplified General Perturbations 4) model, reject invalid TLEs | `SGP4Engine.__init__` | `Satrec` object |
| 3 | Propagate the orbit to time *t* | `propagate_teme`, `_datetime_to_jday` | position (km), velocity (km/s) in TEME (True Equator, Mean Equinox) |
| 4 | Rotate with the Earth | `_gmst_radians` (GMST = Greenwich Mean Sidereal Time) | ECEF (Earth-Centered, Earth-Fixed) vector |
| 5 | Sub-satellite point | `get_geodetic_position` | lat, lon, altitude, speed, footprint |
| 6 | View from the observer | `get_topocentric_coordinates` | azimuth, elevation, slant range (ENU = East-North-Up) |
| 7 | Orbit path for maps | `compute_ground_track` | list of (time, lat, lon, alt) |
| 8 | Scan the time window | `predict_passes` | raw pass segments |
| 9 | Refine and describe each pass | `_format_pass_record`, `azimuth_to_compass` | AOS (Acquisition of Signal), TCA (Time of Closest Approach), LOS (Loss of Signal), duration, compass, trajectory |
| 10 | Lighting conditions | `get_solar_elevation`, `is_satellite_sunlit` | solar elevation, sunlit flag |
| 11 | Classify visibility | `evaluate_pass_visibility` | Visual or Radio/Daylight |
| 12 | Check against a reference | `validate_satellite_positions` | MAE (Mean Absolute Error) metrics, pass/fail |
| 13 | Deliver to the dashboard | used in `app.py` | tabs 1, 2 and 6 |

### Coordinate frames used

```
TEME (True Equator, Mean Equinox)
  --(rotate by GMST, Greenwich Mean Sidereal Time)-->
ECEF (Earth-Centered, Earth-Fixed)
  --(Bowring method, WGS84 ellipsoid)-->  latitude / longitude / altitude
  |
  +--(subtract observer, rotate)-->
ENU (East-North-Up)  -->  azimuth / elevation / slant range
```

### Abbreviations

| Abbreviation | Full name |
|---|---|
| TLE | Two-Line Element set |
| SGP4 | Simplified General Perturbations 4 |
| TEME | True Equator, Mean Equinox (inertial frame) |
| ECEF | Earth-Centered, Earth-Fixed (rotating frame) |
| ENU | East-North-Up (local observer frame) |
| GMST | Greenwich Mean Sidereal Time |
| WGS84 | World Geodetic System 1984 (Earth ellipsoid model) |
| JD | Julian Day |
| AOS | Acquisition of Signal (satellite appears) |
| TCA | Time of Closest Approach (maximum elevation) |
| LOS | Loss of Signal (satellite disappears) |
| MAE | Mean Absolute Error |

---

## 2. Presentation Text

### Opening

### The input: a TLE
Everything starts with a TLE, a *Two-Line Element set*. It is two lines of text that describe an orbit: inclination, eccentricity, mean motion, drag and the epoch. Member 1 collects these from CelesTrak. A TLE is not a position. It is a recipe for computing one.

### Step 1: SGP4 propagation
To use that recipe I use SGP4, *Simplified General Perturbations 4*. In `sgp4_engine.py` the `SGP4Engine` class loads the TLE and rejects it if it is invalid. For any time we choose, SGP4 returns the satellite's position and velocity. It accounts for Earth's oblateness, atmospheric drag, and the pull of the Sun and the Moon. The result is in a frame called TEME, which is fixed relative to the stars, not to the Earth.

### Step 2: From space to the map
The Earth rotates under the satellite, so I rotate the vector by the sidereal angle, GMST, to get ECEF coordinates, which are fixed to the Earth. Then I use Bowring's iterative method on the WGS84 ellipsoid to obtain latitude, longitude and altitude. For the ISS, that gives about 420 to 440 kilometres and about 7.6 kilometres per second. I also compute the footprint, the circle on the ground from which the satellite is above the horizon. A ground-track function repeats this every minute, and that is the line drawn on the map.

### Step 3: The observer's point of view
Latitude and longitude are not what a person looks up at. So I convert the observer's position to ECEF, subtract it from the satellite's position, and rotate the result into a local East-North-Up frame. From that I get three numbers:
- **Azimuth**, the compass direction.
- **Elevation**, the height above the horizon.
- **Slant range**, the straight-line distance.

### Step 4: Pass prediction
In `pass_predictor.py` I scan the time window, by default three days, in 60-second steps. When the elevation rises above zero, a pass begins. When it drops below zero, the pass ends. I keep it only if its maximum passes a threshold, by default 10 degrees. The three key moments are:
- **AOS**, acquisition of signal, when the satellite appears.
- **TCA**, time of closest approach, which I refine to 5-second resolution.
- **LOS**, loss of signal, when it disappears.

I also add compass directions such as *NW to SE* and a trajectory every 15 seconds, which Member 4 uses for the sky radar. As a test, I ran the ISS over Bucharest and found 57 passes above the horizon in ten days.

### Step 5: Can you actually see it?
A pass is not always visible. In `solar_calculator.py` I compute the Sun's position and the observer's twilight state. I also check whether the satellite is in sunlight or in Earth's shadow. A pass is **visual** only if the Sun is at least 6 degrees below the horizon **and** the satellite is illuminated. Otherwise it is a **radio or daylight pass**. This is why you can see the ISS at dusk but not at noon.

### Step 6: Validation
Finally, `comparator.py` compares our local results with N2YO, an independent service. It computes the mean absolute error for latitude, longitude, altitude, azimuth and elevation. Validation passes if the latitude error is under 0.1 degrees and the altitude error is under 2 kilometres.

### Honest limitations
Without an N2YO API key, the reference is simulated. So in that mode the check is not an independent validation, and we say so clearly. AOS and LOS have one-minute resolution. The Earth's shadow is modelled as a cylinder, and the Sun's position is approximate to about 0.2 degrees. A natural next step is an independent check with Skyfield or published SGP4 test vectors.

### Closing
In short: **TLE in, SGP4 propagation, coordinate transforms, passes with AOS, TCA and LOS, a visibility verdict, and validation.** Member 4 plugs all of it into the dashboard. Thank you.

---

## 3. Background Information: Member 2's Part Explained

Formulas are only named here, not derived.

### 3.1 The input: the TLE (Two-Line Element set)
- A TLE is a standard text format published by NORAD (North American Aerospace Defense Command) and distributed by CelesTrak. It has 2 lines of 69 characters.
- **Line 1** holds the satellite catalog number, the classification, the international designator, the **epoch** (the date the elements are valid for), the drag term (B*) and the element-set number.
- **Line 2** holds the **orbital elements**: inclination, right ascension of the ascending node (RAAN), eccentricity, argument of perigee, mean anomaly and mean motion (revolutions per day).
- Both lines end with a checksum digit. Member 1 verifies it, and `SGP4Engine` also rejects TLEs that SGP4 cannot initialise.
- A TLE is only accurate near its epoch. For low orbits like the ISS, the error grows by roughly a kilometre or more per day, so TLEs should be refreshed often.

### 3.2 SGP4 propagation
- SGP4 is an analytical model, not a numerical integrator. It computes the state directly at any time offset from the epoch, so it is very fast. This is why scanning days of time in 1-minute steps is practical.
- It models the main perturbations of a perfectly spherical, vacuum Kepler orbit:
  - Earth oblateness, through the zonal harmonics **J2, J3, J4** (the Earth's equatorial bulge makes the orbit plane precess).
  - Atmospheric drag, through the **B\*** drag term.
  - Lunar and solar gravity, for deep-space objects (this variant is often called SDP4).
- The output frame is **TEME**. It is the frame in which TLE data is defined, so it must be converted before it can be compared with positions on the ground.
- **Time system:** SGP4 takes a **Julian Day** (a continuous day count) split into a whole part and a fraction, to keep numerical precision. The code uses UTC.

### 3.3 Coordinate systems and transformations
| Frame | Fixed to | Used for |
|---|---|---|
| TEME | the stars (inertial) | raw SGP4 output |
| ECEF | the rotating Earth | converting to latitude/longitude, observer geometry |
| Geodetic (WGS84) | the Earth ellipsoid | latitude, longitude, altitude |
| ENU (topocentric) | the observer's local horizon | azimuth, elevation, range |

Formulas and methods used (named only):
- **GMST polynomial (IAU 1982)** gives the Earth's rotation angle, used for the TEME → ECEF rotation about the Z axis.
- **Bowring's iterative method** converts ECEF to geodetic latitude and altitude on the **WGS84** ellipsoid (equatorial radius 6378.137 km, flattening 1/298.257223563).
- **Prime-vertical radius of curvature (N)** and **first eccentricity squared (e²)** are used for both the observer and the satellite.
- **ENU rotation matrix** turns the observer-to-satellite vector into East, North and Up components.
- **Azimuth = atan2(East, North)**, **Elevation = asin(Up / range)**, **Slant range = vector length**.
- **Footprint radius = R · arccos(R / (R + altitude))** gives the ground area from which the satellite is above the horizon.

### 3.4 Observer-centred quantities
- **Azimuth:** compass bearing, 0° = North, 90° = East, measured clockwise.
- **Elevation:** angle above the horizon. 0° is the horizon and 90° is directly overhead.
- **Slant range:** straight-line distance to the satellite. It is smallest at the point of maximum elevation.
- **Minimum elevation threshold:** real passes below about 10° are usually hidden by buildings, trees and atmosphere, which is why 10° is the default.

### 3.5 Pass prediction
- A pass is a continuous interval in which the satellite is above the horizon.
- **AOS** (Acquisition of Signal) is the first moment of the interval, **LOS** (Loss of Signal) is the last, and **TCA** (Time of Closest Approach) is the moment of maximum elevation.
- The algorithm is a **time-stepping scan**: sample the elevation every 60 s, detect the sign change at 0°, group the samples, then refine TCA with 5-second sampling. Its resolution is therefore about ±1 minute for AOS and LOS.
- **Why passes come in groups:** the ISS orbit is inclined 51.6°. As the Earth rotates, the ground track shifts west by about 22.5° each orbit (about 90 minutes). A location sees several passes over a few days, then none for a while. This is why our test run for Bucharest found no passes for the first several days.
- Each pass also gets a 16-point **compass direction** for the start, maximum and end (e.g. NW → SE).

### 3.6 Visibility: visual pass vs. radio pass
A satellite is only visible to the eye when it reflects sunlight against a dark sky. Two conditions must hold:
1. **The observer is in twilight or night:** the Sun is at most 6° below the horizon (solar elevation ≤ −6°).
2. **The satellite is sunlit:** it is not inside the Earth's shadow.

- **Twilight categories:** civil (0° to −6°), nautical (−6° to −12°), astronomical (−12° to −18°) and night (below −18°).
- **Solar position:** declination from a cosine approximation, **equation of time** from a sinusoidal approximation, then the sub-solar point and a great-circle (spherical law of cosines) angle to the observer. The accuracy is about 0.2°.
- **Eclipse test:** the Earth's shadow is modelled as a **cylinder** along the Earth-Sun axis. A satellite on the night side is in shadow if its perpendicular distance to that axis is smaller than the Earth's radius.
- **Why the ISS is visible at dusk or dawn:** the ground is already dark but the satellite, at about 400 km, is still in sunlight. At midnight it is often in Earth's shadow, and at noon the sky is too bright.
- A pass that fails these conditions is a **radio / daylight pass**. It can still be used for radio contact.

### 3.7 Validation
- **Goal:** show that our implementation agrees with an independent reference.
- **Reference used:** the N2YO REST API (live position and pass endpoints), which requires a free API key.
- **Metrics:** **MAE** (Mean Absolute Error) for latitude, longitude, altitude, azimuth and elevation. Azimuth differences are wrapped around 360°.
- **Acceptance criteria:** latitude MAE < 0.1° and altitude MAE < 2 km.
- **Error sources to be aware of:** a different TLE epoch at the reference, a timing offset (at about 7.6 km/s, one second is about 7.6 km), the simplified GMST, and ignoring polar motion.
- **Without an API key:** the reference is simulated by adding small random noise to the local result. That check is circular and cannot prove accuracy. An independent library such as Skyfield, or the published SGP4 test vectors, would give a real check.

### 3.8 Accuracy and assumptions summary
| Item | Assumption or approximation | Effect |
|---|---|---|
| TLE age | accuracy degrades away from the epoch | km-level error after days |
| GMST | simplified, no precession/nutation, UT1 ≈ UTC | small position error (tens of metres) |
| Polar motion | ignored | small |
| Sun position | low-precision formulas | about 0.2° |
| Earth's shadow | cylinder, no penumbra | eclipse timing off by seconds |
| Pass time step | 60 s scan | AOS/LOS about ±1 min, TCA refined to 5 s |
| Visual pass flag | true if any sample in the pass is visible | may mark partly visible passes as visual |

---

## 4. Quick Q&A Cheat Sheet

| Question | Short answer |
|---|---|
| Why SGP4? | It is the standard model for TLE data, and it includes the main perturbations. |
| What is a TLE? | Two text lines with orbital elements and an epoch. They get stale after days or weeks. |
| TEME vs ECEF? | TEME is inertial and ECEF rotates with the Earth. GMST converts between them. |
| Why −6°? | Civil twilight ends at −6°, when the sky is dark enough to see a lit satellite. |
| Why can a pass be "radio only"? | The satellite is in daylight at the observer, or in the Earth's shadow. |
| How accurate is it? | The geometry is accurate to a fraction of a degree. SGP4 itself is accurate to about 1 km near the TLE epoch. |
| What is the validation weakness? | Without an N2YO key the reference is simulated. |
| Why did the ISS show no passes at first? | The TLE was old and the ISS orbit plane had not yet crossed over Bucharest. The next passes started on 19 Dec. |
