"""
Main Streamlit Application: Big Data Platform for Satellite Pass Prediction & Orbital Analytics.
Integrates Data Ingestion, SGP4 Orbital Mechanics, PySpark Parquet Lake, and Interactive Visualizations.
"""

import time
from datetime import datetime, timezone, timedelta
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from streamlit_folium import st_folium
import streamlit.components.v1 as components

from config import (
    POPULAR_SATELLITES,
    OBSERVER_PRESETS,
    CELESTRAK_GROUPS,
    N2YO_API_KEY,
)
from src.data_ingestion import (
    CelesTrakClient,
    N2YOClient,
    DataQualityValidator,
    SAMPLE_TLES,
    get_sample_satcat_df,
)
from src.orbital_engine import SGP4Engine, PassPredictor, SolarCalculator
from src.big_data_pipeline import (
    SparkSessionManager,
    ParquetLakeManager,
    HistoricalOrbitalGenerator,
    SparkOrbitalAnalytics,
    ScalabilityBenchmark,
)
from src.validation import OrbitalValidator
from src.utils import (
    create_3d_globe_visualization,
    create_polar_sky_chart,
    create_pass_elevation_profile,
    create_folium_ground_track_map,
    create_live_leaflet_html_map,
    format_lat_lon,
    haversine_distance_km,
)

# Page configuration
st.set_page_config(
    page_title="Satellite Pass Prediction & Big Data Platform",
    page_icon="🛰️",
    layout="wide",
    initial_sidebar_state="expanded",
    menu_items={
        "Get Help": None,
        "Report a bug": None,
        "About": None,
    },
)

# Custom CSS for modern dark-themed aerospace UI
st.markdown(
    """
    <style>
    /* Hide Deploy button and hamburger menu */
    #MainMenu {visibility: hidden !important; display: none !important;}
    footer {visibility: hidden !important; display: none !important;}
    header {visibility: hidden !important; display: none !important;}
    .stAppDeployButton {visibility: hidden !important; display: none !important;}
    [data-testid="stDeployButton"] {visibility: hidden !important; display: none !important;}
    [data-testid="stToolbar"] {visibility: hidden !important; display: none !important;}
    [data-testid="stHeader"] {visibility: hidden !important; display: none !important;}
    [data-testid="stHeaderActionElements"] {visibility: hidden !important; display: none !important;}
    [data-testid="stSidebarHeader"] {visibility: hidden !important; display: none !important;}
    [data-testid="stSidebarCollapseButton"] {visibility: hidden !important; display: none !important;}
    [data-testid="stLogoSpacer"] {visibility: hidden !important; display: none !important;}
    /* Hide clear cache, toasts, notifications and modal popups */
    [data-testid="stModal"],
    [data-testid="stDialog"],
    div[role="dialog"],
    [data-testid="stToast"],
    .stToast,
    [data-testid="stStatusWidget"],
    .stStatusWidget,
    [data-testid="stNotification"],
    .stNotification {
        display: none !important;
        visibility: hidden !important;
        opacity: 0 !important;
        pointer-events: none !important;
    }
    /* Remove resize handles, elements and cursor */
    [data-testid="stSidebarResizeHandle"],
    [data-testid="stSidebarResizer"],
    [data-testid="stSidebar"] [class*="resize"],
    [data-testid="stSidebar"] [class*="Resizer"],
    [data-testid="stSidebar"] [class*="ResizeHandle"],
    [data-testid="stSidebar"] ~ [class*="resize"],
    [data-testid="stSidebar"] ~ [class*="Resizer"] {
        display: none !important;
        visibility: hidden !important;
        pointer-events: none !important;
        cursor: default !important;
        width: 0px !important;
    }

    *[style*="col-resize"],
    *[style*="ew-resize"],
    *[style*="w-resize"],
    *[style*="e-resize"] {
        cursor: default !important;
        pointer-events: none !important;
    }

    /* Fixed sidebar width and disable resizing */
    [data-testid="stSidebar"],
    section[data-testid="stSidebar"],
    [data-testid="stSidebar"] > div:first-child {
        min-width: 330px !important;
        max-width: 330px !important;
        width: 330px !important;
        cursor: default;
    }

    /* Reduce top padding for main content and sidebar */
    .block-container,
    .stMainBlockContainer,
    [data-testid="stAppViewBlockContainer"],
    .main .block-container {
        padding-top: 1.5rem !important;
        padding-bottom: 2rem !important;
    }

    [data-testid="stSidebar"] .block-container,
    [data-testid="stSidebarContent"],
    .stSidebar .block-container {
        padding-top: 0rem !important;
    }

    [data-testid="stSidebarUserContent"] {
        padding-top: 0rem !important;
    }

    /* Remove horizontal dividers/separators in sidebar */
    [data-testid="stSidebar"] hr {
        display: none !important;
    }

    .main-header {
        font-size: 2.2rem;
        font-weight: 700;
        color: #00f3ff;
        margin-bottom: 0px;
    }
    .sub-header {
        font-size: 1.05rem;
        color: #94a3b8;
        margin-bottom: 20px;
    }
    .metric-card {
        background-color: #1a1f2c;
        border-radius: 8px;
        padding: 15px;
        border: 1px solid #2d3748;
        text-align: center;
    }
    .metric-value {
        font-size: 1.8rem;
        font-weight: bold;
        color: #00f3ff;
    }
    .metric-label {
        font-size: 0.85rem;
        color: #a0aec0;
    }
    .badge-visual {
        background-color: #065f46;
        color: #34d399;
        padding: 4px 8px;
        border-radius: 4px;
        font-weight: 600;
    }
    .badge-radio {
        background-color: #1e3a8a;
        color: #93c5fd;
        padding: 4px 8px;
        border-radius: 4px;
        font-weight: 600;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

# Caching helpers
@st.cache_resource
def get_clients():
    celestrak = CelesTrakClient()
    n2yo = N2YOClient()
    spark_analytics = SparkOrbitalAnalytics()
    lake_mgr = ParquetLakeManager()
    benchmark_runner = ScalabilityBenchmark()
    validator = OrbitalValidator(n2yo_client=n2yo, celestrak_client=celestrak)
    generator = HistoricalOrbitalGenerator()
    return celestrak, n2yo, spark_analytics, lake_mgr, benchmark_runner, validator, generator


celestrak_client, n2yo_client, spark_analytics, lake_mgr, benchmark_runner, validator, generator = get_clients()


# [Member 4 - Dashboard & Integration] Cache Tab 4 Spark SQL aggregations keyed on lake state
# so switching tabs or interacting with other widgets does not re-execute all 4 Spark queries
# and cause the UI to fade/reload on every Streamlit rerun.
@st.cache_data(ttl=300)
def load_tab4_analytics(total_records: int, file_count: int, total_size_mb: float):
    spark_analytics.refresh_view()
    return {
        "dist": spark_analytics.get_regime_and_type_distribution(),
        "debris": spark_analytics.get_debris_altitude_density(bin_size_km=50),
        "fleet": spark_analytics.get_fleet_by_owner(),
        "vel": spark_analytics.get_velocity_vs_altitude_profile(sample_size=2000),
    }


# ---------------- SIDEBAR: OBSERVER & SATELLITE SELECTION ---------------- #
st.sidebar.title("🛰️ Mission Control")

# 1. Observer Location Configuration
st.sidebar.subheader("📍 Observer Location")
observer_mode = st.sidebar.radio("Location Mode", ["Preset City", "Custom Coordinates"], index=0)

if observer_mode == "Preset City":
    selected_city = st.sidebar.selectbox("Select Ground Station", list(OBSERVER_PRESETS.keys()), index=0)
    obs_info = OBSERVER_PRESETS[selected_city]
    obs_lat = obs_info["lat"]
    obs_lon = obs_info["lon"]
    obs_alt = obs_info["alt"]
    obs_name = selected_city
else:
    obs_name = st.sidebar.text_input("Station Name", "My Ground Station")
    obs_lat = st.sidebar.number_input("Latitude (°)", value=44.4268, min_value=-90.0, max_value=90.0, format="%.4f")
    obs_lon = st.sidebar.number_input("Longitude (°)", value=26.1025, min_value=-180.0, max_value=180.0, format="%.4f")
    obs_alt = st.sidebar.number_input("Altitude (m)", value=75.0, min_value=0.0, max_value=9000.0)

st.sidebar.caption(f"Coordinates: {format_lat_lon(obs_lat, obs_lon)} | Alt: {obs_alt:.0f}m")

# 2. Target Satellite Configuration
st.sidebar.subheader("🎯 Target Satellite")
sat_selection_mode = st.sidebar.radio("Satellite Selection", ["Popular Satellites", "NORAD ID / Custom"], index=0)

if sat_selection_mode == "Popular Satellites":
    sat_options = {f"{name} (NORAD {nid})": nid for nid, name in POPULAR_SATELLITES.items()}
    chosen_label = st.sidebar.selectbox("Choose Satellite", list(sat_options.keys()), index=0)
    current_norad_id = sat_options[chosen_label]
else:
    current_norad_id = st.sidebar.number_input("Enter NORAD ID", min_value=1, max_value=99999, value=25544, step=1)

# Fetch TLE for target satellite
with st.sidebar:
    st.subheader("⚙️ System Status")
    n2yo_key_input = st.text_input("N2YO API Key (Optional)", value=n2yo_client.api_key, type="password")
    if n2yo_key_input != n2yo_client.api_key:
        n2yo_client.api_key = n2yo_key_input

    api_badge = "🟢 Live Connected" if n2yo_client.is_configured() else "🟡 SGP4 Offline Engine Mode"
    st.caption(f"API Mode: **{api_badge}**")

    # Spark Data Lake quick stats
    lake_stats = lake_mgr.get_lake_stats()
    st.caption(f"Parquet Lake: **{lake_stats['total_records']:,}** records ({lake_stats['total_size_mb']} MB)")


# Load TLE data
tle_data = celestrak_client.get_tle_by_catnr(int(current_norad_id))
if not tle_data:
    st.error(f"Could not load TLE for NORAD ID {current_norad_id}. Falling back to ISS default.")
    tle_data = SAMPLE_TLES[25544]
    tle_data["norad_id"] = 25544

sat_engine = SGP4Engine(tle_data["line1"], tle_data["line2"], name=tle_data.get("name", f"SAT-{current_norad_id}"))
sat_name = tle_data.get("name", f"SAT-{current_norad_id}")
tle_freshness = sat_engine.assess_tle_freshness()


# ---------------- MAIN HEADER ---------------- #
st.markdown('<div class="main-header">🛰️ Big Data Platform for Satellite Pass Prediction & Orbital Analytics</div>', unsafe_allow_html=True)
st.markdown('<div class="sub-header">Scalable SGP4 Orbital Propagation, Distributed Apache Spark Analytics & Ground Station Pass Tracking</div>', unsafe_allow_html=True)


# ---------------- NAVIGATION TABS ---------------- #
tabs = st.tabs([
    "🛰️ Real-Time Tracking & 3D/2D Orbit",
    "🔭 Pass Predictor & Sky Radar",
    "📚 NORAD SATCAT Explorer",
    "⚡ Spark Big Data Lake & Analytics",
    "🧪 Validation & Reference Engine",
])


# =========================================================================
# TAB 1: REAL-TIME TRACKING & 3D/2D ORBIT
# =========================================================================
with tabs[0]:
    st.subheader(f"Live Telemetry & Orbital Ephemeris: **{sat_name}** (NORAD {current_norad_id})")

    # Isolated lightweight fragment: updates metric cards smoothly every 2s with ZERO map flashing
    @st.fragment(run_every="2s")
    def render_live_metrics_hud():
        now_utc = datetime.now(timezone.utc)
        cur_pos = sat_engine.get_geodetic_position(now_utc)
        cur_topo = sat_engine.get_topocentric_coordinates(now_utc, obs_lat, obs_lon, obs_alt)
        vis_status = SolarCalculator.evaluate_pass_visibility(
            obs_lat, obs_lon, cur_pos["latitude"], cur_pos["longitude"], cur_pos["altitude_km"], now_utc
        )

        c1, c2, c3, c4, c5, c6 = st.columns(6)
        c1.metric("Latitude", f"{cur_pos['latitude']:.2f}°")
        c2.metric("Longitude", f"{cur_pos['longitude']:.2f}°")
        c3.metric("Altitude", f"{cur_pos['altitude_km']:.1f} km")
        c4.metric("Orbital Velocity", f"{cur_pos['velocity_km_s']:.2f} km/s")
        c5.metric("Observer Elevation", f"{cur_topo['elevation_deg']:.1f}°")
        c6.metric("Slant Range", f"{cur_topo['range_km']:.0f} km")

        if vis_status.get("is_visually_visible"):
            status_icon = "✨ Visually Observable"
        elif vis_status.get("solar_elevation_deg", 0) > 0:
            status_icon = "☀️ Observer in Daylight"
        elif vis_status.get("satellite_sunlit"):
            status_icon = "🛰️ Satellite Sunlit (Twilight)"
        else:
            status_icon = "🌑 Satellite In Shadow (Eclipse)"
        st.caption(f"🟢 **Live Telemetry Stream Active** · Current UTC: `{now_utc.strftime('%Y-%m-%d %H:%M:%S UTC')}` · Status: **{status_icon}**")

    render_live_metrics_hud()
    st.markdown("---")

    # Compute high-resolution orbital path for smooth client-side animation
    now_render_time = datetime.now(timezone.utc)
    current_pos = sat_engine.get_geodetic_position(now_render_time)
    track_start = now_render_time - timedelta(minutes=45)
    ground_track = sat_engine.compute_ground_track(track_start, duration_minutes=120, step_seconds=30)

    col_3d, col_2d = st.columns([1, 1])

    with col_3d:
        st.markdown("#### 🌐 3D Space Orbit View")
        globe_fig = create_3d_globe_visualization(
            sat_lat=current_pos["latitude"],
            sat_lon=current_pos["longitude"],
            sat_alt_km=current_pos["altitude_km"],
            sat_name=sat_name,
            ground_track=ground_track,
            obs_lat=obs_lat,
            obs_lon=obs_lon,
            obs_name=obs_name,
        )
        st.plotly_chart(globe_fig, use_container_width=True)

    with col_2d:
        st.markdown("#### 🗺️ 2D Ground Track & Coverage Footprint")
        live_map_html = create_live_leaflet_html_map(
            sat_lat=current_pos["latitude"],
            sat_lon=current_pos["longitude"],
            sat_alt_km=current_pos["altitude_km"],
            sat_name=sat_name,
            footprint_km=current_pos["footprint_radius_km"],
            ground_track=ground_track,
            obs_lat=obs_lat,
            obs_lon=obs_lon,
            obs_name=obs_name,
            height_px=450,
        )
        components.html(live_map_html, height=460)


# =========================================================================
# TAB 2: PASS PREDICTOR & SKY RADAR
# =========================================================================
with tabs[1]:
    st.subheader(f"Upcoming Satellite Pass Predictions for **{obs_name}**")
    st.markdown("Calculates geometric horizon crossing, peak elevation, duration, and optical visibility.")

    pred_c1, pred_c2, pred_c3 = st.columns([1, 1, 1])
    with pred_c1:
        lookahead_days = st.slider("Prediction Horizon (Days)", min_value=1, max_value=7, value=3)
    with pred_c2:
        min_el_threshold = st.slider("Minimum Elevation Threshold (°)", min_value=5, max_value=45, value=10)
    with pred_c3:
        st.write("")
        st.write("")
        calc_button = st.button("🚀 Calculate Upcoming Passes", type="primary", use_container_width=True)

    # Predict passes
    predictor = PassPredictor(sat_engine)
    with st.spinner("Propagating orbital steps and predicting passes..."):
        pass_list = predictor.predict_passes(
            obs_lat=obs_lat,
            obs_lon=obs_lon,
            obs_alt_m=obs_alt,
            duration_days=lookahead_days,
            min_elevation_deg=min_el_threshold,
        )

    if not pass_list:
        st.warning(f"No passes above {min_el_threshold}° elevation found for {sat_name} in the next {lookahead_days} days.")
    else:
        st.success(f"Found **{len(pass_list)}** upcoming passes for **{sat_name}** over **{obs_name}**!")
        if any(p["always_above_horizon"] for p in pass_list):
            st.info(f"{sat_name} stays above the horizon for the whole prediction window (geostationary-like orbit).")

        # Summary Table
        table_rows = []
        for p in pass_list:
            table_rows.append({
                "Pass #": p["pass_id"],
                "Start Time (UTC)": p["aos_time_utc"],
                "Max Elevation Time (UTC)": p["tca_time_utc"],
                "End Time (UTC)": p["los_time_utc"],
                "Max El (°)": f"{p['max_elevation_deg']:.1f}°",
                "Duration": f"{p['duration_minutes']} min",
                "Trajectory (Rise → Set)": f"{p['start_compass']} ({p['start_azimuth_deg']}°) → {p['end_compass']} ({p['end_azimuth_deg']}°)",
                "Type": "✨ Visual (Visible)" if p["is_visual"] else "📻 Radio / Day",
                "TLE": f"{p['tle_status']} ({p['tle_age_days']} d)",
            })
        st.dataframe(pd.DataFrame(table_rows), use_container_width=True)

        st.markdown("---")
        st.subheader("🔍 Detailed Pass Sky Radar & Elevation Profile")

        pass_options = {f"Pass #{p['pass_id']}: {p['aos_time_utc']} (Max: {p['max_elevation_deg']}° - {p['visibility_type']})": idx for idx, p in enumerate(pass_list)}
        selected_pass_label = st.selectbox("Select Pass to Inspect", list(pass_options.keys()))
        selected_pass = pass_list[pass_options[selected_pass_label]]

        col_radar, col_elev = st.columns([1, 1])

        with col_radar:
            radar_fig = create_polar_sky_chart(
                trajectory_points=selected_pass["trajectory"],
                sat_name=sat_name,
                max_el=selected_pass["max_elevation_deg"],
                start_time=selected_pass["aos_time_utc"],
            )
            st.plotly_chart(radar_fig, use_container_width=True)

        with col_elev:
            elev_fig = create_pass_elevation_profile(
                trajectory_points=selected_pass["trajectory"],
                sat_name=sat_name,
            )
            st.plotly_chart(elev_fig, use_container_width=True)

            # Details card
            st.markdown(
                f"""
                <div class="metric-card" style="text-align: left;">
                    <b>Pass Details:</b><br>
                    • <b>Acquisition of Signal (Rise):</b> {selected_pass['aos_time_utc']} UTC at {selected_pass['start_compass']} ({selected_pass['start_azimuth_deg']}° Azimuth)<br>
                    • <b>Maximum Culmination (TCA):</b> {selected_pass['tca_time_utc']} UTC at {selected_pass['max_elevation_deg']}° Elevation ({selected_pass['max_compass']})<br>
                    • <b>Loss of Signal (Set):</b> {selected_pass['los_time_utc']} UTC at {selected_pass['end_compass']} ({selected_pass['end_azimuth_deg']}° Azimuth)<br>
                    • <b>Duration:</b> {selected_pass['duration_seconds']} seconds ({selected_pass['duration_minutes']} minutes)<br>
                    • <b>Lighting / Observer Condition:</b> {selected_pass['twilight_condition']}<br>
                    • <b>Classification:</b> {selected_pass['visibility_type']}
                </div>
                """,
                unsafe_allow_html=True,
            )


# =========================================================================
# TAB 3: NORAD SATCAT EXPLORER
# =========================================================================
with tabs[2]:
    st.subheader("📚 CelesTrak SATCAT & TLE Catalog Explorer")
    st.markdown("Explore catalog metadata, filter active satellites vs space debris, and validate TLE checksums.")

    satcat_df = celestrak_client.get_satcat_catalog()

    f_col1, f_col2, f_col3, f_col4 = st.columns(4)
    with f_col1:
        type_filter = st.multiselect(
            "Object Type",
            options=sorted(list(satcat_df["object_type"].unique())),
            default=list(satcat_df["object_type"].unique()),
        )
    with f_col2:
        regime_filter = st.multiselect(
            "Orbit Regime",
            options=sorted(list(satcat_df["orbit_regime"].unique())),
            default=list(satcat_df["orbit_regime"].unique()),
        )
    with f_col3:
        owner_filter = st.multiselect(
            "Owner Nation/Agency",
            options=sorted(list(satcat_df["owner"].unique())),
            default=list(satcat_df["owner"].unique())[:5],
        )
    with f_col4:
        search_query = st.text_input("Search Name / NORAD ID", "")

    # Apply filters
    filtered_df = satcat_df[
        satcat_df["object_type"].isin(type_filter)
        & satcat_df["orbit_regime"].isin(regime_filter)
        & satcat_df["owner"].isin(owner_filter)
    ]
    if search_query:
        filtered_df = filtered_df[
            filtered_df["object_name"].str.contains(search_query, case=False, na=False)
            | filtered_df["norad_id"].astype(str).str.contains(search_query)
        ]

    st.markdown(f"**Showing {len(filtered_df):,} of {len(satcat_df):,} catalog records**")
    st.dataframe(filtered_df, use_container_width=True)


# =========================================================================
# TAB 4: SPARK BIG DATA LAKE & ANALYTICS
# =========================================================================
with tabs[3]:
    st.subheader("⚡ Apache Spark Distributed Orbital Analytics & Data Lake")
    st.markdown("Processes massive satellite position records stored in partitioned Parquet files (`data/parquet_lake/`).")

    lake_info = lake_mgr.get_lake_stats()

    # Top Metric Bar
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Total Records in Lake", f"{lake_info['total_records']:,}")
    m2.metric("Parquet Storage Size", f"{lake_info['total_size_mb']} MB")
    m3.metric("Partitioned Files", f"{lake_info['file_count']}")
    m4.metric("Spark Cluster Mode", "Local Multi-Core")

    st.markdown("---")

    # Mass Generator / Real Ingestion Action
    with st.expander("🛠️ Populate Orbital Data Lake (Real CelesTrak+SGP4 or Synthetic Scale)", expanded=(lake_info["total_records"] == 0)):
        ingest_mode = st.radio(
            "Data Source Mode",
            ["Real CelesTrak TLE + SATCAT (SGP4 Propagated)", "Synthetic Scale Generator (Stress Test)"],
            horizontal=True,
        )
        if ingest_mode.startswith("Real"):
            rc1, rc2, rc3, rc4 = st.columns([1.2, 1, 1, 1.2])
            with rc1:
                real_group = st.selectbox("CelesTrak Group", ["active", "stations", "starlink", "weather", "visual"], index=0)
            with rc2:
                max_sats = st.number_input("Max Satellites", min_value=10, max_value=2000, value=150, step=50)
            with rc3:
                hours_back = st.number_input("History (Hours)", min_value=1, max_value=168, value=24, step=6)
            with rc4:
                st.write("")
                if st.button("🛰️ Ingest Real Orbital History", type="primary", use_container_width=True):
                    with st.spinner(f"Propagating up to {max_sats} real '{real_group}' satellites via SGP4..."):
                        gen_result = generator.ingest_real_constellation_history(
                            group_key=real_group,
                            max_satellites=int(max_sats),
                            hours_back=int(hours_back),
                        )
                        st.success(
                            f"Ingested {gen_result['generated_records']:,} real records across "
                            f"{gen_result['satellites_processed']} satellites in {gen_result['total_time_sec']}s!"
                        )
                        st.rerun()
        else:
            st.write("Generate synthetic orbital observations across constellations and debris fields:")
            gen_col1, gen_col2 = st.columns([2, 1])
            with gen_col1:
                records_to_generate = st.select_slider(
                    "Select Volume to Generate",
                    options=[10000, 50000, 100000, 250000, 500000, 1000000],
                    value=50000,
                )
            with gen_col2:
                st.write("")
                st.write("")
                if st.button("🚀 Run PySpark Generator", type="primary", use_container_width=True):
                    with st.spinner(f"Generating {records_to_generate:,} records and writing partitioned Parquet..."):
                        gen_result = generator.generate_and_save_dataset(total_records=records_to_generate)
                        st.success(f"Generated {gen_result['generated_records']:,} records in {gen_result['total_time_sec']}s (Throughput: {gen_result['throughput_records_per_sec']:,} rec/s)!")
                        st.rerun()

    if lake_info["total_records"] > 0:
        tab4_data = load_tab4_analytics(
            lake_info["total_records"],
            lake_info["file_count"],
            lake_info["total_size_mb"],
        )

        # Analytics Visualizations Row 1
        an_col1, an_col2 = st.columns(2)

        with an_col1:
            st.markdown("#### 🛰️ Population Distribution by Regime & Object Type")
            dist_df = tab4_data["dist"]
            if not dist_df.empty:
                fig_dist = px.bar(
                    dist_df,
                    x="orbit_regime",
                    y="count",
                    color="object_type",
                    barmode="group",
                    title="Object Count by Orbital Regime (LEO, MEO, GEO, HEO)",
                    color_discrete_sequence=["#00f3ff", "#ff0055", "#ffaa00"],
                )
                fig_dist.update_layout(paper_bgcolor="#0e1117", plot_bgcolor="#131722", font=dict(color="white"))
                st.plotly_chart(fig_dist, width="stretch")

        with an_col2:
            st.markdown("#### 💥 Space Debris Density by Altitude (50km Shells)")
            debris_df = tab4_data["debris"]
            if not debris_df.empty:
                fig_debris = px.area(
                    debris_df,
                    x="altitude_bin_km",
                    y=["debris_count", "payload_count"],
                    title="Debris vs Active Payload Density in LEO (<2000 km)",
                    color_discrete_sequence=["#ff0055", "#00f3ff"],
                )
                fig_debris.update_layout(paper_bgcolor="#0e1117", plot_bgcolor="#131722", font=dict(color="white"))
                st.plotly_chart(fig_debris, width="stretch")

        # Analytics Visualizations Row 2
        an_col3, an_col4 = st.columns(2)

        with an_col3:
            st.markdown("#### 🌍 Fleet Breakdown by Nation / Operator")
            fleet_df = tab4_data["fleet"]
            if not fleet_df.empty:
                fig_fleet = px.pie(
                    fleet_df.head(7),
                    names="owner",
                    values="total_records",
                    title="Catalog Records by Country / Agency Share",
                    hole=0.4,
                )
                fig_fleet.update_layout(paper_bgcolor="#0e1117", font=dict(color="white"))
                st.plotly_chart(fig_fleet, width="stretch")

        with an_col4:
            st.markdown("#### 🔬 Keplerian Velocity vs Altitude Profile")
            sample_vel_df = tab4_data["vel"]
            if not sample_vel_df.empty:
                fig_vel = px.scatter(
                    sample_vel_df,
                    x="altitude_km",
                    y="velocity_km_s",
                    color="orbit_regime",
                    title="Orbital Mechanics Validation: Velocity = √(GM / r)",
                    opacity=0.6,
                )
                fig_vel.update_layout(paper_bgcolor="#0e1117", plot_bgcolor="#131722", font=dict(color="white"))
                st.plotly_chart(fig_vel, width="stretch")
                
    else:
        st.info("The Parquet Lake is currently empty. Click 'Generate Large-Scale Orbital Records' above to populate it.")


# =========================================================================
# TAB 5: VALIDATION & REFERENCE ENGINE
# =========================================================================
with tabs[4]:
    st.subheader(f"🧪 Orbital Propagation Validation: **{sat_name}**")
    st.markdown("Validates local SGP4 orbital mechanics against N2YO REST API & reference ephemeris to quantify positional and elevation error residuals.")

    val_col1, val_col2 = st.columns([1, 1])
    with val_col1:
        val_sec = st.slider("Validation Time Window (Seconds)", min_value=5, max_value=30, value=10)
    with val_col2:
        st.write("")
        st.write("")
        run_val_btn = st.button("🔬 Execute Validation Suite", type="primary")

    val_res = validator.validate_satellite_positions(
        norad_id=int(current_norad_id),
        obs_lat=obs_lat,
        obs_lon=obs_lon,
        obs_alt_m=obs_alt,
        seconds=val_sec,
    )

    if "error" in val_res:
        st.error(val_res["error"])
    else:
        m = val_res["metrics"]
        st.success(f"Validation Reference Source: **{m['source']}** | Validation Check: **{'PASSED (Residuals < 0.1°)' if m['validation_passed'] else 'ATTENTION'}**")

        # Metric summary
        vm1, vm2, vm3, vm4 = st.columns(4)
        vm1.metric("MAE Latitude Residual", f"{m['mae_latitude_deg']}°")
        vm2.metric("MAE Longitude Residual", f"{m['mae_longitude_deg']}°")
        vm3.metric("MAE Altitude Residual", f"{m['mae_altitude_km']} km")
        vm4.metric("MAE Elevation Residual", f"{m['mae_elevation_deg']}°")

        rm1, rm2, rm3, rm4 = st.columns(4)
        rm1.metric("RMSE Latitude Residual", f"{m['rmse_latitude_deg']}°")
        rm2.metric("RMSE Longitude Residual", f"{m['rmse_longitude_deg']}°")
        rm3.metric("RMSE Altitude Residual", f"{m['rmse_altitude_km']} km")
        rm4.metric("RMSE Elevation Residual", f"{m['rmse_elevation_deg']}°")

        st.markdown("#### 📋 Position Residuals Comparison Table")
        st.dataframe(val_res["comparison_df"], use_container_width=True)
