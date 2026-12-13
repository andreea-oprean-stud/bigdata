import os
import logging
from src.data_ingestion.db_manager import OrbitalDBManager
from src.data_ingestion.celestrak_client import CelesTrakClient
from src.data_ingestion.n2yo_client import N2YOClient
from src.data_ingestion.data_quality import DataQualityValidator

# Setup basic logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)

def main():

    db_uri = os.getenv("MONGO_URI", "mongodb://localhost:10255/?ssl=true&ssl_allow_invalid_certificates=true")
    db_manager = OrbitalDBManager(uri=db_uri, db_name="orbital_warehouse")

    if not db_manager.is_connected():
        logger.error("Failed to connect to the database. Exiting pipeline.")
        return

    # 2. Initialize Ingestion Clients
    celestrak = CelesTrakClient()
    n2yo = N2YOClient()

    # 3. Ingest and Store Satellite Catalog (SATCAT) Metadata
    logger.info("Fetching SATCAT catalog from CelesTrak...")
    satcat_df = celestrak.get_satcat_catalog()
    
    if not satcat_df.empty:
        # Validate DataFrame quality before saving
        quality_report = DataQualityValidator.validate_satcat_dataframe(satcat_df)
        logger.info(f"SATCAT Quality Score: {quality_report['quality_score']}/100")
        
        if quality_report["is_valid"]:
            saved_count = db_manager.save_satcat_dataframe(satcat_df)
            logger.info(f"Successfully bulk saved {saved_count} satellite catalog documents.")
        else:
            logger.warning(f"SATCAT validation issues found: {quality_report['missing_columns']}")

    # 4. Ingest and Store Individual or Group TLEs
    norad_id = 25544  # Example: International Space Station (ISS)
    logger.info(f"Fetching TLE for NORAD ID {norad_id}...")
    tle_data = celestrak.get_tle_by_catnr(norad_id)

    if tle_data:
        # Validate the TLE pair structure and checksums
        valid, msg = DataQualityValidator.validate_tle_pair(tle_data["line1"], tle_data["line2"])
        if valid:
            db_manager.upsert_tle(tle_data)
            logger.info(f"Successfully upserted TLE for satellite: {tle_data.get('name')}")
        else:
            logger.warning(f"Skipping invalid TLE: {msg}")

    # 5. Ingest and Store Real-Time Position Telemetry (Using N2YO)
    if n2yo.is_configured():
        # Example observer coordinates (e.g., New York City)
        observer_lat, observer_lon, observer_alt = 40.7128, -74.0060, 0.0
        
        logger.info("Fetching real-time position stream from N2YO...")
        positions_payload = n2yo.get_positions(norad_id, observer_lat, observer_lon, observer_alt, seconds=5)
        
        if positions_payload:
            db_manager.save_positions(norad_id, positions_payload)
            logger.info("Successfully stored position telemetry stream.")
    else:
        logger.info("N2YO API key not configured. Skipping live position telemetry fetch.")

if __name__ == "__main__":
    main()
