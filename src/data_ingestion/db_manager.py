import os
import logging
from datetime import datetime
from typing import Dict, List, Any, Optional
import pandas as pd
from pymongo import MongoClient, UpdateOne
from pymongo.errors import ConnectionFailure

logger = logging.getLogger(__name__)

class OrbitalDBManager:
    """Manages NoSQL persistence for satellites, TLEs, and telemetry using MongoDB/Cosmos DB."""

    def __init__(self, uri: Optional[str] = None, db_name: str = "orbital_db"):
        self.uri = uri or os.getenv("MONGO_URI", "mongodb://localhost:27017")
        self.db_name = db_name
        self.client: Optional[MongoClient] = None
        self.db = None
        self._connect()

    def _connect(self):
        """Establishes connection to MongoDB / Cosmos DB."""
        try:
            self.client = MongoClient(self.uri, serverSelectionTimeoutMS=5000)
            # Test connection
            self.client.admin.command('ping')
            self.db = self.client[self.db_name]
            logger.info(f"Successfully connected to database: {self.db_name}")
        except ConnectionFailure as e:
            logger.error(f"Failed to connect to database: {e}")
            self.db = None

    def is_connected(self) -> bool:
        return self.db is not None

    def upsert_tle(self, tle_data: Dict[str, Any]) -> bool:
        """Saves or updates a satellite TLE document keyed by norad_id."""
        if not self.is_connected():
            return False

        try:
            norad_id = int(tle_data["norad_id"])
            collection = self.db["satellites"]
            
            document = {
                "norad_id": norad_id,
                "object_name": tle_data.get("name", f"SAT-{norad_id}"),
                "latest_tle": {
                    "line1": tle_data["line1"],
                    "line2": tle_data["line2"],
                    "source": tle_data.get("source", "celestrak"),
                    "updated_at": datetime.utcnow()
                }
            }

            collection.update_one(
                {"norad_id": norad_id},
                {"$set": document},
                upsert=True
            )
            return True
        except Exception as e:
            logger.error(f"Error upserting TLE for {tle_data.get('norad_id')}: {e}")
            return False

    def save_satcat_dataframe(self, df: pd.DataFrame) -> int:
        """Bulk upserts cleaned satellite catalog metadata into Cosmos DB."""
        if not self.is_connected() or df.empty:
            return 0

        collection = self.db["satellites"]
        operations = []

        for _, row in df.iterrows():
            norad_id = int(row["norad_id"])
            doc = row.to_dict()
            doc["updated_at"] = datetime.utcnow()

            operations.append(
                UpdateOne(
                    {"norad_id": norad_id},
                    {"$set": doc},
                    upsert=True
                )
            )

        try:
            if operations:
                result = collection.bulk_write(operations, ordered=False)
                logger.info(f"Bulk saved {result.upserted_count + result.modified_count} satellite records.")
                return result.upserted_count + result.modified_count
        except Exception as e:
                        logger.error(f"Bulk write error for SATCAT: {e}")
        return 0

    def save_positions(self, norad_id: int, positions_payload: Dict[str, Any]) -> bool:
        """Stores real-time position telemetry streams."""
        if not self.is_connected():
            return False

        try:
            collection = self.db["telemetry_positions"]
            document = {
                "norad_id": int(norad_id),
                "timestamp": datetime.utcnow(),
                "payload": positions_payload
            }
            collection.insert_one(document)
            return True
        except Exception as e:
            logger.error(f"Error saving positions for {norad_id}: {e}")
            return False