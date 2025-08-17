import logging
import json
from typing import List, Dict, Any, Optional
from datetime import datetime

from google.cloud import bigquery

logger = logging.getLogger(__name__)

class SavedArtworksService:
    """Service for managing user's saved artworks collection"""
    
    def __init__(self, bigquery_client: bigquery.Client):
        self.bq_client = bigquery_client
        self.dataset_id = "nga_open_data"
        self.saved_table = f"{self.dataset_id}.saved_artworks"
        
    async def save_artwork(self, session_id: str, artwork_id: str, artwork_data: Dict[str, Any]) -> bool:
        """Save an artwork to user's collection"""
        try:
            await self._ensure_saved_table_exists()
            
            # Check if already saved
            check_query = f"""
            SELECT COUNT(*) as count
            FROM `{self.saved_table}`
            WHERE session_id = @session_id AND artwork_id = @artwork_id
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                    bigquery.ScalarQueryParameter("artwork_id", "STRING", artwork_id),
                ]
            )
            
            result = self.bq_client.query(check_query, job_config=job_config).to_dataframe()
            
            if result.iloc[0]['count'] > 0:
                logger.info(f"Artwork {artwork_id} already saved for session {session_id}")
                return True
            
            # Insert new saved artwork
            insert_query = f"""
            INSERT INTO `{self.saved_table}` 
            (session_id, artwork_id, artwork_data, saved_at)
            VALUES 
            (@session_id, @artwork_id, @artwork_data, CURRENT_TIMESTAMP())
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                    bigquery.ScalarQueryParameter("artwork_id", "STRING", artwork_id),
                    bigquery.ScalarQueryParameter("artwork_data", "JSON", json.dumps(artwork_data)),
                ]
            )
            
            query_job = self.bq_client.query(insert_query, job_config=job_config)
            query_job.result()
            
            logger.info(f"Saved artwork {artwork_id} for session {session_id}")
            return True
            
        except Exception as e:
            logger.error(f"Error saving artwork: {e}")
            return False
    
    async def remove_artwork(self, session_id: str, artwork_id: str) -> bool:
        """Remove an artwork from user's collection"""
        try:
            delete_query = f"""
            DELETE FROM `{self.saved_table}`
            WHERE session_id = @session_id AND artwork_id = @artwork_id
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                    bigquery.ScalarQueryParameter("artwork_id", "STRING", artwork_id),
                ]
            )
            
            query_job = self.bq_client.query(delete_query, job_config=job_config)
            query_job.result()
            
            logger.info(f"Removed artwork {artwork_id} for session {session_id}")
            return True
            
        except Exception as e:
            logger.error(f"Error removing artwork: {e}")
            return False
    
    async def get_saved_artworks(self, session_id: str) -> List[Dict[str, Any]]:
        """Get all saved artworks for a user session"""
        try:
            query = f"""
            SELECT 
                artwork_id,
                JSON_EXTRACT_SCALAR(artwork_data, '$.title') as title,
                JSON_EXTRACT_SCALAR(artwork_data, '$.artist') as artist,
                JSON_EXTRACT_SCALAR(artwork_data, '$.image_url') as image_url,
                JSON_EXTRACT_SCALAR(artwork_data, '$.thumbnail_url') as thumbnail_url,
                JSON_EXTRACT_SCALAR(artwork_data, '$.creation_date') as creation_date,
                JSON_EXTRACT_SCALAR(artwork_data, '$.medium') as medium,
                JSON_EXTRACT_SCALAR(artwork_data, '$.classification') as classification,
                saved_at
            FROM `{self.saved_table}`
            WHERE session_id = @session_id
            ORDER BY saved_at DESC
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            result = self.bq_client.query(query, job_config=job_config).to_dataframe()
            
            if result.empty:
                return []
            
            # Convert to list of dicts with proper structure
            artworks = []
            for _, row in result.iterrows():
                artworks.append({
                    "artwork_id": row['artwork_id'],
                    "title": row['title'],
                    "artist": row['artist'],
                    "image_url": row['image_url'],
                    "thumbnail_url": row['thumbnail_url'],
                    "creation_date": row['creation_date'],
                    "medium": row['medium'],
                    "classification": row['classification'],
                    "saved_at": row['saved_at'].isoformat() if row['saved_at'] else None
                })
            
            return artworks
            
        except Exception as e:
            logger.error(f"Error getting saved artworks: {e}")
            return []
    
    async def get_saved_count(self, session_id: str) -> int:
        """Get count of saved artworks for a user session"""
        try:
            query = f"""
            SELECT COUNT(*) as count
            FROM `{self.saved_table}`
            WHERE session_id = @session_id
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            result = self.bq_client.query(query, job_config=job_config).to_dataframe()
            
            return int(result.iloc[0]['count']) if not result.empty else 0
            
        except Exception as e:
            logger.error(f"Error getting saved count: {e}")
            return 0
    
    async def _ensure_saved_table_exists(self):
        """Ensure the saved artworks table exists"""
        try:
            create_table_query = f"""
            CREATE TABLE IF NOT EXISTS `{self.saved_table}` (
                session_id STRING NOT NULL,
                artwork_id STRING NOT NULL,
                artwork_data JSON,
                saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
                notes STRING,
                tags ARRAY<STRING>
            )
            PARTITION BY DATE(saved_at)
            CLUSTER BY session_id, artwork_id
            """
            
            query_job = self.bq_client.query(create_table_query)
            query_job.result()
            
        except Exception as e:
            if "already exists" not in str(e).lower():
                logger.error(f"Error creating saved artworks table: {e}")
                raise e
