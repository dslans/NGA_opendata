import logging
from typing import List, Dict, Any
from datetime import datetime

from google.cloud import bigquery
from models.schemas import PreferenceData

logger = logging.getLogger(__name__)

class PreferenceService:
    """Service for managing user preferences and interactions"""
    
    def __init__(self, bigquery_client: bigquery.Client):
        self.bq_client = bigquery_client
        self.dataset_id = "nga_open_data"
        self.preferences_table = f"{self.dataset_id}.user_preferences"
        
    async def record_preference(self, preference: PreferenceData) -> bool:
        """Record user's artwork preference"""
        try:
            # Create table if it doesn't exist
            await self._ensure_preferences_table_exists()
            
            # Insert preference record
            insert_query = f"""
            INSERT INTO `{self.preferences_table}` 
            (session_id, artwork_id, rejected_artwork_id, preference_score, interaction_type, step, timestamp)
            VALUES 
            (@session_id, @artwork_id, @rejected_artwork_id, @preference_score, @interaction_type, @step, @timestamp)
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", preference.session_id),
                    bigquery.ScalarQueryParameter("artwork_id", "STRING", preference.artwork_id),
                    bigquery.ScalarQueryParameter("rejected_artwork_id", "STRING", preference.rejected_artwork_id),
                    bigquery.ScalarQueryParameter("preference_score", "FLOAT", preference.preference_score),
                    bigquery.ScalarQueryParameter("interaction_type", "STRING", preference.interaction_type.value),
                    bigquery.ScalarQueryParameter("step", "INTEGER", preference.step),
                    bigquery.ScalarQueryParameter("timestamp", "TIMESTAMP", preference.timestamp),
                ]
            )
            
            query_job = self.bq_client.query(insert_query, job_config=job_config)
            query_job.result()  # Wait for completion
            
            logger.info(f"Recorded preference for session {preference.session_id}: {preference.artwork_id}")
            return True
            
        except Exception as e:
            logger.error(f"Error recording preference: {e}")
            raise e
    
    async def get_user_preferences(self, session_id: str) -> List[Dict[str, Any]]:
        """Get all preferences for a user session"""
        try:
            query = f"""
            SELECT *
            FROM `{self.preferences_table}`
            WHERE session_id = @session_id
            ORDER BY timestamp ASC
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            result = self.bq_client.query(query, job_config=job_config).to_dataframe()
            return result.to_dict('records')
            
        except Exception as e:
            logger.error(f"Error getting user preferences: {e}")
            return []
    
    async def get_preferred_artworks(self, session_id: str) -> List[Dict[str, Any]]:
        """Get artworks that the user has shown preference for"""
        try:
            query = f"""
            SELECT 
                p.artwork_id,
                p.preference_score,
                p.interaction_type,
                p.step,
                o.title,
                o.displaydate,
                o.medium,
                o.classification,
                c.preferreddisplayname as artist_name,
                pi.iiifurl
            FROM `{self.preferences_table}` p
            LEFT JOIN `{self.dataset_id}.objects` o ON CAST(p.artwork_id AS INT64) = o.objectid
            LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
                ON o.objectid = oc.objectid AND oc.roletype = 'artist'
            LEFT JOIN `{self.dataset_id}.constituents` c 
                ON oc.constituentid = c.constituentid
            LEFT JOIN `{self.dataset_id}.published_images` pi 
                ON o.objectid = pi.objectid AND pi.viewtype = 'primary'
            WHERE p.session_id = @session_id 
                AND p.preference_score >= 0.7
            ORDER BY p.preference_score DESC, p.timestamp DESC
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            result = self.bq_client.query(query, job_config=job_config).to_dataframe()
            return result.to_dict('records')
            
        except Exception as e:
            logger.error(f"Error getting preferred artworks: {e}")
            return []
    
    async def analyze_preference_patterns(self, session_id: str) -> Dict[str, Any]:
        """Analyze user's preference patterns"""
        try:
            # Get classification preferences
            classification_query = f"""
            SELECT 
                o.classification,
                AVG(p.preference_score) as avg_preference,
                COUNT(*) as interaction_count
            FROM `{self.preferences_table}` p
            JOIN `{self.dataset_id}.objects` o ON CAST(p.artwork_id AS INT64) = o.objectid
            WHERE p.session_id = @session_id
                AND o.classification IS NOT NULL
            GROUP BY o.classification
            HAVING interaction_count >= 2
            ORDER BY avg_preference DESC
            """
            
            # Get time period preferences
            period_query = f"""
            SELECT 
                CASE 
                    WHEN o.beginyear < 1500 THEN 'Ancient (Before 1500)'
                    WHEN o.beginyear < 1800 THEN 'Classical (1500-1800)'
                    WHEN o.beginyear < 1900 THEN 'Modern (1800-1900)'
                    WHEN o.beginyear < 2000 THEN 'Contemporary (1900-2000)'
                    ELSE 'Recent (After 2000)'
                END as period,
                AVG(p.preference_score) as avg_preference,
                COUNT(*) as interaction_count
            FROM `{self.preferences_table}` p
            JOIN `{self.dataset_id}.objects` o ON CAST(p.artwork_id AS INT64) = o.objectid
            WHERE p.session_id = @session_id
                AND o.beginyear IS NOT NULL
            GROUP BY period
            HAVING interaction_count >= 2
            ORDER BY avg_preference DESC
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            # Execute queries
            classifications = self.bq_client.query(classification_query, job_config=job_config).to_dataframe()
            periods = self.bq_client.query(period_query, job_config=job_config).to_dataframe()
            
            return {
                "preferred_classifications": classifications.to_dict('records'),
                "preferred_periods": periods.to_dict('records'),
                "analysis_timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"Error analyzing preference patterns: {e}")
            return {}
    
    async def _ensure_preferences_table_exists(self):
        """Ensure the user preferences table exists"""
        try:
            create_table_query = f"""
            CREATE TABLE IF NOT EXISTS `{self.preferences_table}` (
                session_id STRING NOT NULL,
                artwork_id STRING NOT NULL,
                rejected_artwork_id STRING,
                preference_score FLOAT64 NOT NULL,
                interaction_type STRING NOT NULL,
                step INTEGER NOT NULL,
                timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(),
                metadata JSON
            )
            PARTITION BY DATE(timestamp)
            CLUSTER BY session_id, interaction_type
            """
            
            query_job = self.bq_client.query(create_table_query)
            query_job.result()
            
        except Exception as e:
            # Table might already exist, which is fine
            if "already exists" not in str(e).lower():
                logger.error(f"Error creating preferences table: {e}")
                raise e
