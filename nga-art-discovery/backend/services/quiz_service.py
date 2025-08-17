import logging
import uuid
from typing import Dict, Any, Optional, List
from datetime import datetime
import json

from google.cloud import bigquery
from models.schemas import QuizSession, DifficultyLevel, InteractionType

logger = logging.getLogger(__name__)

class QuizService:
    """Service for managing quiz sessions and progression"""
    
    def __init__(self, bigquery_client: bigquery.Client):
        self.bq_client = bigquery_client
        self.dataset_id = "nga_open_data"
        self.sessions_table = f"{self.dataset_id}.quiz_sessions"
        
    async def create_quiz_session(self, total_steps: int = 10) -> QuizSession:
        """Create a new quiz session"""
        try:
            session_id = str(uuid.uuid4())
            session = QuizSession(
                session_id=session_id,
                current_step=1,
                total_steps=total_steps,
                started_at=datetime.now()
            )
            
            # Store session in database
            await self._store_session(session)
            
            logger.info(f"Created quiz session: {session_id}")
            return session
            
        except Exception as e:
            logger.error(f"Error creating quiz session: {e}")
            raise e
    
    async def get_quiz_session(self, session_id: str) -> Optional[QuizSession]:
        """Get quiz session by ID"""
        try:
            query = f"""
            SELECT *
            FROM `{self.sessions_table}`
            WHERE session_id = @session_id
            ORDER BY started_at DESC
            LIMIT 1
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            result = self.bq_client.query(query, job_config=job_config).to_dataframe()
            
            if result.empty:
                return None
            
            row = result.iloc[0]
            return QuizSession(
                session_id=row['session_id'],
                current_step=row['current_step'],
                total_steps=row['total_steps'],
                started_at=row['started_at'],
                completed_at=row['completed_at'] if row['completed_at'] else None
            )
            
        except Exception as e:
            logger.error(f"Error getting quiz session: {e}")
            return None
    
    async def update_quiz_progress(self, session_id: str, step: int) -> bool:
        """Update quiz progress"""
        try:
            await self._ensure_sessions_table_exists()
            
            update_query = f"""
            UPDATE `{self.sessions_table}`
            SET current_step = @step,
                updated_at = CURRENT_TIMESTAMP()
            WHERE session_id = @session_id
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                    bigquery.ScalarQueryParameter("step", "INTEGER", step),
                ]
            )
            
            query_job = self.bq_client.query(update_query, job_config=job_config)
            query_job.result()
            
            return True
            
        except Exception as e:
            logger.error(f"Error updating quiz progress: {e}")
            return False
    
    async def complete_quiz(self, session_id: str) -> bool:
        """Mark quiz as completed"""
        try:
            await self._ensure_sessions_table_exists()
            
            update_query = f"""
            UPDATE `{self.sessions_table}`
            SET completed_at = CURRENT_TIMESTAMP(),
                updated_at = CURRENT_TIMESTAMP()
            WHERE session_id = @session_id
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            query_job = self.bq_client.query(update_query, job_config=job_config)
            query_job.result()
            
            logger.info(f"Quiz session completed: {session_id}")
            return True
            
        except Exception as e:
            logger.error(f"Error completing quiz: {e}")
            return False
    
    def calculate_difficulty_for_step(self, step: int, total_steps: int) -> DifficultyLevel:
        """Calculate difficulty level based on quiz progress"""
        progress = step / total_steps
        
        if progress <= 0.3:  # First 30% - easy
            return DifficultyLevel.BEGINNER
        elif progress <= 0.7:  # Next 40% - medium  
            return DifficultyLevel.INTERMEDIATE
        else:  # Last 30% - advanced
            return DifficultyLevel.ADVANCED
    
    async def get_quiz_statistics(self, session_id: str) -> Dict[str, Any]:
        """Get quiz completion statistics"""
        try:
            # Get session info
            session = await self.get_quiz_session(session_id)
            if not session:
                return {}
            
            # Get preference count
            preferences_query = f"""
            SELECT 
                COUNT(*) as total_preferences,
                AVG(preference_score) as avg_score,
                COUNT(DISTINCT step) as steps_completed
            FROM `{self.dataset_id}.user_preferences`
            WHERE session_id = @session_id
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            result = self.bq_client.query(preferences_query, job_config=job_config).to_dataframe()
            
            stats = {
                "session_id": session_id,
                "total_steps": session.total_steps,
                "current_step": session.current_step,
                "started_at": session.started_at,
                "completed_at": session.completed_at,
                "is_completed": session.completed_at is not None,
                "progress_percentage": (session.current_step / session.total_steps) * 100
            }
            
            if not result.empty:
                row = result.iloc[0]
                stats.update({
                    "total_preferences": int(row['total_preferences']),
                    "average_preference_score": float(row['avg_score']) if row['avg_score'] else 0.0,
                    "steps_with_preferences": int(row['steps_completed'])
                })
            
            return stats
            
        except Exception as e:
            logger.error(f"Error getting quiz statistics: {e}")
            return {}
    
    async def _store_session(self, session: QuizSession) -> bool:
        """Store quiz session in database"""
        try:
            await self._ensure_sessions_table_exists()
            
            insert_query = f"""
            INSERT INTO `{self.sessions_table}` 
            (session_id, current_step, total_steps, started_at, updated_at)
            VALUES 
            (@session_id, @current_step, @total_steps, @started_at, CURRENT_TIMESTAMP())
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session.session_id),
                    bigquery.ScalarQueryParameter("current_step", "INTEGER", session.current_step),
                    bigquery.ScalarQueryParameter("total_steps", "INTEGER", session.total_steps),
                    bigquery.ScalarQueryParameter("started_at", "TIMESTAMP", session.started_at),
                ]
            )
            
            query_job = self.bq_client.query(insert_query, job_config=job_config)
            query_job.result()
            
            return True
            
        except Exception as e:
            logger.error(f"Error storing session: {e}")
            return False
    
    async def _ensure_sessions_table_exists(self):
        """Ensure the quiz sessions table exists"""
        try:
            create_table_query = f"""
            CREATE TABLE IF NOT EXISTS `{self.sessions_table}` (
                session_id STRING NOT NULL,
                current_step INTEGER NOT NULL DEFAULT 1,
                total_steps INTEGER NOT NULL DEFAULT 10,
                started_at TIMESTAMP NOT NULL,s
                completed_at TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
                metadata JSON
            )
            PARTITION BY DATE(started_at)
            CLUSTER BY session_id
            """
            
            query_job = self.bq_client.query(create_table_query)
            query_job.result()
            
        except Exception as e:
            if "already exists" not in str(e).lower():
                logger.error(f"Error creating sessions table: {e}")
                raise e
