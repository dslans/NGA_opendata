import json
import logging
import random
from typing import List, Optional, Dict, Any
import pandas as pd

from google.cloud import bigquery
from vertexai.generative_models import GenerativeModel, Part

from models.schemas import Artwork, ArtworkPair, DifficultyLevel

logger = logging.getLogger(__name__)

class ArtworkService:
    """Service for managing artwork data and AI analysis"""
    
    def __init__(self, bigquery_client: bigquery.Client, gemini_pro: GenerativeModel, gemini_flash: GenerativeModel):
        self.bq_client = bigquery_client
        self.gemini_pro = gemini_pro
        self.gemini_flash = gemini_flash
        self.dataset_id = "nga_open_data"
        
    async def get_comparison_pair(self, session_id: str, step: int, difficulty: int = 1) -> ArtworkPair:
        """Get a pair of artworks for comparison based on difficulty level"""
        try:
            # Get artworks based on difficulty level
            if difficulty == 1:  # Beginner - very different styles
                artworks = await self._get_contrasting_artworks()
            elif difficulty == 2:  # Intermediate - somewhat similar
                artworks = await self._get_similar_artworks()
            else:  # Advanced - subtle differences
                artworks = await self._get_nuanced_artworks()
            
            if len(artworks) < 2:
                raise Exception("Not enough artworks found for comparison")
            
            # Convert to Artwork models
            artwork_a = self._row_to_artwork(artworks[0])
            artwork_b = self._row_to_artwork(artworks[1])
            
            # Generate comparison question
            question = await self._generate_comparison_question(artwork_a, artwork_b, difficulty)
            
            return ArtworkPair(
                artwork_a=artwork_a,
                artwork_b=artwork_b,
                question=question,
                step=step,
                difficulty=DifficultyLevel(difficulty)
            )
            
        except Exception as e:
            logger.error(f"Error getting comparison pair: {e}")
            raise e
    
    async def _get_contrasting_artworks(self) -> List[Dict]:
        """Get artworks with very different styles for beginners"""
        query = f"""
        WITH diverse_artworks AS (
            SELECT 
                o.objectid,
                o.title,
                o.displaydate,
                o.medium,
                o.dimensions,
                o.classification,
                c.preferreddisplayname as artist_name,
                c.displaydate as artist_dates,
                pi.iiifurl,
                pi.width,
                pi.height,
                -- Simple classification for contrast
                CASE 
                    WHEN LOWER(o.classification) LIKE '%painting%' THEN 'painting'
                    WHEN LOWER(o.classification) LIKE '%sculpture%' THEN 'sculpture'
                    WHEN LOWER(o.classification) LIKE '%print%' THEN 'print'
                    WHEN LOWER(o.classification) LIKE '%drawing%' THEN 'drawing'
                    ELSE 'other'
                END as simple_type,
                -- Era classification
                CASE 
                    WHEN o.beginyear < 1500 THEN 'ancient'
                    WHEN o.beginyear < 1800 THEN 'classical'
                    WHEN o.beginyear < 1900 THEN 'modern'
                    ELSE 'contemporary'
                END as era
            FROM `{self.dataset_id}.objects` o
            LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
                ON o.objectid = oc.objectid AND oc.roletype = 'artist'
            LEFT JOIN `{self.dataset_id}.constituents` c 
                ON oc.constituentid = c.constituentid
            LEFT JOIN `{self.dataset_id}.published_images` pi 
                ON o.objectid = pi.objectid AND pi.viewtype = 'primary'
            WHERE o.accessioned = 1 
                AND pi.iiifurl IS NOT NULL
                AND o.classification IN ('painting', 'sculpture', 'print', 'drawing')
                AND o.beginyear IS NOT NULL
        ),
        contrasting_pairs AS (
            SELECT 
                a1.* as artwork1,
                a2.* as artwork2
            FROM diverse_artworks a1
            JOIN diverse_artworks a2 ON a1.objectid < a2.objectid
            WHERE (a1.simple_type != a2.simple_type OR a1.era != a2.era)
            ORDER BY RAND()
        )
        SELECT artwork1.*, artwork2.*
        FROM contrasting_pairs
        LIMIT 1
        """
        
        result = self.bq_client.query(query).to_dataframe()
        if result.empty:
            # Fallback to random artworks
            return await self._get_random_artworks(2)
        
        # Split the result into two artworks
        artwork1_cols = [col for col in result.columns if col.startswith('artwork1.')]
        artwork2_cols = [col for col in result.columns if col.startswith('artwork2.')]
        
        artwork1 = {col.replace('artwork1.', ''): result.iloc[0][col] for col in artwork1_cols}
        artwork2 = {col.replace('artwork2.', ''): result.iloc[0][col] for col in artwork2_cols}
        
        return [artwork1, artwork2]
    
    async def _get_similar_artworks(self) -> List[Dict]:
        """Get artworks with similar characteristics for intermediate difficulty"""
        query = f"""
        WITH similar_artworks AS (
            SELECT 
                o.objectid,
                o.title,
                o.displaydate,
                o.medium,
                o.dimensions,
                o.classification,
                c.preferreddisplayname as artist_name,
                c.displaydate as artist_dates,
                pi.iiifurl,
                pi.width,
                pi.height,
                o.classification as art_type,
                EXTRACT(CENTURY FROM DATE(CONCAT(CAST(o.beginyear AS STRING), '-01-01'))) as century
            FROM `{self.dataset_id}.objects` o
            LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
                ON o.objectid = oc.objectid AND oc.roletype = 'artist'
            LEFT JOIN `{self.dataset_id}.constituents` c 
                ON oc.constituentid = c.constituentid
            LEFT JOIN `{self.dataset_id}.published_images` pi 
                ON o.objectid = pi.objectid AND pi.viewtype = 'primary'
            WHERE o.accessioned = 1 
                AND pi.iiifurl IS NOT NULL
                AND o.beginyear IS NOT NULL
        )
        SELECT *
        FROM similar_artworks
        WHERE art_type = (
            SELECT art_type 
            FROM similar_artworks 
            ORDER BY RAND() 
            LIMIT 1
        )
        ORDER BY RAND()
        LIMIT 2
        """
        
        result = self.bq_client.query(query).to_dataframe()
        return result.to_dict('records') if not result.empty else await self._get_random_artworks(2)
    
    async def _get_nuanced_artworks(self) -> List[Dict]:
        """Get artworks with subtle differences for advanced difficulty"""
        # For now, use similar artworks - this can be enhanced with style vectors later
        return await self._get_similar_artworks()
    
    async def _get_random_artworks(self, count: int = 2) -> List[Dict]:
        """Fallback method to get random artworks"""
        query = f"""
        SELECT 
            o.objectid,
            o.title,
            o.displaydate,
            o.medium,
            o.dimensions,
            o.classification,
            c.preferreddisplayname as artist_name,
            c.displaydate as artist_dates,
            pi.iiifurl,
            pi.width,
            pi.height
        FROM `{self.dataset_id}.objects` o
        LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
            ON o.objectid = oc.objectid AND oc.roletype = 'artist'
        LEFT JOIN `{self.dataset_id}.constituents` c 
            ON oc.constituentid = c.constituentid
        LEFT JOIN `{self.dataset_id}.published_images` pi 
            ON o.objectid = pi.objectid AND pi.viewtype = 'primary'
        WHERE o.accessioned = 1 
            AND pi.iiifurl IS NOT NULL
        ORDER BY RAND()
        LIMIT {count}
        """
        
        result = self.bq_client.query(query).to_dataframe()
        return result.to_dict('records')
    
    async def _generate_comparison_question(self, artwork_a: Artwork, artwork_b: Artwork, difficulty: int) -> str:
        """Generate a friendly comparison question using Gemini"""
        try:
            if difficulty == 1:
                prompt_template = "Which of these two artworks appeals to you more?"
            elif difficulty == 2:
                prompt_template = "Both artworks share similarities - which one draws your attention more?"
            else:
                prompt_template = "These artworks have subtle differences - which one resonates with you?"
            
            # For now, return the template. Later, we can enhance with Gemini-generated questions
            return prompt_template
            
        except Exception as e:
            logger.error(f"Error generating comparison question: {e}")
            return "Which artwork do you prefer?"
    
    def _row_to_artwork(self, row: Dict) -> Artwork:
        """Convert database row to Artwork model"""
        # Generate image URLs
        base_url = row.get('iiifurl', '')
        image_url = f"{base_url}/full/600,/0/default.jpg" if base_url else ""
        thumbnail_url = f"{base_url}/full/300,/0/default.jpg" if base_url else ""
        
        return Artwork(
            id=str(row.get('objectid', '')),
            title=row.get('title', 'Untitled'),
            artist_name=row.get('artist_name'),
            artist_dates=row.get('artist_dates'),
            creation_date=row.get('displaydate'),
            medium=row.get('medium'),
            dimensions=row.get('dimensions'),
            classification=row.get('classification'),
            image_url=image_url,
            thumbnail_url=thumbnail_url,
            description=None,  # Will be filled by AI analysis later
            mood_tags=[],      # Will be filled by AI analysis later
            style_keywords=[], # Will be filled by AI analysis later
            color_palette=[]   # Will be filled by AI analysis later
        )
    
    async def get_artwork_details(self, artwork_id: str) -> Optional[Artwork]:
        """Get detailed information about a specific artwork"""
        query = f"""
        SELECT 
            o.objectid,
            o.title,
            o.displaydate,
            o.medium,
            o.dimensions,
            o.classification,
            o.creditline,
            o.provenancetext,
            c.preferreddisplayname as artist_name,
            c.displaydate as artist_dates,
            c.nationality as artist_nationality,
            pi.iiifurl,
            pi.width,
            pi.height
        FROM `{self.dataset_id}.objects` o
        LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
            ON o.objectid = oc.objectid AND oc.roletype = 'artist'
        LEFT JOIN `{self.dataset_id}.constituents` c 
            ON oc.constituentid = c.constituentid
        LEFT JOIN `{self.dataset_id}.published_images` pi 
            ON o.objectid = pi.objectid AND pi.viewtype = 'primary'
        WHERE o.objectid = '{artwork_id}'
        LIMIT 1
        """
        
        result = self.bq_client.query(query).to_dataframe()
        if result.empty:
            return None
        
        return self._row_to_artwork(result.iloc[0].to_dict())
    
    async def search_artworks(
        self, 
        query: Optional[str] = None,
        style: Optional[str] = None,
        period: Optional[str] = None,
        artist: Optional[str] = None,
        limit: int = 20
    ) -> Dict[str, Any]:
        """Search artworks with various filters"""
        
        where_conditions = ["o.accessioned = 1", "pi.iiifurl IS NOT NULL"]
        
        if query:
            where_conditions.append(f"LOWER(o.title) LIKE '%{query.lower()}%'")
        
        if artist:
            where_conditions.append(f"LOWER(c.preferreddisplayname) LIKE '%{artist.lower()}%'")
        
        if style:
            where_conditions.append(f"LOWER(o.classification) LIKE '%{style.lower()}%'")
        
        if period:
            # Simple period filtering - can be enhanced
            if "ancient" in period.lower():
                where_conditions.append("o.beginyear < 1500")
            elif "classical" in period.lower():
                where_conditions.append("o.beginyear BETWEEN 1500 AND 1800")
            elif "modern" in period.lower():
                where_conditions.append("o.beginyear BETWEEN 1800 AND 1950")
            elif "contemporary" in period.lower():
                where_conditions.append("o.beginyear > 1950")
        
        where_clause = " AND ".join(where_conditions)
        
        search_query = f"""
        SELECT 
            o.objectid,
            o.title,
            o.displaydate,
            o.medium,
            o.dimensions,
            o.classification,
            c.preferreddisplayname as artist_name,
            c.displaydate as artist_dates,
            pi.iiifurl,
            pi.width,
            pi.height
        FROM `{self.dataset_id}.objects` o
        LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
            ON o.objectid = oc.objectid AND oc.roletype = 'artist'
        LEFT JOIN `{self.dataset_id}.constituents` c 
            ON oc.constituentid = c.constituentid
        LEFT JOIN `{self.dataset_id}.published_images` pi 
            ON o.objectid = pi.objectid AND pi.viewtype = 'primary'
        WHERE {where_clause}
        ORDER BY o.title
        LIMIT {limit}
        """
        
        result = self.bq_client.query(search_query).to_dataframe()
        artworks = [self._row_to_artwork(row) for _, row in result.iterrows()]
        
        return {
            "artworks": artworks,
            "total_count": len(artworks),
            "query": query,
            "filters": {
                "style": style,
                "period": period,
                "artist": artist
            }
        }
