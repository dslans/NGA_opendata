import json
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime

from google.cloud import bigquery
from vertexai.generative_models import GenerativeModel

from models.schemas import (
    UserProfile, RecommendationResponse, RecommendedArtwork, 
    StylePreference, MoodPreference, ColorPreference, Artwork
)

logger = logging.getLogger(__name__)

class RecommendationService:
    """Service for generating AI-powered recommendations and user profiles"""
    
    def __init__(self, bigquery_client: bigquery.Client, gemini_pro: GenerativeModel):
        self.bq_client = bigquery_client
        self.gemini_pro = gemini_pro
        self.dataset_id = "nga_open_data"
        self.preferences_table = f"{self.dataset_id}.user_preferences"
        
    async def generate_user_profile(self, session_id: str) -> UserProfile:
        """Generate AI-powered user profile based on preferences"""
        try:
            # Get user's preferred artworks
            preferred_artworks = await self._get_preferred_artworks_data(session_id)
            
            if not preferred_artworks:
                return self._create_default_profile(session_id)
            
            # Analyze patterns with Gemini
            analysis = await self._analyze_with_gemini(preferred_artworks, session_id)
            
            # Build profile
            profile = UserProfile(
                session_id=session_id,
                personality_summary=analysis.get("personality_summary", "Exploring diverse art styles"),
                style_preferences=self._parse_style_preferences(analysis.get("style_preferences", [])),
                color_preferences=self._parse_color_preferences(analysis.get("color_preferences", [])),
                mood_preferences=self._parse_mood_preferences(analysis.get("mood_preferences", [])),
                recommended_artists=analysis.get("recommended_artists", []),
                confidence_score=analysis.get("confidence_score", 0.5),
                created_at=datetime.now()
            )
            
            return profile
            
        except Exception as e:
            logger.error(f"Error generating user profile: {e}")
            return self._create_default_profile(session_id)
    
    async def get_recommendations(self, session_id: str, limit: int = 12) -> RecommendationResponse:
        """Get personalized artwork recommendations"""
        try:
            # Get user preferences
            user_preferences = await self._get_preference_patterns(session_id)
            
            if not user_preferences:
                # Return diverse artworks for new users
                recommendations = await self._get_diverse_recommendations(limit)
            else:
                # Get personalized recommendations
                recommendations = await self._get_personalized_recommendations(
                    user_preferences, session_id, limit
                )
            
            return RecommendationResponse(
                session_id=session_id,
                recommendations=recommendations,
                total_count=len(recommendations),
                next_page_token=None  # or provide the appropriate token if pagination is implemented
            )
            
        except Exception as e:
            logger.error(f"Error getting recommendations: {e}")
            return RecommendationResponse(
                session_id=session_id,
                recommendations=[],
                total_count=0,
                next_page_token=None
            )
    
    async def chat_with_guide(self, message: str, session_id: str, context: Dict[str, Any]) -> str:
        """Chat with AI art guide"""
        try:
            # Get user's preference context
            user_preferences = await self._get_preference_patterns(session_id)
            preferred_artworks = await self._get_preferred_artworks_data(session_id)
            
            # Build context for Gemini
            chat_context = {
                "user_preferences": user_preferences,
                "preferred_artworks": preferred_artworks[:3] if preferred_artworks else [],
                "current_context": context,
                "message_history": context.get("history", [])
            }
            
            # Create prompt for art guide
            system_prompt = f"""
            You are a friendly, knowledgeable art guide helping someone discover their personal taste in art.
            
            Guidelines:
            - Use simple, engaging language that avoids art jargon
            - Be encouraging and supportive of their artistic journey
            - Relate everything back to their personal preferences when possible
            - Tell interesting stories about artists and artworks
            - Ask questions to help them explore further
            
            User's Art Profile:
            {json.dumps(chat_context, indent=2, default=str)}
            
            User Message: {message}
            
            Respond as a warm, knowledgeable friend who's excited to share the world of art.
            """
            
            response = self.gemini_pro.generate_content(system_prompt)
            return response.text.strip()
            
        except Exception as e:
            logger.error(f"Error in chat: {e}")
            return "I'm having trouble right now, but I'd love to help you explore art! Could you try asking again?"
    
    async def _get_preferred_artworks_data(self, session_id: str) -> List[Dict[str, Any]]:
        """Get detailed data about user's preferred artworks"""
        try:
            query = f"""
            SELECT 
                o.objectid,
                o.title,
                o.displaydate,
                o.medium,
                o.classification,
                o.beginyear,
                o.endyear,
                c.preferreddisplayname as artist_name,
                c.nationality,
                p.preference_score,
                p.step
            FROM `{self.preferences_table}` p
            JOIN `{self.dataset_id}.objects` o ON CAST(p.artwork_id AS INT64) = o.objectid
            LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
                ON o.objectid = oc.objectid AND oc.roletype = 'artist'
            LEFT JOIN `{self.dataset_id}.constituents` c 
                ON oc.constituentid = c.constituentid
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
            logger.error(f"Error getting preferred artworks data: {e}")
            return []
    
    async def _analyze_with_gemini(self, preferred_artworks: List[Dict], session_id: str) -> Dict[str, Any]:
        """Use Gemini to analyze user preferences and create profile"""
        try:
            analysis_prompt = f"""
            Analyze this user's art preferences and create a personality profile.
            
            User's Preferred Artworks:
            {json.dumps(preferred_artworks, indent=2, default=str)}
            
            Provide analysis as JSON with this structure:
            {{
                "personality_summary": "2-3 sentence friendly summary of their taste",
                "style_preferences": [
                    {{"style_name": "style", "confidence": 0.8, "description": "why they like this"}}
                ],
                "color_preferences": [
                    {{"color_name": "blue", "hex_code": "#0066cc", "frequency": 0.7}}
                ],
                "mood_preferences": [
                    {{"mood": "peaceful", "strength": 0.8, "description": "enjoys calm, serene scenes"}}
                ],
                "recommended_artists": ["Artist 1", "Artist 2", "Artist 3"],
                "confidence_score": 0.8
            }}
            
            Focus on:
            - What draws them to certain artworks
            - Common themes in their choices  
            - Suggested artists they might enjoy
            - Use encouraging, accessible language
            """
            
            response = self.gemini_pro.generate_content(analysis_prompt)
            
            # Parse JSON response
            try:
                analysis = json.loads(response.text.strip())
                return analysis
            except json.JSONDecodeError:
                logger.warning("Could not parse Gemini analysis as JSON")
                return self._create_fallback_analysis(preferred_artworks)
                
        except Exception as e:
            logger.error(f"Error analyzing with Gemini: {e}")
            return self._create_fallback_analysis(preferred_artworks)
    
    async def _get_preference_patterns(self, session_id: str) -> Dict[str, Any]:
        """Get statistical patterns from user preferences"""
        try:
            query = f"""
            WITH preference_stats AS (
                SELECT 
                    o.classification,
                    o.medium,
                    c.nationality as artist_nationality,
                    CASE 
                        WHEN o.beginyear < 1500 THEN 'Ancient'
                        WHEN o.beginyear < 1800 THEN 'Classical'
                        WHEN o.beginyear < 1900 THEN 'Modern'
                        ELSE 'Contemporary'
                    END as period,
                    AVG(p.preference_score) as avg_score,
                    COUNT(*) as count
                FROM `{self.preferences_table}` p
                JOIN `{self.dataset_id}.objects` o ON CAST(p.artwork_id AS INT64) = o.objectid
                LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
                    ON o.objectid = oc.objectid AND oc.roletype = 'artist'
                LEFT JOIN `{self.dataset_id}.constituents` c 
                    ON oc.constituentid = c.constituentid
                WHERE p.session_id = @session_id
                GROUP BY classification, medium, artist_nationality, period
            )
            SELECT *
            FROM preference_stats
            WHERE avg_score >= 0.7 AND count >= 1
            ORDER BY avg_score DESC, count DESC
            """
            
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("session_id", "STRING", session_id),
                ]
            )
            
            result = self.bq_client.query(query, job_config=job_config).to_dataframe()
            return {
                "patterns": result.to_dict('records'),
                "total_interactions": len(result)
            }
            
        except Exception as e:
            logger.error(f"Error getting preference patterns: {e}")
            return {}
    
    async def _get_personalized_recommendations(
        self, user_preferences: Dict[str, Any], session_id: str, limit: int
    ) -> List[RecommendedArtwork]:
        """Get recommendations based on user preferences"""
        try:
            # Build recommendation query based on patterns
            patterns = user_preferences.get("patterns", [])
            if not patterns:
                return await self._get_diverse_recommendations(limit)
            
            # Get preferred classifications and periods
            preferred_classifications = [p["classification"] for p in patterns if p.get("classification")]
            preferred_periods = [p["period"] for p in patterns if p.get("period")]
            
            # Build query conditions
            conditions = ["o.accessioned = 1", "pi.iiifurl IS NOT NULL"]
            
            if preferred_classifications:
                class_list = "', '".join(preferred_classifications[:3])  # Top 3
                conditions.append(f"o.classification IN ('{class_list}')")
            
            if preferred_periods:
                period_conditions = []
                for period in preferred_periods[:2]:  # Top 2 periods
                    if period == 'Ancient':
                        period_conditions.append("o.beginyear < 1500")
                    elif period == 'Classical':
                        period_conditions.append("o.beginyear BETWEEN 1500 AND 1800")
                    elif period == 'Modern':
                        period_conditions.append("o.beginyear BETWEEN 1800 AND 1900")
                    elif period == 'Contemporary':
                        period_conditions.append("o.beginyear >= 1900")
                
                if period_conditions:
                    conditions.append(f"({' OR '.join(period_conditions)})")
            
            # Exclude already seen artworks
            conditions.append(f"""
                o.objectid NOT IN (
                    SELECT CAST(artwork_id AS INT64) 
                    FROM `{self.preferences_table}` 
                    WHERE session_id = '{session_id}'
                )
            """)
            
            where_clause = " AND ".join(conditions)
            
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
            WHERE {where_clause}
            ORDER BY RAND()
            LIMIT {limit}
            """
            
            result = self.bq_client.query(query).to_dataframe()
            
            recommendations = []
            for _, row in result.iterrows():
                artwork = self._row_to_artwork(row)
                recommended = RecommendedArtwork(
                    artwork=artwork,
                    relevance_score=0.8,  # Default high relevance for matched preferences
                    explanation=f"Based on your preference for {artwork.classification or 'this style'}",
                    similarity_reasons=[
                        artwork.classification or "Unknown",
                        artwork.creation_date or "this time period"
                    ]
                )
                recommendations.append(recommended)
            
            return recommendations
            
        except Exception as e:
            logger.error(f"Error getting personalized recommendations: {e}")
            return await self._get_diverse_recommendations(limit)
    
    async def _get_diverse_recommendations(self, limit: int) -> List[RecommendedArtwork]:
        """Get diverse artworks for new users"""
        try:
            query = f"""
            WITH diverse_sample AS (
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
                    ROW_NUMBER() OVER (PARTITION BY o.classification ORDER BY RAND()) as rn
                FROM `{self.dataset_id}.objects` o
                LEFT JOIN `{self.dataset_id}.objects_constituents` oc 
                    ON o.objectid = oc.objectid AND oc.roletype = 'artist'
                LEFT JOIN `{self.dataset_id}.constituents` c 
                    ON oc.constituentid = c.constituentid
                LEFT JOIN `{self.dataset_id}.published_images` pi 
                    ON o.objectid = pi.objectid AND pi.viewtype = 'primary'
                WHERE o.accessioned = 1 
                    AND pi.iiifurl IS NOT NULL
                    AND o.classification IS NOT NULL
            )
            SELECT *
            FROM diverse_sample
            WHERE rn <= 2  -- Max 2 per classification for diversity
            ORDER BY RAND()
            LIMIT {limit}
            """
            
            result = self.bq_client.query(query).to_dataframe()
            
            recommendations = []
            for _, row in result.iterrows():
                artwork = self._row_to_artwork(row)
                recommended = RecommendedArtwork(
                    artwork=artwork,
                    relevance_score=0.6,  # Lower for diverse recommendations
                    explanation="A great example to help discover your taste",
                    similarity_reasons=["diverse selection", "popular choice"]
                )
                recommendations.append(recommended)
            
            return recommendations
            
        except Exception as e:
            logger.error(f"Error getting diverse recommendations: {e}")
            return []
    
    def _row_to_artwork(self, row) -> Artwork:
        """Convert database row to Artwork model"""
        base_url = row.get('iiifurl', '')
        return Artwork(
            id=str(row.get('objectid', '')),
            title=row.get('title', 'Untitled'),
            artist_name=row.get('artist_name'),
            artist_dates=row.get('artist_dates'),
            creation_date=row.get('displaydate'),
            medium=row.get('medium'),
            dimensions=row.get('dimensions'),
            classification=row.get('classification'),
            description=row.get('description', ''),  # Added description field
            image_url=f"{base_url}/full/600,/0/default.jpg" if base_url else "",
            thumbnail_url=f"{base_url}/full/300,/0/default.jpg" if base_url else ""
        )
    
    def _create_default_profile(self, session_id: str) -> UserProfile:
        """Create a default profile for new users"""
        return UserProfile(
            session_id=session_id,
            personality_summary="Just starting your art discovery journey!",
            style_preferences=[],
            color_preferences=[],
            mood_preferences=[],
            recommended_artists=[],
            confidence_score=0.1,
            created_at=datetime.now()
        )
    
    def _create_fallback_analysis(self, preferred_artworks: List[Dict]) -> Dict[str, Any]:
        """Create fallback analysis when Gemini fails"""
        return {
            "personality_summary": "Developing a unique taste in art through exploration",
            "style_preferences": [],
            "color_preferences": [],
            "mood_preferences": [],
            "recommended_artists": [],
            "confidence_score": 0.5
        }
    
    def _parse_style_preferences(self, styles: List[Dict]) -> List[StylePreference]:
        """Parse style preferences from analysis"""
        return [
            StylePreference(
                style_name=style.get("style_name", ""),
                confidence=style.get("confidence", 0.5),
                description=style.get("description", ""),
                example_artworks=[]
            )
            for style in styles
        ]
    
    def _parse_color_preferences(self, colors: List[Dict]) -> List[ColorPreference]:
        """Parse color preferences from analysis"""
        return [
            ColorPreference(
                color_name=color.get("color_name", ""),
                hex_code=color.get("hex_code", "#000000"),
                frequency=color.get("frequency", 0.5)
            )
            for color in colors
        ]
    
    def _parse_mood_preferences(self, moods: List[Dict]) -> List[MoodPreference]:
        """Parse mood preferences from analysis"""
        return [
            MoodPreference(
                mood=mood.get("mood", ""),
                strength=mood.get("strength", 0.5),
                description=mood.get("description", "")
            )
            for mood in moods
        ]
