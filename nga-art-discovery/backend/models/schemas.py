from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any
from datetime import datetime
from enum import Enum

class InteractionType(str, Enum):
    QUIZ_CHOICE = "quiz_choice"
    LIKE = "like"
    DISLIKE = "dislike"
    SAVE = "save"
    SHARE = "share"

class DifficultyLevel(int, Enum):
    BEGINNER = 1
    INTERMEDIATE = 2
    ADVANCED = 3

# Artwork models
class Artwork(BaseModel):
    id: str = Field(..., description="Unique artwork identifier")
    title: str = Field(..., description="Artwork title")
    artist_name: Optional[str] = Field(None, description="Artist name")
    artist_dates: Optional[str] = Field(None, description="Artist life dates")
    creation_date: Optional[str] = Field(None, description="When artwork was created")
    medium: Optional[str] = Field(None, description="Artwork medium/materials")
    dimensions: Optional[str] = Field(None, description="Artwork dimensions")
    classification: Optional[str] = Field(None, description="Artwork type/classification")
    image_url: str = Field(..., description="IIIF image URL")
    thumbnail_url: Optional[str] = Field(None, description="Thumbnail image URL")
    description: Optional[str] = Field(None, description="Beginner-friendly description")
    mood_tags: List[str] = Field(default=[], description="Emotional/mood tags")
    style_keywords: List[str] = Field(default=[], description="Style-related keywords")
    color_palette: List[str] = Field(default=[], description="Dominant colors")

class ArtworkPair(BaseModel):
    artwork_a: Artwork
    artwork_b: Artwork
    question: Optional[str] = Field(None, description="Comparison question")
    step: int = Field(..., description="Quiz step number")
    difficulty: DifficultyLevel = Field(DifficultyLevel.BEGINNER, description="Comparison difficulty")

# User interaction models
class PreferenceData(BaseModel):
    session_id: str = Field(..., description="Quiz session identifier")
    artwork_id: str = Field(..., description="Preferred artwork ID")
    rejected_artwork_id: Optional[str] = Field(None, description="Rejected artwork ID")
    preference_score: float = Field(..., ge=0.0, le=1.0, description="Preference strength (0-1)")
    interaction_type: InteractionType = Field(..., description="Type of interaction")
    step: int = Field(..., description="Quiz step when preference was recorded")
    timestamp: datetime = Field(default_factory=datetime.now)

class QuizSession(BaseModel):
    session_id: str = Field(..., description="Unique session identifier")
    current_step: int = Field(1, description="Current quiz step")
    total_steps: int = Field(10, description="Total quiz steps")
    started_at: datetime = Field(default_factory=datetime.now)
    completed_at: Optional[datetime] = Field(default=None, description="When quiz was completed")

# User profile models
class StylePreference(BaseModel):
    style_name: str = Field(..., description="Style/movement name")
    confidence: float = Field(..., ge=0.0, le=1.0, description="Confidence in preference")
    description: str = Field(..., description="User-friendly explanation")
    example_artworks: List[str] = Field(default=[], description="Example artwork IDs")

class ColorPreference(BaseModel):
    color_name: str = Field(..., description="Color name")
    hex_code: str = Field(..., description="Hex color code")
    frequency: float = Field(..., ge=0.0, le=1.0, description="How often user prefers this color")

class MoodPreference(BaseModel):
    mood: str = Field(..., description="Mood/emotion name")
    strength: float = Field(..., ge=0.0, le=1.0, description="Preference strength")
    description: str = Field(..., description="What this mood means to the user")

class UserProfile(BaseModel):
    session_id: str = Field(..., description="Session identifier")
    personality_summary: str = Field(..., description="AI-generated personality summary")
    style_preferences: List[StylePreference] = Field(default=[], description="Preferred art styles")
    color_preferences: List[ColorPreference] = Field(default=[], description="Preferred colors")
    mood_preferences: List[MoodPreference] = Field(default=[], description="Preferred moods/emotions")
    recommended_artists: List[str] = Field(default=[], description="Recommended artist names")
    confidence_score: float = Field(..., ge=0.0, le=1.0, description="Profile confidence")
    created_at: datetime = Field(default_factory=datetime.now)

# Recommendation models
class RecommendedArtwork(BaseModel):
    artwork: Artwork
    relevance_score: float = Field(..., ge=0.0, le=1.0, description="How relevant to user preferences")
    explanation: str = Field(..., description="Why this artwork is recommended")
    similarity_reasons: List[str] = Field(default=[], description="Specific similarity reasons")

class RecommendationResponse(BaseModel):
    session_id: str = Field(..., description="Session identifier")
    recommendations: List[RecommendedArtwork] = Field(..., description="Recommended artworks")
    total_count: int = Field(..., description="Total available recommendations")
    next_page_token: Optional[str] = Field(None, description="Token for pagination")

# Search and exploration models
class SearchFilters(BaseModel):
    query: Optional[str] = Field(None, description="Text search query")
    styles: List[str] = Field(default=[], description="Style filters")
    periods: List[str] = Field(default=[], description="Time period filters")
    artists: List[str] = Field(default=[], description="Artist filters")
    colors: List[str] = Field(default=[], description="Color filters")
    moods: List[str] = Field(default=[], description="Mood filters")

class SearchResult(BaseModel):
    artworks: List[Artwork] = Field(..., description="Found artworks")
    total_count: int = Field(..., description="Total matching results")
    filters_applied: SearchFilters = Field(..., description="Applied filters")
    suggested_filters: Dict[str, List[str]] = Field(default={}, description="Suggested additional filters")

# Chat models
class ChatMessage(BaseModel):
    role: str = Field(..., description="Message role (user/assistant)")
    content: str = Field(..., description="Message content")
    timestamp: datetime = Field(default_factory=datetime.now)
    metadata: Dict[str, Any] = Field(default={}, description="Additional message metadata")

class ChatRequest(BaseModel):
    message: str = Field(..., description="User message")
    session_id: str = Field(..., description="Session identifier")
    context: Dict[str, Any] = Field(default={}, description="Additional context")

class ChatResponse(BaseModel):
    response: str = Field(..., description="AI response")
    suggested_questions: List[str] = Field(default=[], description="Suggested follow-up questions")
    related_artworks: List[str] = Field(default=[], description="Related artwork IDs")

# Analytics models
class UserInteraction(BaseModel):
    session_id: str = Field(..., description="Session identifier")
    interaction_type: InteractionType = Field(..., description="Type of interaction")
    target_id: str = Field(..., description="Target artwork/content ID")
    metadata: Dict[str, Any] = Field(default={}, description="Additional interaction data")
    timestamp: datetime = Field(default_factory=datetime.now)

# Error models
class ErrorResponse(BaseModel):
    error_code: str = Field(..., description="Error code")
    message: str = Field(..., description="Human-readable error message")
    details: Optional[Dict[str, Any]] = Field(None, description="Additional error details")
    timestamp: datetime = Field(default_factory=datetime.now)

# Success response
class SuccessResponse(BaseModel):
    status: str = Field(default="success", description="Success status")
    message: str = Field(..., description="Success message")
    data: Optional[Dict[str, Any]] = Field(None, description="Additional response data")
