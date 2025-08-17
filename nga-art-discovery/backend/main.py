from fastapi import FastAPI, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from typing import List, Optional, Dict, Any
import os
import logging
from datetime import datetime
import uuid

# Google Cloud imports
from google.cloud import bigquery
from google.auth import default
import vertexai
from vertexai.generative_models import GenerativeModel

# Local imports
from services.artwork_service import ArtworkService
from services.preference_service import PreferenceService
from services.recommendation_service import RecommendationService
from services.quiz_service import QuizService
from services.saved_artworks_service import SavedArtworksService
from models.schemas import (
    ArtworkPair, PreferenceData, UserProfile, 
    RecommendationResponse, QuizSession
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(
    title="NGA Art Discovery API",
    description="AI-powered art discovery and preference learning platform",
    version="1.0.0"
)

# Configure CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3000",  # React development server
        "https://nga-discovery-frontend-*.run.app",  # Cloud Run frontend
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global service instances
artwork_service = None
preference_service = None
recommendation_service = None
quiz_service = None
saved_artworks_service = None

# Initialize Google Cloud services
@app.on_event("startup")
async def startup_event():
    """Initialize services on startup"""
    global artwork_service, preference_service, recommendation_service, quiz_service, saved_artworks_service
    
    try:
        # Initialize credentials - same pattern as curator app
        try:
            credentials, project = default()
            vertexai.init(project="nga-open")
            bigquery_client = bigquery.Client(project="nga-open", credentials=credentials)
            logger.info("Using default credentials for Cloud Run")
        except Exception:
            # Fallback for local development
            if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
                from google.oauth2 import service_account
                credentials = service_account.Credentials.from_service_account_file(
                    os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
                )
                vertexai.init(project="nga-open", credentials=credentials)
                bigquery_client = bigquery.Client(project="nga-open", credentials=credentials)
                logger.info("Using service account credentials for local development")
            else:
                raise Exception("No valid credentials found")
        
        # Initialize Gemini models
        gemini_pro = GenerativeModel("gemini-1.5-pro")
        gemini_flash = GenerativeModel("gemini-1.5-flash")
        
        # Initialize services
        artwork_service = ArtworkService(bigquery_client, gemini_pro, gemini_flash)
        preference_service = PreferenceService(bigquery_client)
        recommendation_service = RecommendationService(bigquery_client, gemini_pro)
        quiz_service = QuizService(bigquery_client)
        saved_artworks_service = SavedArtworksService(bigquery_client)
        
        logger.info("All services initialized successfully")
        
    except Exception as e:
        logger.error(f"Failed to initialize services: {e}")
        raise e

# Health check endpoint
@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "timestamp": datetime.now().isoformat()}

# Quiz endpoints
@app.post("/quiz/start", response_model=QuizSession)
async def start_quiz():
    """Start a new quiz session"""
    try:
        session_id = str(uuid.uuid4())
        # Initialize quiz session in database if needed
        return QuizSession(
            session_id=session_id,
            current_step=1,
            total_steps=10,
            started_at=datetime.now()
        )
    except Exception as e:
        logger.error(f"Error starting quiz: {e}")
        raise HTTPException(status_code=500, detail="Failed to start quiz")

@app.get("/quiz/pair/{session_id}")
async def get_quiz_question(
    session_id: str,
    step: int = 1,
    difficulty: int = 1
):
    """Get a quiz question with artwork options for the frontend"""
    try:
        if not artwork_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        pair = await artwork_service.get_comparison_pair(
            session_id=session_id,
            step=step,
            difficulty=difficulty
        )
        
        # Convert to format expected by frontend
        return {
            "question": pair.question or "Which artwork do you prefer?",
            "artworks": [
                {
                    "artwork_id": pair.artwork_a.id,
                    "title": pair.artwork_a.title,
                    "artist": pair.artwork_a.artist_name,
                    "image_url": pair.artwork_a.image_url,
                    "thumbnail_url": pair.artwork_a.thumbnail_url,
                    "creation_date": pair.artwork_a.creation_date,
                    "medium": pair.artwork_a.medium,
                    "classification": pair.artwork_a.classification
                },
                {
                    "artwork_id": pair.artwork_b.id,
                    "title": pair.artwork_b.title,
                    "artist": pair.artwork_b.artist_name,
                    "image_url": pair.artwork_b.image_url,
                    "thumbnail_url": pair.artwork_b.thumbnail_url,
                    "creation_date": pair.artwork_b.creation_date,
                    "medium": pair.artwork_b.medium,
                    "classification": pair.artwork_b.classification
                }
            ],
            "step": pair.step,
            "difficulty": pair.difficulty
        }
    except Exception as e:
        logger.error(f"Error getting quiz question: {e}")
        raise HTTPException(status_code=500, detail="Failed to get quiz question")

@app.get("/api/quiz/pair", response_model=ArtworkPair)
async def get_artwork_pair(
    session_id: str,
    step: int = 1,
    difficulty: int = 1
):
    """Get a pair of artworks for comparison (original API format)"""
    try:
        if not artwork_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        pair = await artwork_service.get_comparison_pair(
            session_id=session_id,
            step=step,
            difficulty=difficulty
        )
        return pair
    except Exception as e:
        logger.error(f"Error getting artwork pair: {e}")
        raise HTTPException(status_code=500, detail="Failed to get artwork pair")

@app.post("/quiz/preference")
async def record_quiz_preference(request: Dict[str, Any]):
    """Record user's quiz preference (frontend format)"""
    try:
        if not preference_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
        
        # Extract data from frontend request format
        session_id = request.get("session_id")
        artwork_id = request.get("artwork_id")
        preference_type = request.get("preference_type", "preferred")
        
        if not session_id or not artwork_id:
            raise HTTPException(status_code=400, detail="Missing required fields")
        
        # Convert to internal format
        preference_data = PreferenceData(
            session_id=session_id,
            artwork_id=artwork_id,
            preference_score=1.0 if preference_type == "preferred" else 0.0,
            interaction_type="quiz_choice",
            step=request.get("step", 1)
        )
        
        await preference_service.record_preference(preference_data)
        return {"status": "success", "message": "Preference recorded"}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error recording quiz preference: {e}")
        raise HTTPException(status_code=500, detail="Failed to record preference")

@app.post("/api/quiz/preference")
async def record_preference(preference: PreferenceData):
    """Record user's artwork preference (original API format)"""
    try:
        if not preference_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        await preference_service.record_preference(preference)
        return {"status": "success", "message": "Preference recorded"}
    except Exception as e:
        logger.error(f"Error recording preference: {e}")
        raise HTTPException(status_code=500, detail="Failed to record preference")

# Profile and recommendations endpoints
@app.get("/api/profile/{session_id}", response_model=UserProfile)
async def get_user_profile(session_id: str):
    """Get user's art taste profile"""
    try:
        if not recommendation_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        profile = await recommendation_service.generate_user_profile(session_id)
        return profile
    except Exception as e:
        logger.error(f"Error getting user profile: {e}")
        raise HTTPException(status_code=500, detail="Failed to get user profile")

@app.get("/api/recommendations/{session_id}", response_model=RecommendationResponse)
async def get_recommendations(session_id: str, limit: int = 12):
    """Get personalized artwork recommendations"""
    try:
        if not recommendation_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        recommendations = await recommendation_service.get_recommendations(
            session_id=session_id,
            limit=limit
        )
        return recommendations
    except Exception as e:
        logger.error(f"Error getting recommendations: {e}")
        raise HTTPException(status_code=500, detail="Failed to get recommendations")

# Artwork exploration endpoints
@app.get("/api/artworks/search")
async def search_artworks(
    q: Optional[str] = None,
    style: Optional[str] = None,
    period: Optional[str] = None,
    artist: Optional[str] = None,
    limit: int = 20
):
    """Search artworks with filters"""
    try:
        if not artwork_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        results = await artwork_service.search_artworks(
            query=q,
            style=style,
            period=period,
            artist=artist,
            limit=limit
        )
        return results
    except Exception as e:
        logger.error(f"Error searching artworks: {e}")
        raise HTTPException(status_code=500, detail="Failed to search artworks")

@app.get("/api/artworks/{artwork_id}")
async def get_artwork_details(artwork_id: str):
    """Get detailed information about a specific artwork"""
    try:
        if not artwork_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        artwork = await artwork_service.get_artwork_details(artwork_id)
        if not artwork:
            raise HTTPException(status_code=404, detail="Artwork not found")
            
        return artwork
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting artwork details: {e}")
        raise HTTPException(status_code=500, detail="Failed to get artwork details")

# Saved artworks endpoints
@app.post("/api/saved-artworks")
async def save_artwork(request: Dict[str, Any]):
    """Save an artwork to user's collection"""
    try:
        if not saved_artworks_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
        
        session_id = request.get("session_id")
        artwork_id = request.get("artwork_id")
        artwork_data = request.get("artwork_data", {})
        
        if not session_id or not artwork_id:
            raise HTTPException(status_code=400, detail="Missing required fields")
        
        success = await saved_artworks_service.save_artwork(session_id, artwork_id, artwork_data)
        
        if success:
            return {"status": "success", "message": "Artwork saved"}
        else:
            raise HTTPException(status_code=500, detail="Failed to save artwork")
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error saving artwork: {e}")
        raise HTTPException(status_code=500, detail="Failed to save artwork")

@app.get("/api/saved-artworks/{session_id}")
async def get_saved_artworks(session_id: str):
    """Get all saved artworks for a user session"""
    try:
        if not saved_artworks_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
        
        artworks = await saved_artworks_service.get_saved_artworks(session_id)
        return {"artworks": artworks, "count": len(artworks)}
        
    except Exception as e:
        logger.error(f"Error getting saved artworks: {e}")
        raise HTTPException(status_code=500, detail="Failed to get saved artworks")

@app.get("/api/saved-artworks/{session_id}/count")
async def get_saved_count(session_id: str):
    """Get count of saved artworks for a user session"""
    try:
        if not saved_artworks_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
        
        count = await saved_artworks_service.get_saved_count(session_id)
        return {"count": count}
        
    except Exception as e:
        logger.error(f"Error getting saved count: {e}")
        raise HTTPException(status_code=500, detail="Failed to get saved count")

@app.delete("/api/saved-artworks/{session_id}/{artwork_id}")
async def remove_saved_artwork(session_id: str, artwork_id: str):
    """Remove an artwork from user's collection"""
    try:
        if not saved_artworks_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
        
        success = await saved_artworks_service.remove_artwork(session_id, artwork_id)
        
        if success:
            return {"status": "success", "message": "Artwork removed"}
        else:
            raise HTTPException(status_code=404, detail="Artwork not found in collection")
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error removing artwork: {e}")
        raise HTTPException(status_code=500, detail="Failed to remove artwork")

# Chat endpoint for conversational art guide
@app.post("/api/chat")
async def chat_with_art_guide(
    message: str,
    session_id: str,
    context: Optional[Dict[str, Any]] = None
):
    """Chat with AI art guide"""
    try:
        if not recommendation_service:
            raise HTTPException(status_code=503, detail="Service not initialized")
            
        response = await recommendation_service.chat_with_guide(
            message=message,
            session_id=session_id,
            context=context or {}
        )
        return {"response": response}
    except Exception as e:
        logger.error(f"Error in chat: {e}")
        raise HTTPException(status_code=500, detail="Failed to process chat message")

# Error handlers
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    logger.error(f"Global exception handler: {exc}")
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"}
    )

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=port,
        reload=os.environ.get("ENVIRONMENT") == "development"
    )
