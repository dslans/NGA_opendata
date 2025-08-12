# Art Style Discovery Tool
*An AI-powered educational platform to help art newcomers find their personal taste*

## Project Overview
Create an interactive web application that uses the National Gallery of Art's open data to guide users through discovering their artistic preferences without requiring prior art knowledge.

## Core Features

### 1. Visual Preference Quiz
- **"Show, Don't Tell" Approach**: Present pairs of artwork images and ask users to simply pick which they prefer
- **No Art Jargon**: Questions like "Which feels more peaceful to you?" instead of "Do you prefer Impressionism?"
- **Progressive Difficulty**: Start with very different styles (abstract vs realistic) and gradually get more nuanced
- **LLM Integration**: Use multimodal models to analyze user choices and identify patterns in color preferences, composition styles, subject matter, and emotional tone

### 2. Smart Style Matching
- **Personality-Based Recommendations**: 
  - "You seem drawn to bold, energetic compositions - you might love Van Gogh's dynamic brushwork"
  - "Your choices suggest you appreciate subtle details and calm scenes - try exploring Dutch Golden Age paintings"
- **Beginner-Friendly Explanations**: Use LLMs to generate accessible descriptions that avoid art history terminology
- **Visual Similarity Search**: Find artworks that match the visual patterns the user gravitates toward

### 3. Personalized Learning Paths
- **"Your Art Journey"**: Create custom learning sequences based on user preferences
- **Story-Driven Discovery**: Frame art history as engaging narratives rather than dry facts
- **Interactive Comparisons**: "You loved this Monet - here's how his style evolved over time" with side-by-side image analysis

### 4. Conversational Art Guide
- **AI Art Buddy**: A friendly chatbot that can discuss artworks in the user's language level
- **Natural Questions**: Users can ask "Why do I like this?" or "Show me more like this"
- **Contextual Storytelling**: Generate engaging stories about artists' lives, historical context, and artistic techniques

## Technical Implementation

### Data Processing Pipeline
```
NGA Open Data → Image Analysis → Style Vectors → User Preference Mapping
```

### LLM Components
- **Vision-Language Model**: Analyze visual elements and emotional content of artworks
- **Content Generator**: Create beginner-friendly descriptions and narratives
- **Recommendation Engine**: Match user preferences to artists and styles
- **Conversational Interface**: Natural language interaction about art

### User Experience Flow
1. **Welcome & Quick Start**: "Let's find art you'll love - no experience needed!"
2. **Visual Preference Discovery**: Interactive image selection process
3. **Style Reveal**: "Your artistic personality" with personalized recommendations
4. **Guided Exploration**: Deep dive into preferred artists and movements
5. **Learning Path**: Structured journey to expand artistic knowledge

## Educational Benefits

### For Complete Beginners
- **Confidence Building**: Start with personal taste rather than "correct" answers
- **Accessible Language**: Explain concepts without intimidating terminology
- **Visual Learning**: Learn through seeing rather than reading about art

### Progressive Learning
- **Foundation First**: Establish personal connections before introducing art history
- **Contextual Knowledge**: Learn about techniques and movements through preferred artworks
- **Cross-Cultural Exposure**: Discover diverse artistic traditions based on visual preferences

### Engagement Strategies
- **Gamification**: Achievement badges for exploring new styles or time periods
- **Social Sharing**: "My Art Profile" - shareable results with favorite discoveries
- **Surprise Discoveries**: "You might not expect to like this, but based on your choices..."

## Implementation with Gemini + BigQuery

### Data Pipeline Architecture
```
NGA Data (BigQuery) → Gemini Analysis → Enhanced BigQuery Tables → User Recommendations
```

### Key BigQuery Tables Structure
```sql
-- Enhanced artwork analysis table
CREATE TABLE `art_discovery.artwork_analysis` AS (
  artwork_id STRING,
  title STRING,
  artist_name STRING,
  image_url STRING,
  gemini_visual_analysis JSON,  -- Color palette, composition, style elements
  gemini_mood_tags ARRAY<STRING>,  -- ["peaceful", "energetic", "mysterious"]
  gemini_beginner_description STRING,  -- Friendly, jargon-free explanation
  style_vector ARRAY<FLOAT64>,  -- For similarity matching
  created_date TIMESTAMP
);

-- User preference tracking
CREATE TABLE `art_discovery.user_preferences` AS (
  user_id STRING,
  session_id STRING,
  artwork_id STRING,
  preference_score FLOAT64,  -- 1.0 for loved, 0.0 for disliked
  interaction_type STRING,  -- "quiz_choice", "like", "save"
  timestamp TIMESTAMP
);
```

### Gemini Integration Examples

#### 1. Artwork Analysis Pipeline
```python
import vertexai
from vertexai.generative_models import GenerativeModel

# Initialize Gemini Pro Vision
model = GenerativeModel("gemini-pro-vision")

def analyze_artwork_with_gemini(image_url, metadata):
    prompt = f"""
    Analyze this artwork for someone who's new to art. Consider:
    
    Title: {metadata['title']}
    Artist: {metadata['artist']}
    
    Provide analysis as JSON:
    {{
        "visual_elements": {{
            "dominant_colors": ["color1", "color2"],
            "composition_style": "description",
            "brushwork": "description",
            "lighting": "description"
        }},
        "emotional_tone": ["mood1", "mood2"],
        "beginner_description": "friendly 2-3 sentence description",
        "style_keywords": ["keyword1", "keyword2"],
        "similar_to": "what everyday thing this reminds you of"
    }}
    
    Use simple, engaging language that a complete beginner would understand.
    """
    
    response = model.generate_content([image_url, prompt])
    return parse_gemini_json_response(response.text)
```

#### 2. User Preference Analysis
```python
def analyze_user_preferences(user_id):
    # Query BigQuery for user's liked artworks
    query = f"""
    WITH user_likes AS (
        SELECT a.*, ua.preference_score
        FROM `art_discovery.artwork_analysis` a
        JOIN `art_discovery.user_preferences` ua ON a.artwork_id = ua.artwork_id
        WHERE ua.user_id = '{user_id}' AND ua.preference_score > 0.7
    )
    SELECT 
        ARRAY_AGG(gemini_mood_tags) as mood_preferences,
        ARRAY_AGG(gemini_visual_analysis) as visual_patterns
    FROM user_likes
    """
    
    results = bigquery_client.query(query).result()
    
    # Use Gemini to analyze patterns
    gemini_prompt = f"""
    Based on this user's art preferences, create a personality profile:
    
    Liked artworks data: {results}
    
    Generate a friendly explanation of their artistic taste and recommend 
    3 specific artists they should explore next, with reasons why.
    """
    
    return model.generate_content(gemini_prompt)
```

#### 3. Real-time Recommendation Engine
```sql
-- BigQuery ML for similarity matching
CREATE MODEL `art_discovery.artwork_similarity_model`
OPTIONS(
  model_type='KMEANS',
  num_clusters=50
) AS
SELECT * FROM `art_discovery.artwork_analysis`
WHERE style_vector IS NOT NULL;

-- Find similar artworks
CREATE OR REPLACE FUNCTION get_similar_artworks(user_vector ARRAY<FLOAT64>)
RETURNS ARRAY<STRUCT<artwork_id STRING, similarity_score FLOAT64>>
LANGUAGE js AS """
  // Vector similarity calculation using BigQuery ML
""";
```

### Gemini-Powered Features

#### Conversational Art Guide
```python
def chat_with_art_guide(user_message, user_context, artwork_context):
    system_prompt = """
    You're a friendly art guide helping someone new to art discover what they love. 
    Use simple language, tell engaging stories, and always relate back to their 
    personal taste. Avoid art jargon unless you explain it simply.
    
    User's art preferences: {user_context}
    Current artwork context: {artwork_context}
    """
    
    full_prompt = f"{system_prompt}\n\nUser: {user_message}"
    response = GenerativeModel("gemini-pro").generate_content(full_prompt)
    return response.text
```

#### Dynamic Quiz Generation
```python
def generate_comparison_quiz(difficulty_level, user_history):
    prompt = f"""
    Create an art comparison quiz for difficulty level {difficulty_level}.
    
    User's previous choices suggest they like: {user_history}
    
    Select 2 artworks from the database that will help refine their preferences.
    Provide the comparison question in friendly, curious language.
    """
    
    # Query BigQuery for appropriate artwork pairs
    # Generate Gemini-powered question text
```

### Performance Optimizations

#### BigQuery Optimization
- **Partitioned Tables**: Partition by date for user interactions
- **Clustered Tables**: Cluster artwork data by style/period for faster queries
- **Materialized Views**: Pre-compute popular similarity matches
- **Caching Strategy**: Cache Gemini responses for repeated artwork analyses

#### Gemini Usage Optimization
- **Batch Processing**: Analyze multiple artworks in single Gemini calls
- **Response Caching**: Store Gemini analyses in BigQuery to avoid re-processing
- **Model Selection**: Use Gemini Flash for quick preference matching, Pro for detailed analysis

### Sample User Flow with Tech Stack

1. **Quiz Start**: React frontend calls FastAPI endpoint
2. **BigQuery Query**: Fetch diverse artwork pairs for comparison
3. **Gemini Enhancement**: Generate friendly comparison questions
4. **User Choice**: Store preference in BigQuery user_preferences table
5. **Real-time Analysis**: Gemini analyzes choice patterns
6. **BigQuery ML**: Find similar artworks using vector similarity
7. **Personalized Results**: Gemini generates explanation of user's taste profile
8. **Recommendation Engine**: Serve personalized artist/artwork suggestions

This architecture leverages BigQuery's analytical power for pattern recognition while using Gemini's multimodal capabilities for the educational and conversational aspects that make art accessible to beginners.

### Preference Discovery
*"Between these two paintings, which draws your eye more?"*
- [Shows abstract Kandinsky vs realistic Vermeer]
- User picks Vermeer
- AI notes: User prefers realistic detail, domestic scenes, soft lighting

### Style Explanation
*"You seem to love paintings that feel like peaceful moments frozen in time. This style is called 'genre painting' - artists like Vermeer specialized in capturing quiet, everyday scenes with incredible detail."*

### Artist Introduction
*"Since you loved that Vermeer, meet Johannes Vermeer - a Dutch painter who lived 400 years ago. He only painted about 35 paintings in his whole life, but each one is like a perfect, glowing moment. Want to see his most famous work?"*

## Technology Stack

### Core Technologies
- **Frontend**: React with interactive image galleries and smooth animations
- **Backend**: Python with FastAPI for serving recommendations
- **AI Models**: 
  - **Gemini Pro Vision** for multimodal artwork analysis and visual understanding
  - **Gemini Pro** for conversational interactions and educational content generation
  - **Gemini Flash** for quick preference matching and real-time responses
- **Data Platform**: Google Cloud with BigQuery as the primary data warehouse
- **Vector Search**: BigQuery ML Vector Search or Vertex AI Vector Search for similarity matching

### Data Integration & Processing
- **BigQuery Analytics**: 
  - SQL-based analysis of user preferences and artwork patterns
  - Real-time aggregation of user interaction data
  - Complex joins between artwork metadata, user preferences, and similarity scores
- **Gemini Integration**: 
  - Batch processing artwork descriptions with Gemini Pro
  - Real-time image analysis with Gemini Pro Vision
  - Conversational responses with context from BigQuery queries
- **Cloud Functions**: Serverless processing for image analysis and preference scoring

### BigQuery Schema Optimization
- **Artwork Analysis Table**: Store Gemini-generated visual analysis (colors, style, mood, composition)
- **User Preference Vectors**: Track user choices and generate preference embeddings
- **Similarity Matrices**: Pre-computed artwork similarity scores for fast recommendations
- **Educational Content**: LLM-generated beginner-friendly descriptions and stories

## Success Metrics
- **Engagement**: Time spent exploring recommended artworks
- **Discovery**: Number of new artists/styles users explore
- **Learning**: User confidence in discussing art preferences
- **Retention**: Return visits to continue art exploration

## Future Enhancements
- **Museum Integration**: "Find these styles at museums near you"
- **Artist Deep Dives**: Immersive experiences about specific artists
- **Community Features**: Share discoveries and discuss favorites
- **Augmented Reality**: Visualize artworks in your space
- **Educational Partnerships**: Integration with schools and cultural institutions

This project transforms the intimidating world of art into an approachable, personalized discovery experience that builds genuine appreciation through individual taste rather than imposed knowledge.