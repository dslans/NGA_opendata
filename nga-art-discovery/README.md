# NGA Art Discovery Platform

An AI-powered art discovery platform that helps users find their personal taste in art through interactive quizzes and personalized recommendations using the National Gallery of Art's open data collection.

## Project Structure

```
nga-art-discovery/
├── backend/                 # Python FastAPI backend
│   ├── main.py             # Main FastAPI application
│   ├── models/             # Pydantic models and schemas
│   ├── services/           # Business logic services
│   ├── requirements.txt    # Python dependencies
│   └── Dockerfile         # Backend container
├── frontend/               # React frontend
│   ├── src/               # Source code
│   ├── public/            # Static assets
│   ├── package.json       # Node.js dependencies
│   └── Dockerfile         # Frontend container
├── docker-compose.yml     # Development environment
└── README.md              # This file
```

## Technology Stack

### Backend
- **FastAPI**: Modern Python web framework
- **Google Cloud BigQuery**: Data warehouse for NGA collection
- **Vertex AI (Gemini)**: AI models for analysis and recommendations
- **Pydantic**: Data validation and serialization
- **Redis**: Session storage and caching

### Frontend
- **React 18**: Modern React with hooks
- **React Router**: Client-side routing
- **Styled Components**: CSS-in-JS styling
- **Framer Motion**: Smooth animations
- **Axios**: HTTP client for API calls

### Infrastructure
- **Docker**: Containerization
- **Google Cloud Run**: Serverless deployment
- **Terraform**: Infrastructure as Code
- **Artifact Registry**: Container image storage

## Features

### 🎯 Visual Preference Quiz
- Interactive artwork comparison interface
- Progressive difficulty levels
- AI-powered question generation
- Real-time preference tracking

### 🤖 AI-Powered Analysis
- Gemini-based preference analysis
- Personalized taste profiles
- Intelligent artwork recommendations
- Natural language explanations

### 🖼️ Artwork Exploration
- High-quality IIIF images
- Detailed artwork information
- Artist biographies and context
- Related artwork suggestions

### 💬 Conversational Art Guide
- AI chat interface
- Personalized art discussions
- Educational content delivery
- Follow-up question suggestions

## Quick Start

### Prerequisites
- Docker and Docker Compose
- Google Cloud SDK (for local development)
- Node.js 18+ (for local frontend development)
- Python 3.11+ (for local backend development)

### Development Setup

1. **Clone and navigate to the project:**
   ```bash
   cd /Users/dslans/NGA_opendata/nga-art-discovery
   ```

2. **Set up environment variables:**
   ```bash
   # Copy example environment file
   cp .env.example .env
   
   # Edit with your Google Cloud credentials
   export GOOGLE_APPLICATION_CREDENTIALS="path/to/your/service-account.json"
   ```

3. **Start the development environment:**
   ```bash
   docker-compose up --build
   ```

4. **Access the applications:**
   - Frontend: http://localhost:3000
   - Backend API: http://localhost:8000
   - API Documentation: http://localhost:8000/docs

### Local Development (without Docker)

#### Backend
```bash
cd backend
python -m venv venv
source venv/bin/activate  # On Windows: venv\\Scripts\\activate
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```

#### Frontend
```bash
cd frontend
npm install
npm start
```

## API Documentation

The FastAPI backend provides automatic API documentation:

- **Interactive docs**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc

### Key Endpoints

- `POST /api/quiz/start` - Start a new quiz session
- `GET /api/quiz/pair` - Get artwork pair for comparison
- `POST /api/quiz/preference` - Record user preference
- `GET /api/profile/{session_id}` - Get user's art taste profile
- `GET /api/recommendations/{session_id}` - Get personalized recommendations
- `POST /api/chat` - Chat with AI art guide
- `GET /api/artworks/search` - Search artworks

## Data Pipeline

The application leverages your existing BigQuery infrastructure:

1. **Data Source**: NGA Open Data (17 CSV tables)
2. **Processing**: Python services with BigQuery integration
3. **AI Enhancement**: Vertex AI Gemini for analysis
4. **Storage**: User preferences in BigQuery tables
5. **Caching**: Redis for session management

## Testing

### Backend Tests
```bash
cd backend
pytest
```

### Frontend Tests
```bash
cd frontend
npm test
```

### Integration Tests
```bash
docker-compose -f docker-compose.test.yml up --build
```

## Deployment

The project is designed to deploy to Google Cloud Run using your existing infrastructure:

### Prerequisites
- Terraform configuration from main project
- Google Cloud project with enabled APIs
- Service account with appropriate permissions

### Deploy to Cloud Run
```bash
# Build and push containers
gcloud builds submit --config cloudbuild.yaml

# Deploy using Terraform (from main project)
terraform apply
```

## Configuration

### Environment Variables

#### Backend
- `GOOGLE_APPLICATION_CREDENTIALS`: Path to service account JSON
- `PORT`: Server port (default: 8000)
- `ENVIRONMENT`: Environment name (development/production)

#### Frontend
- `REACT_APP_API_URL`: Backend API URL
- `REACT_APP_ENVIRONMENT`: Environment name

### BigQuery Configuration

The application uses your existing `nga_open_data` dataset with additional tables:

- `user_preferences`: User interaction tracking
- `user_profiles`: AI-generated taste profiles
- `artwork_analysis`: Gemini-enhanced artwork metadata

## Monitoring and Logs

### Development
- Backend logs: `docker-compose logs backend`
- Frontend logs: `docker-compose logs frontend`

### Production
- Cloud Run logs via Google Cloud Console
- BigQuery job monitoring
- Vertex AI usage tracking

## Contributing

1. Create feature branch from `nga-discovery`
2. Make changes with proper tests
3. Ensure Docker builds pass
4. Submit PR with description

### Code Style
- Backend: Black formatter, isort imports
- Frontend: Prettier, ESLint
- Commits: Conventional commit format

## Architecture Decisions

### Why React over Streamlit?
- **Visual-First Experience**: Art discovery is inherently visual
- **Mobile Experience**: Better responsive design capabilities
- **Smooth Interactions**: Animations and transitions for artwork comparisons
- **User Engagement**: App-like experience for consumer-facing tool

### Why Separate from Curator App?
- **Different Audiences**: Discovery (general public) vs Curator (experts)
- **Different UX Requirements**: Simple/engaging vs feature-rich/analytical
- **Independent Scaling**: Different traffic patterns and requirements
- **Technology Optimization**: Each app uses best-fit technology

## Roadmap

### Phase 1: MVP (Current)
- ✅ Basic quiz functionality
- ✅ AI preference analysis
- ✅ Simple recommendations
- ✅ Core infrastructure

### Phase 2: Enhanced Features
- Advanced artwork filtering
- Social sharing capabilities
- Learning path recommendations
- Multi-language support

### Phase 3: Advanced AI
- Computer vision artwork analysis
- Style vector embeddings
- Collaborative filtering
- Behavioral prediction

### Phase 4: Community Features
- User profiles and collections
- Community artwork discussions
- Expert curator insights
- Museum integration

## Support

- **Issues**: Create GitHub issue with reproduction steps
- **Questions**: Use GitHub discussions
- **Security**: Email security issues privately

## License

This project uses the National Gallery of Art's open data, which is available under [Creative Commons Zero (CC0)](https://creativecommons.org/publicdomain/zero/1.0/) license.

---

*Built with ❤️ for art discovery and education*
