#!/bin/bash

# NGA Art Discovery - Development Server Launcher
# This script starts both the FastAPI backend and React frontend for development

echo "🎨 Starting NGA Art Discovery Development Environment"
echo "=================================================="

# Check if virtual environment exists
VENV_PATH="/Users/dslans/NGA_opendata/.venv"
if [ ! -d "$VENV_PATH" ]; then
    echo "❌ Virtual environment not found at $VENV_PATH"
    echo "Please make sure your Python virtual environment is set up correctly."
    exit 1
fi

# Check if node_modules exists
if [ ! -d "frontend/node_modules" ]; then
    echo "❌ Frontend dependencies not installed"
    echo "Please run: cd frontend && npm install"
    exit 1
fi

# Source the virtual environment
echo "🐍 Activating Python virtual environment..."
source $VENV_PATH/bin/activate

# Function to handle cleanup
cleanup() {
    echo -e "\n🛑 Shutting down servers..."
    kill $BACKEND_PID 2>/dev/null
    kill $FRONTEND_PID 2>/dev/null
    echo "✅ Servers stopped"
    exit 0
}

# Set up trap for cleanup on script exit
trap cleanup SIGINT SIGTERM

# Start the backend server in background
echo "🚀 Starting FastAPI backend server on http://localhost:8000"
cd backend
uvicorn main:app --reload --host 0.0.0.0 --port 8000 &
BACKEND_PID=$!
cd ..

# Wait a moment for backend to start
sleep 2

# Start the frontend server in background
echo "⚛️  Starting React frontend server on http://localhost:3000"
cd frontend
npm start &
FRONTEND_PID=$!
cd ..

echo ""
echo "✅ Development servers are starting up!"
echo ""
echo "📍 Frontend: http://localhost:3000"
echo "📍 Backend API: http://localhost:8000"
echo "📍 API Docs: http://localhost:8000/docs"
echo ""
echo "Press Ctrl+C to stop all servers"
echo ""

# Wait for both processes
wait $BACKEND_PID $FRONTEND_PID
