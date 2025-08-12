#!/usr/bin/env python3
"""
Simple test script to check if the backend can start and basic imports work.
"""

import sys
import os

# Add backend directory to Python path
backend_dir = os.path.join(os.path.dirname(__file__), 'backend')
sys.path.insert(0, backend_dir)

def test_imports():
    """Test if all required modules can be imported."""
    print("Testing imports...")
    
    try:
        import fastapi
        print("✅ FastAPI imported successfully")
    except ImportError as e:
        print(f"❌ Failed to import FastAPI: {e}")
        return False

    try:
        import uvicorn
        print("✅ Uvicorn imported successfully")
    except ImportError as e:
        print(f"❌ Failed to import Uvicorn: {e}")
        return False

    try:
        from google.cloud import bigquery
        print("✅ Google Cloud BigQuery imported successfully")
    except ImportError as e:
        print(f"❌ Failed to import BigQuery: {e}")
        return False

    try:
        import google.generativeai as genai
        print("✅ Google Generative AI imported successfully")
    except ImportError as e:
        print(f"❌ Failed to import Generative AI: {e}")
        return False

    return True

def test_app_creation():
    """Test if the FastAPI app can be created."""
    print("\nTesting app creation...")
    
    try:
        from main import app
        print("✅ FastAPI app created successfully")
        print(f"✅ App routes: {len(app.routes)} routes defined")
        return True
    except Exception as e:
        print(f"❌ Failed to create app: {e}")
        return False

if __name__ == "__main__":
    print("NGA Art Discovery Backend Test")
    print("=" * 40)
    
    success = True
    
    # Test imports
    if not test_imports():
        success = False
    
    # Test app creation
    if not test_app_creation():
        success = False
    
    print("\n" + "=" * 40)
    if success:
        print("✅ All tests passed! Backend is ready for testing.")
        print("\nTo start the backend server, run:")
        print("cd backend && uvicorn main:app --reload")
    else:
        print("❌ Some tests failed. Please check the error messages above.")
    
    sys.exit(0 if success else 1)
