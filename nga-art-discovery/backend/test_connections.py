#!/usr/bin/env python3
"""
Test script to verify Google Cloud connections for NGA Art Discovery
"""
import os
from pathlib import Path

# Load environment first
from dotenv import load_dotenv
load_dotenv(Path(__file__).parent / ".env")

def test_bigquery_connection():
    """Test BigQuery connection and dataset access"""
    try:
        from google.cloud import bigquery
        from google.oauth2 import service_account
        
        print("🔍 Testing BigQuery Connection...")
        print(f"   Project: {os.getenv('GOOGLE_CLOUD_PROJECT')}")
        print(f"   Dataset: {os.getenv('BQ_DATASET')}")
        print(f"   Credentials: {os.getenv('GOOGLE_APPLICATION_CREDENTIALS')}")
        
        # Initialize credentials
        creds_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS')
        if creds_path and not os.path.isabs(creds_path):
            creds_path = str(Path(__file__).parent / creds_path)
            
        credentials = service_account.Credentials.from_service_account_file(creds_path)
        client = bigquery.Client(project=os.getenv('GOOGLE_CLOUD_PROJECT'), credentials=credentials)
        
        # Test dataset access
        dataset_id = f"{os.getenv('GOOGLE_CLOUD_PROJECT')}.{os.getenv('BQ_DATASET')}"
        dataset = client.get_dataset(dataset_id)
        print(f"✅ Dataset accessed: {dataset.dataset_id}")
        
        # Test table listing
        tables = list(client.list_tables(dataset))
        print(f"✅ Found {len(tables)} tables in dataset")
        for table in tables[:5]:  # Show first 5 tables
            print(f"   - {table.table_id}")
        
        # Test a simple query
        query = f"""
        SELECT COUNT(*) as total_objects
        FROM `{dataset_id}.objects`
        WHERE accessioned = 1
        LIMIT 1
        """
        
        query_job = client.query(query)
        result = list(query_job)
        if result:
            print(f"✅ Sample query successful: {result[0].total_objects} accessioned objects")
        
        return True
        
    except Exception as e:
        print(f"❌ BigQuery connection failed: {str(e)}")
        return False

def test_vertex_ai_connection():
    """Test Vertex AI connection"""
    try:
        import vertexai
        from vertexai.generative_models import GenerativeModel
        from google.oauth2 import service_account
        
        print("\n🤖 Testing Vertex AI Connection...")
        print(f"   Project: {os.getenv('VERTEX_AI_PROJECT', os.getenv('GOOGLE_CLOUD_PROJECT'))}")
        print(f"   Location: {os.getenv('VERTEX_AI_LOCATION', 'us-central1')}")
        
        # Initialize credentials
        creds_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS')
        if creds_path and not os.path.isabs(creds_path):
            creds_path = str(Path(__file__).parent / creds_path)
            
        credentials = service_account.Credentials.from_service_account_file(creds_path)
        
        # Initialize Vertex AI
        vertexai.init(
            project=os.getenv('VERTEX_AI_PROJECT', os.getenv('GOOGLE_CLOUD_PROJECT')),
            location=os.getenv('VERTEX_AI_LOCATION', 'us-central1'),
            credentials=credentials
        )
        
        # Test model initialization
        model_name = 'gemini-2.5-flash'
        model = GenerativeModel(model_name)
        print("✅ Vertex AI initialized successfully")
        print(f"✅ Gemini model loaded: {model_name}")
        
        # Test a simple generation (optional)
        try:
            response = model.generate_content("Hello, this is a test. Please respond with 'Connection successful!'")
            if response.text:
                print(f"✅ Sample generation: {response.text.strip()}")
        except Exception as e:
            print(f"⚠️  Model initialization OK, but generation test failed: {str(e)}")
        
        return True
        
    except Exception as e:
        print(f"❌ Vertex AI connection failed: {str(e)}")
        return False

def main():
    print("NGA Art Discovery - Connection Test")
    print("=" * 50)
    
    bigquery_ok = test_bigquery_connection()
    vertex_ok = test_vertex_ai_connection()
    
    print("\n" + "=" * 50)
    if bigquery_ok and vertex_ok:
        print("🎉 All connections successful! Your setup is ready.")
    else:
        print("❌ Some connections failed. Please check your configuration.")
        if not bigquery_ok:
            print("   - Check BigQuery credentials and dataset access")
        if not vertex_ok:
            print("   - Check Vertex AI credentials and project permissions")

if __name__ == "__main__":
    main()
