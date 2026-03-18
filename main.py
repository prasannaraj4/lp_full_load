import firebase_admin
from firebase_admin import credentials, firestore
from google.cloud import bigquery
import json
from datetime import datetime, timezone

# --- 1. CONFIGURATION ---
JSON_FILE = 'service-account-json-key.json'
PROJECT_ID = "mezzingo-analytics-022026"
DATASET_ID = "lp_bronze"

# Target table for the single-column JSON output
DELTA_TABLE = f"{PROJECT_ID}.{DATASET_ID}.bronze_delta_raw2"
LOG_TABLE = f"{PROJECT_ID}.{DATASET_ID}.pipeline_logs"

def run_full_load():
    # --- 2. INITIALIZATION ---
    cred = credentials.Certificate(JSON_FILE)
    if not firebase_admin._apps:
        firebase_admin.initialize_app(cred)
    db = firestore.client()
    bq_client = bigquery.Client.from_service_account_json(JSON_FILE)

    start_time = datetime.now(timezone.utc)
    
    # --- 3. THE LOGIC: FETCH ALL---
    collection_name = "users"
    print(f"Fetching all documents from {collection_name} collection...")
    docs = db.collection(collection_name).stream()

    rows_to_insert = []
    
    for doc in docs:
        full_data = doc.to_dict()
        
        # Helper to handle non-serializable types like GeoPoint or Datetime
        def json_serial(obj):
            if isinstance(obj, datetime):
                return obj.isoformat()
            if "GeoPoint" in str(type(obj)):
                return {"latitude": obj.latitude, "longitude": obj.longitude}
            return str(obj)

        # Create the row structure matching your Image 2
        # We put everything inside a single 'data' string
        row = {
            "event_time": start_time.isoformat(), # Optional metadata
            "collection": collection_name,               # Optional metadata
            "document_id": doc.id,
            "data": json.dumps(full_data, default=json_serial) # ALL data in 1 column
        }
        rows_to_insert.append(row)

    # --- 4. DATA INGESTION: BIGQUERY LOAD ---
    if rows_to_insert:
        try:
            # We use autodetect=True so BigQuery creates the 'data' column as a STRING
            job_config = bigquery.LoadJobConfig(
                autodetect=True, 
                write_disposition="WRITE_TRUNCATE" 
            )
            load_job = bq_client.load_table_from_json(rows_to_insert, DELTA_TABLE, job_config=job_config)
            load_job.result() 
            
            status = "SUCCESS"
            count = len(rows_to_insert)
        except Exception as e:
            status = f"ERROR: {str(e)[:100]}"
            count = 0
    else:
        status = "NO_DATA_FOUND"
        count = 0

    # --- 5. LOGGING ---
    log_entry = [{
        "execution_time": start_time.isoformat(),
        "records_processed": count,
        "status": status,
        "pipeline_name": "full_json_ingestion"
    }]
    
    log_config = bigquery.LoadJobConfig(autodetect=True, write_disposition="WRITE_APPEND")
    bq_client.load_table_from_json(log_entry, LOG_TABLE, job_config=log_config).result()
    print(f"✅ Process finished. Status: {status} | Records: {count}")

if __name__ == "__main__":
    run_full_load()
