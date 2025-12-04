# /home/devon/smart-camera-dca/api.py

import os
import time
import json
from datetime import datetime
import uuid
import shutil

# Correct imports: JSONResponse is part of fastapi.responses (no need for a trailing X)
from fastapi import FastAPI, UploadFile, File, Form, HTTPException, Depends
from fastapi.responses import JSONResponse 
# Pydantic is no longer needed at the top level since we are using Form()
# No need for pydantic.dataclasses or BaseModel when using the explicit Form approach

# Redis import
import redis
from redis.exceptions import ConnectionError as RedisConnectionError

# --- 1. Configuration (Environment Variables) ---

REDIS_HOST = os.environ.get("REDIS_HOST")
REDIS_QUEUE_NAME = os.environ.get("REDIS_QUEUE_NAME", "dca_process_queue")
# Local path where uploaded files are stored temporarily
UPLOAD_DIR = "/app/event_captures" 
# Ensure the upload directory exists
os.makedirs(UPLOAD_DIR, exist_ok=True) 

# --- 2. Global State ---

# Redis connection instance
r = None

# FastAPI app instance
app = FastAPI()

# --- 3. Standardized Ingestion Protocol (NOTE: No Pydantic model needed here now) ---
# We define the protocol fields directly in the ingestion endpoint using Form(...)


# --- 4. Dependencies (Redis Connection Checker) ---

def get_redis_connection():
    """Initializes and returns the Redis connection, checking for availability."""
    global r
    if r is None:
        try:
            r = redis.Redis(host=REDIS_HOST, port=6379, db=0, decode_responses=True)
            r.ping()
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔗 Connected to Redis.")
        except RedisConnectionError as e:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ ERROR: Could not connect to Redis: {e}")
            raise HTTPException(status_code=503, detail="Service Unavailable: Redis queue connection failed.")
    return r

# --- 5. Health Check Endpoint ---

@app.get("/health")
def health_check(r: redis.Redis = Depends(get_redis_connection)):
    """Simple health check for the API and Redis connection."""
    try:
        if r.ping():
            return {"status": "ok", "redis_status": "connected", "queue": REDIS_QUEUE_NAME}
    except Exception:
        raise HTTPException(status_code=503, detail="Redis connection failed.")


# --- 6. Core Ingestion Endpoint (FINAL MODIFICATION) ---

@app.post("/ingest")
async def upload_file(
    # 📝 1. File Upload (Image/Video)
    file: UploadFile = File(...), 
    
    # 📝 2. Metadata (Explicitly mapped from Form Data)
    # Required Fields
    camera_id: str = Form(...),
    timestamp: float = Form(...),
    
    # Optional Metadata Fields (with defaults)
    device_type: str = Form("PiZero2W"),
    location: str = Form("unknown"),
    capabilities: str = Form("PiCamera-3"),
    trigger_method: str = Form("motion"),
    
    # 📝 3. Dependency injection to check Redis connection
    r: redis.Redis = Depends(get_redis_connection)
):
    """
    Receives a detection event (file + metadata) and places it on the Redis queue for processing.
    """
    client_id = camera_id # Use the directly available variable
    
    # 1. Save the Incoming File Locally
    # Generate a unique filename using CameraID and a UUID
    file_extension = file.filename.split('.')[-1].lower() if file.filename else 'jpg'
    unique_filename = f"{client_id}_{uuid.uuid4()}.{file_extension}"
    file_path = os.path.join(UPLOAD_DIR, unique_filename)

    try:
        # Use shutil for efficient file writing
        with open(file_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)
        os.chmod(file_path, 0o777)
            
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 💾 File received from {client_id}: {unique_filename}")

    except Exception as e:
        print(f"ERROR: Failed to save file {unique_filename}: {e}")
        raise HTTPException(status_code=500, detail="Failed to save file.")

    # 2. Prepare the Queue Job
    # Manually reconstruct the payload dictionary from the function parameters
    job_payload = {
        "camera_id": camera_id,
        "timestamp": timestamp,
        "device_type": device_type,
        "location": location,
        "capabilities": capabilities,
        "trigger_method": trigger_method,
        "file_path": file_path, # Add the locally saved path
    }
    
    job_json = json.dumps(job_payload)

    # 3. Push to Redis Queue
    try:
        r.rpush(REDIS_QUEUE_NAME, job_json)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ⬆️ Job queued successfully for {client_id}.")
        
        return JSONResponse(
            status_code=202,
            content={"message": "Detection received and queued.", "file": unique_filename}
        )
    except Exception as e:
        # If queuing fails, we must clean up the saved file
        os.remove(file_path)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ FATAL: Failed to queue job. Deleted file {file_path}. Error: {e}")
        raise HTTPException(status_code=503, detail="Failed to queue job, file deleted.")
