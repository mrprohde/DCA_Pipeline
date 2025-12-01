# /home/devon/smart-camera-dca/api.py
#
# DCA Hub API Gateway Service (dca_hub_api)
# Responsibility: Receive data from client cameras, save the file to the shared volume,
# and push the file path onto the Redis queue for the DCA Engine to process.
# This keeps the API endpoint fast and non-blocking (resilient).

import os
import time
import redis
from fastapi import FastAPI, UploadFile, File, HTTPException
from starlette.responses import JSONResponse
from pathlib import Path
from typing import Dict, Any

# --- 1. Configuration (Read from Environment Variables) ---
# The path where files are saved. This MUST match the volume mount
# (e.g., /app/event_captures) and be shared with the dca_engine container.
UPLOAD_DIR = os.environ.get("UPLOAD_DIR", "event_captures")

# Redis Configuration (Used for asynchronous queuing)
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")  # 'redis' is the service name in docker-compose
REDIS_PORT = int(os.environ.get("REDIS_PORT", 6379))
REDIS_QUEUE_NAME = "dca_process_queue"  # The list name the Engine worker monitors

# --- 2. Initialization ---
app = FastAPI()

# Global Redis Connection
r: redis.Redis = None 

# Attempt to connect to Redis on startup
@app.on_event("startup")
async def startup_event():
    """Initializes the Redis connection when the API server starts."""
    global r
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        r.ping()
        print(f"[{time.strftime('%H:%M:%S')}] ✅ Redis connection successful at {REDIS_HOST}:{REDIS_PORT}")
    except Exception as e:
        # Note: We do not crash the server here, but mark the failure. 
        # Uploads will be rejected until Redis is available (handled in the POST endpoint).
        print(f"[{time.strftime('%H:%M:%S')}] ❌ ERROR: Failed to connect to Redis. Queueing is disabled. {e}")


# --- 3. Endpoints ---

@app.get("/")
def read_root() -> Dict[str, str]:
    """Simple health check endpoint for the API Gateway."""
    redis_status = "down"
    try:
        if r and r.ping():
            redis_status = "ok"
    except Exception:
        pass # Redis failed to respond

    return {
        "status": "ok",
        "service": "DCA API Gateway",
        "redis_status": redis_status # Critical: Shows health of the message queue
    }

@app.post("/upload/frame/{camera_id}")
async def upload_frame(camera_id: str, file: UploadFile = File(...)) -> JSONResponse:
    """
    Receives an image from a remote camera, saves it to the shared volume, 
    and queues the path for the DCA Engine. This is the main ingestion endpoint.
    """
    
    # Input Validation
    if not file.content_type.startswith('image/'):
        raise HTTPException(status_code=400, detail="File must be an image.")

    # 1. Prepare File Path
    # Create dated subdirectory for clean file management
    date_path = Path(UPLOAD_DIR) / camera_id / time.strftime("%Y-%m-%d")
    date_path.mkdir(parents=True, exist_ok=True) 
    
    # Create unique filename: CameraID_EpochTime_OriginalName
    timestamp = int(time.time())
    file_extension = Path(file.filename).suffix if file.filename else '.jpg'
    final_file_name = f"{camera_id}_{timestamp}_{Path(file.filename).stem}{file_extension}"
    file_path = date_path / final_file_name
    
    # CRITICAL: Path used by the Engine container (must be relative to /app)
    container_file_path = f"/app/{file_path}"
    
    # 2. Save the Image to the shared volume
    try:
        # Use FastAPI's recommended chunked reading/writing for robustness
        with open(file_path, "wb") as f:
            while chunk := await file.read(8192): # Read in 8KB chunks
                f.write(chunk)
            
    except Exception as e:
        print(f"[{time.strftime('%H:%M:%S')}] ❌ File save error for {camera_id}: {e}")
        raise HTTPException(status_code=500, detail="Could not save file to shared volume.")
    
    # 3. Push the file path to Redis Queue
    if r is None:
        raise HTTPException(status_code=503, detail="Queue unavailable (Redis not connected).")
        
    try:
        # lpush adds the item to the left (head) of the queue.
        r.lpush(REDIS_QUEUE_NAME, container_file_path) 
        print(f"[{time.strftime('%H:%M:%S')}] ✅ Frame queued from {camera_id}. Path: {container_file_path}")
        
        return JSONResponse(content={
            "message": "Image received, saved, and queued for processing.",
            "camera_id": camera_id,
            "queue_name": REDIS_QUEUE_NAME,
            "file_path": container_file_path
        })
        
    except Exception as e:
        # CRITICAL Resilience Step: If queueing fails, delete the saved file to prevent orphans
        try:
            os.remove(file_path)
            print(f"[{time.strftime('%H:%M:%S')}] ❌ Redis push failed: {e}. Deleted orphan file: {file_path}")
        except Exception:
            # If deletion also fails, at least we know the main error.
            pass
            
        raise HTTPException(status_code=503, detail="Queue unavailable. Event not logged.")
