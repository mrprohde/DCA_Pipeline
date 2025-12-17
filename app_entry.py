import os
import time
import json
from datetime import datetime
import uuid
import shutil
import redis
from typing import List, Dict, Any # <-- Ensure Dict and Any are here

# === START NEW IMPORTS FOR RQ ===
from rq import Queue
# === END NEW IMPORTS ===

# SQL Alchemy and Session components for database access
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, Session
from fastapi.responses import JSONResponse
from fastapi import FastAPI, UploadFile, File, Form, HTTPException, Depends, status

# CRITICAL FIX 1: Use the correct Pydantic Schema names
# These models define the structure of data sent/received over the API
from dca_models import (
    EventLog, ActionRule,
    EventLogRead, ActionRuleRead,
    PaginationParams, CameraHealthSchema,
    ActionRuleCreate, ActionRuleUpdate
)

# --- 1. Configuration (Environment Variables) ---

# Redis host resolved from docker-compose service name
REDIS_HOST = os.environ.get("REDIS_HOST")
# The name of the RQ queue that the worker listens to
REDIS_QUEUE_NAME = os.environ.get("REDIS_QUEUE_NAME", "dca_process_queue")
# Local path within the container where uploaded files are stored temporarily
UPLOAD_DIR = "/app/event_captures"
# Ensure the upload directory exists for file storage
os.makedirs(UPLOAD_DIR, exist_ok=True)

# --- 2. Global State ---

# Redis connection instance (lazily initialized)
r = None
# === NEW GLOBAL: RQ Queue instance (lazily initialized) ===
q = None

# --- NEW: DB Connection Setup and Session Dependency ---

# Primary PostgreSQL database connection string
PRIMARY_DB_URL = os.environ.get("PRIMARY_DB_URL", "postgresql://dcauser:dcapass@dca_db_server/dca_db")

# SQLAlchemy Engine and Session Local
# PrimaryEngine handles the connection pool to PostgreSQL
PrimaryEngine = create_engine(PRIMARY_DB_URL, pool_pre_ping=True)
# SessionLocal is the factory for creating database sessions
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=PrimaryEngine)

# Dependency function to get a DB session
def get_db():
    """
    Dependency that yields an SQLAlchemy session for use in FastAPI endpoints.
    Ensures the session is properly closed after the request is finished.
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# FastAPI app instance
app = FastAPI(
    title="DCA API Gateway",
    description="Primary API for ingesting events, checking health, and managing rules.",
    version="1.0.0",
)

# --- 4. Dependencies (Redis Connection Checker) ---

def get_redis_connection():
    """
    Initializes the global Redis connection and RQ Queue instance.
    Raises HTTPException if connection fails, ensuring no API endpoint runs without a queue.
    """
    global r, q # Include q in globals
    if r is None:
        try:
            from redis.exceptions import ConnectionError as RedisConnectionError
            # Connect to Redis using the host defined in docker-compose
            r = redis.Redis(host=REDIS_HOST, port=6379, db=0, decode_responses=True)
            r.ping() # Check the connection
            # === NEW: Initialize the RQ Queue object ===
            q = Queue(REDIS_QUEUE_NAME, connection=r)
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔗 Connected to Redis and RQ Queue: {REDIS_QUEUE_NAME}.")
        except RedisConnectionError as e:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ ERROR: Could not connect to Redis: {e}")
            raise HTTPException(status_code=503, detail="Service Unavailable: Redis queue connection failed.")
    return r

# --- 5. Health Check Endpoint ---

@app.get("/health", summary="Check API and Queue Health")
def health_check(r: redis.Redis = Depends(get_redis_connection)):
    """
    Simple health check for the API and Redis connection.
    If this endpoint succeeds, both the API and the Redis Queue are confirmed operational.
    """
    try:
        if r.ping():
            return {"status": "ok", "redis_status": "connected", "queue": REDIS_QUEUE_NAME}
    except Exception:
        raise HTTPException(status_code=503, detail="Redis connection failed.")

# === NEW ENDPOINT: Webhook Receiver (Action Result Handler) ===
@app.post("/action_result", status_code=status.HTTP_200_OK, summary="Receives action results from the worker.")
async def handle_webhook(
    # The worker sends a simple JSON payload defined in its ActionRule seed data
    payload: Dict[str, Any]
):
    """
    Placeholder endpoint to receive webhooks from the worker (ActionRule execution).
    Accepts POST requests and returns 200 OK to signal success to the worker.
    """
    print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Webhook received from Worker. Rule Payload Keys: {payload.keys()}")
    # We log the receipt and return success status
    return {"status": "success", "message": "Action result received."}
# =============================================================


# --- 6. Core Ingestion Endpoint (ASYNCHRONOUS WEB-QUEUE PATTERN) ---

@app.post("/ingest", status_code=status.HTTP_202_ACCEPTED, summary="Ingest camera event and queue for processing.")
async def upload_file(
    # 📝 1. File Upload (Image/Video) from multipart form data
    file: UploadFile = File(...),

    # 📝 2. Metadata (Explicitly mapped from Form Data)
    camera_id: str = Form(...),
    timestamp: float = Form(...),
    device_type: str = Form("PiZero2W"),
    location: str = Form("unknown"),
    capabilities: str = Form("PiCamera-3"),
    trigger_method: str = Form("motion"),

    # 📝 3. Dependency injection to ensure Redis connection is active
    r: redis.Redis = Depends(get_redis_connection)
):
    """
    Receives a detection event (file + metadata) and immediately places it on the Redis queue for asynchronous processing.
    Returns 202 ACCEPTED immediately, preventing client timeout.
    """
    global q # Access the global RQ Queue object

    client_id = camera_id

    # 1. Save the Incoming File Locally
    file_extension = file.filename.split('.')[-1].lower() if file.filename else 'jpg'
    unique_filename = f"{client_id}_{uuid.uuid4()}.{file_extension}"
    file_path = os.path.join(UPLOAD_DIR, unique_filename)

    try:
        # Write the uploaded file content to the local file path
        with open(file_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)
        # Ensure the worker running on a different container can access and delete this file
        os.chmod(file_path, 0o777)

        print(f"[{datetime.now().strftime('%H:%M:%S')}] 💾 File received from {client_id}: {unique_filename}")

    except Exception as e:
        print(f"ERROR: Failed to save file {unique_filename}: {e}")
        raise HTTPException(status_code=500, detail="Failed to save file.")

    # 2. Prepare the Queue Job Payload
    job_payload = {
        "camera_id": camera_id,
        "timestamp": timestamp,
        "device_type": device_type,
        "location": location,
        "capabilities": capabilities,
        "trigger_method": trigger_method,
        "image_path": file_path, # Path to the saved file for the worker to access
    }

    # 3. Push to Redis Queue using the RQ enqueue method
    try:
        # === CRITICAL W-Q-W LOGIC ===
        # Enqueue tells the worker what function to run and what arguments to pass (the payload)
        q.enqueue( 
            'worker_runner.process_payload', # String reference to the worker's processing function
            job_payload # Pass the dictionary payload
        )
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ⬆️ Job queued successfully for {client_id}.")

        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={"message": "Detection received and queued for processing.", "file": unique_filename}
        )
    except Exception as e:
        # If queuing fails, the saved file must be cleaned up to prevent orphaned files
        os.remove(file_path)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ FATAL: Failed to queue job. Deleted file {file_path}. Error: {e}")
        raise HTTPException(status_code=503, detail="Failed to queue job, file deleted.")

# --- NEW: Data Access Layer (DAL) Endpoints for Event Review ---

@app.get("/events", response_model=List[EventLogRead], summary="Retrieve a paginated list of all detection events.")
def get_events(skip: int = 0, limit: int = 50, db: Session = Depends(get_db)):
    """
    Retrieves a paginated list of logged events from the PostgreSQL database.
    Results are ordered by EventID descending to show newest events first.
    """
    events = db.query(EventLog).order_by(EventLog.EventID.desc()).offset(skip).limit(limit).all()
    return events

@app.get("/events/{event_id}", response_model=EventLogRead, summary="Retrieve details for a single event.")
def get_event_by_id(event_id: int, db: Session = Depends(get_db)):
    """
    Retrieves details for a single event using its unique EventID.
    """
    event = db.query(EventLog).filter(EventLog.EventID == event_id).first()
    if event is None:
        raise HTTPException(status_code=404, detail="Event not found")
    return event

# --- ACTION RULE CRUD ENDPOINTS (Management Layer) ---

@app.get("/rules", response_model=List[ActionRuleRead], summary="Retrieve a list of all action rules.")
def get_action_rules(db: Session = Depends(get_db)):
    """
    Retrieves all current action rules from the database for the Management page.
    """
    rules = db.query(ActionRule).all()
    return rules

@app.post("/rules", response_model=ActionRuleRead, status_code=status.HTTP_201_CREATED, summary="Create a new Action Rule.")
def create_action_rule(rule: ActionRuleCreate, db: Session = Depends(get_db)):
    """
    Creates a new Action Rule based on the Pydantic ActionRuleCreate schema.
    A Classification can only have one rule to prevent action conflicts.
    """
    # Prevent duplicate rules based on classification to enforce clear action logic
    if db.query(ActionRule).filter(ActionRule.Classification == rule.Classification).first():
        raise HTTPException(status_code=400, detail=f"Rule for classification '{rule.Classification}' already exists.")

    # Create the SQLAlchemy object, add to session, commit, and return the final object
    db_rule = ActionRule(**rule.model_dump())
    db.add(db_rule)
    db.commit()
    db.refresh(db_rule)
    return db_rule

@app.put("/rules/{rule_id}", response_model=ActionRuleRead, summary="Update an existing Action Rule.")
def update_action_rule(rule_id: int, rule_update: ActionRuleUpdate, db: Session = Depends(get_db)):
    """
    Updates an existing Action Rule using its RuleID.
    Allows partial updates (PATCH functionality) by excluding unset fields from the Pydantic model.
    """
    db_rule = db.query(ActionRule).filter(ActionRule.RuleID == rule_id).first()
    if db_rule is None:
        raise HTTPException(status_code=404, detail="Action Rule not found.")

    # Update attributes using the Pydantic model's data, ignoring fields not provided in the request
    update_data = rule_update.model_dump(exclude_unset=True)
    for key, value in update_data.items():
        setattr(db_rule, key, value)

    db.commit()
    db.refresh(db_rule)
    return db_rule

@app.delete("/rules/{rule_id}", status_code=status.HTTP_204_NO_CONTENT, summary="Delete an Action Rule by ID.")
def delete_action_rule(rule_id: int, db: Session = Depends(get_db)):
    """
    Deletes an Action Rule using its RuleID. Returns 204 No Content upon successful deletion.
    """
    db_rule = db.query(ActionRule).filter(ActionRule.RuleID == rule_id).first()
    if db_rule is None:
        # Still raise 404 if the rule doesn't exist
        raise HTTPException(status_code=404, detail="Action Rule not found.")

    db.delete(db_rule)
    db.commit()
    # FastAPI automatically handles the 204 response when no content is returned
