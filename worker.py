# /home/devon/smart-camera-dca/worker.py

import os
import threading
import time
import json
import logging
from datetime import datetime

# Database and ORM imports
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Text, Boolean
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError
from sqlalchemy.types import JSON # FIX: Use generic JSON type instead of PostgreSQL-specific JSONB

from dca_models import Base, EventLog, ActionRule, CameraHealth, OutboxEntry, EventLogSchema, ActionRuleSchema


# ✅ NEW IMPORTS for Robust Image Loading
from PIL import Image
import numpy as np

# Computer Vision imports
import cv2
from ultralytics import YOLO

# Redis import
import redis

# --- 1. Configuration (Environment Variables) ---

# Database URLs from environment variables (set in docker-compose.yml)
PRIMARY_DB_URL = os.environ.get("PRIMARY_DB_URL")
OUTBOX_DB_URL = os.environ.get("OUTBOX_DB_URL")
REDIS_HOST = os.environ.get("REDIS_HOST")
REDIS_QUEUE_NAME = os.environ.get("REDIS_QUEUE_NAME", "dca_process_queue")

# Global state for SQLAlchemy, Redis, and YOLO model
#Base = declarative_base()
PrimaryEngine = None
OutboxEngine = None
OutboxSessionLocal = None
model = None # YOLO model instance

# --- 2. Database Setup Functions ---

def setup_primary_db():
    """Initializes the PostgreSQL primary database connection and creates tables with retries."""
    global PrimaryEngine
    
    # Configuration is correctly indented
    MAX_RETRIES = 10
    RETRY_DELAY = 5 # seconds

    for attempt in range(MAX_RETRIES):
        try:
            PrimaryEngine = create_engine(PRIMARY_DB_URL, pool_pre_ping=True)  
            
            # Test connection before table creation
            PrimaryEngine.connect().close()
            
            # This next line is what causes the tables to be created
            Base.metadata.create_all(bind=PrimaryEngine)
            
            print("[{}] ✅ Primary DB (PostgreSQL) setup complete.".format(datetime.now().strftime('%H:%M:%S')))
            return # Success, exit the function
        
        except OperationalError as e:
            if attempt < MAX_RETRIES - 1:
                # OperationalError means DB is not reachable/ready (connection refused)
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚠️ Primary DB connection failed (Attempt {attempt + 1}/{MAX_RETRIES}). Retrying in {RETRY_DELAY}s. Error: {e}")
                time.sleep(RETRY_DELAY)
            else:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] FATAL ERROR: Could not connect to Primary DB after {MAX_RETRIES} attempts. Shutting down. Error: {e}")
                exit(1) # Fail the worker startup if the core database is unavailable
        
        except Exception as e:
            # Handle other errors (e.g., if create_all fails for permission reasons)
            print(f"[{datetime.now().strftime('%H:%M:%S')}] FATAL ERROR during DB setup: {e}")
            exit(1)

# The function ENDS here.

def setup_outbox_db():
    """Initializes the SQLite outbox database connection and creates tables."""
    global OutboxEngine, OutboxSessionLocal
    try:
        OutboxEngine = create_engine(OUTBOX_DB_URL, connect_args={"check_same_thread": False})
        Base.metadata.create_all(bind=OutboxEngine)
        OutboxSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=OutboxEngine)
        print("[{}] ✅ Outbox DB (SQLite) setup complete.".format(datetime.now().strftime('%H:%M:%S')))
    except Exception as e:
        print(f"FATAL ERROR: Could not connect to Outbox DB: {e}")

def get_db():
    """Dependency for getting a DB session for the Primary DB."""
    SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=PrimaryEngine)
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# --- 3. SQLAlchemy Models (Schema) ---
# removed -functionality coming from dca_models.py 


# --- 4. Outbox Retry Worker (Unchanged) ---

def retry_worker():
    """Background thread worker to periodically retry sending cached Outbox entries to the Primary DB."""
    while True:
        time.sleep(30) # Wait 30 seconds before retrying
        
        if PrimaryEngine is None:
            continue
        
        outbox_db = None
        try:
            # Check for Primary DB availability first
            PrimaryEngine.connect().close()
            
            outbox_db = OutboxSessionLocal()
            entries = outbox_db.query(OutboxEntry).limit(50).all()

            if entries:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔃 Attempting to retry {len(entries)} Outbox events...")
                primary_db = next(get_db())
                
                for entry in entries:
                    try:
                        # Re-parse JSON data, converting ISO timestamp back to datetime object
                        event_data = json.loads(entry.event_data)
                        event_data['Timestamp'] = datetime.fromisoformat(event_data['Timestamp'])
                        
                        event = EventLog(**event_data)
                        primary_db.add(event)
                        outbox_db.delete(entry) # Delete from outbox if successful
                        
                    except Exception as e:
                        print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ Failed to retry event {entry.OutboxID}: {e}")
                        primary_db.rollback()
                        continue

                primary_db.commit()
                outbox_db.commit()
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Outbox retry batch committed successfully.")
            
        except OperationalError as e:
            # Primary DB is still down, skip the retry batch.
            if "could not connect to server" in str(e):
                print(f"[{datetime.now().strftime('%H:%M:%S')}] 🚫 Primary DB still unreachable. Skipping Outbox retry.")
            else:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ERROR during Outbox retry: {e}")
                if outbox_db:
                    outbox_db.rollback()
        except Exception as e:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] UNEXPECTED ERROR during Outbox retry: {e}")
            if outbox_db:
                outbox_db.rollback()
        finally:
            if outbox_db:
                outbox_db.close()

# --- 5. Action Execution (NEW P2.2 & P2.3) ---

def execute_actions(primary_db, classification_result: str, event_id: int):
    """
    Looks up actions in the database based on classification and executes them.
    """
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔍 Checking DB for action rules for: '{classification_result}'...")

    try:
        # P2.3: Database Lookup using the provided Primary DB session
        # This queries the ActionRule table for enabled rules matching the classification
        rules = primary_db.query(ActionRule).filter(
            ActionRule.Classification == classification_result,
            ActionRule.Enabled == True
        ).all()

        if not rules:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ℹ️ No active action rules found for '{classification_result}'.")
            return

        print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔔 Found {len(rules)} action rule(s). Executing actions...")

        # P2.2: Placeholder Action Execution
        for rule in rules:
            action_type = rule.ActionType
            target = rule.ActionTarget
            
            # This logic will be expanded in future phases (e.g., Phase 3/4)
            if action_type == 'LOG_ONLY':
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ACTION TRIGGERED (LOG_ONLY): Rule ID {rule.RuleID}. Target: {target}")
            elif action_type == 'START_VIDEO_MONITOR':
                # Future: Logic to send command to the client or a video service
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ACTION TRIGGERED (VIDEO MONITOR): Rule ID {rule.RuleID}. Target: {target}. (Complex camera action placeholder)")
            elif action_type == 'SEND_ALERT':
                # Future: Logic to push notification/email
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ACTION TRIGGERED (SEND_ALERT): Rule ID {rule.RuleID}. Target: {target}")
            else:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] WARNING ⚠️: Unknown ActionType '{action_type}' for Rule ID {rule.RuleID}.")
                
    except Exception as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] CRITICAL ACTION ERROR: Failed during action rule lookup/execution: {e}")
        # NOTE: We do not rollback here; we let the outer try/except handle the main commit.


# --- 6. Core Processing Logic (YOLO and Resilient DB Write) ---

def process_payload(payload_json: str):
    """
    Processes a JSON payload from the queue, runs YOLO, and handles DB persistence and Action execution.
    """
    
    try:
        # 1. Deserialize the payload
        payload = json.loads(payload_json)
        file_path = payload.get("file_path")
        client_id = payload.get("camera_id")
        
        # EXTRACT NEW METADATA
        device_type = payload.get("device_type")
        location = payload.get("location")
        capabilities = payload.get("capabilities")
        trigger_method = payload.get("trigger_method")

        # Convert epoch timestamp to datetime object
        timestamp = datetime.fromtimestamp(payload.get("timestamp"))

    except Exception as e:
        print(f"ERROR: Could not parse incoming JSON payload: {e}. Payload: {payload_json}")
        return # Cannot proceed without a valid payload
    
    if model is None:
        print("ERROR: YOLO Model not loaded in Engine. Skipping processing.")
        return

    # 2. ROBUST IMAGE LOADING and INFERENCE (MODIFIED)
    try:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Running YOLO inference on {file_path}...")
        
        # -----------------------------------------------------------
        # ✅ MODIFIED: ROBUST IMAGE LOADING USING PILLOW/NUMPY
        # Bypasses cv2.imread's low-level volume read issues
        # -----------------------------------------------------------
        pil_image = Image.open(file_path)
        # Convert PIL image to OpenCV BGR format (NumPy array)
        image = np.array(pil_image)
        # Convert RGB (Pillow default) to BGR (OpenCV default)
        image = image[:, :, ::-1].copy()
        # -----------------------------------------------------------

        if image is None:
            # Note: This check is now mostly for the NumPy conversion, not file read
            print(f"WARNING ⚠️ Pillow/OpenCV failed to decode image content for {file_path}. Skipping.")
            return

        results = model(image)
        detections = len(results[0].boxes)
        
        # Prepare classification results (simple placeholder for demonstration)
        classification_map = {}
        target_classification = "unknown"
        if detections > 0:
            classification_map = {"animal": detections}  
            # Simplified for now: grab the first detected class for action lookup
            target_classification = "animal" 
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ TARGETS DETECTED: {detections} object(s). Classification: {target_classification}")
        else:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🟡 NO TARGETS detected.")

    except Exception as e:
        print(f"ERROR: Failed to run YOLO inference on file {file_path}: {e}")
        return

    # 3. Prepare Event Log Data
    event_data = {
        'Timestamp': timestamp,
        'CameraID': client_id,
        
        # CRITICAL MAPPING: New Metadata Fields
        'DeviceType': device_type,
        'Location': location,
        'CaptureType': 'Image',
        'Classification': json.dumps({ # <-- CONSOLIDATED METADATA HERE
            'results': classification_map,
            'capabilities': capabilities,
            'trigger_method': trigger_method,
            'trigger_source': 'API Queue',
        }),

        'FilePath': file_path,
        'ActionTriggered': 'False',
    }

    # 4. Resilient Database Write (Primary -> Outbox)
    primary_db = None
    try:
        # A. Try writing to Primary PostgreSQL DB
        primary_db = next(get_db())
        event = EventLog(**event_data)
        primary_db.add(event)
        
        # Commit the EventLog insertion *before* executing actions that might depend on the EventID
        primary_db.flush() 
        event_id = event.EventID
        
        # NEW: Execute Actions (P2.2 & P2.3)
        execute_actions(primary_db, target_classification, event_id)
        
        # Final commit for both EventLog and any potential ActionLog entries
        primary_db.commit() 
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Detection and Actions logged to Primary DB. Event ID: {event_id}")
        
    except Exception as e:
        # B. Fallback to local SQLite Outbox
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚠️ Primary DB failed ({e}). Writing to local Outbox...")
        if primary_db:
            primary_db.rollback() # Ensure Primary DB transaction is aborted
            
        outbox_db = None
        try:
            outbox_db = OutboxSessionLocal()
            
            # Convert datetime to ISO format for JSON storage
            event_data_json = event_data.copy()
            event_data_json['Timestamp'] = event_data_json['Timestamp'].isoformat() 

            
            outbox_entry = OutboxEntry(
                ActionType='RAW_EVENT',
                ActionTarget='None',
                Payload=json.dumps(event_data_json) # <-- CHANGE 'event_data' to 'Payload'
            )
            outbox_db.add(outbox_entry)
            outbox_db.commit()
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Event successfully cached in local Outbox.")
        except Exception as outbox_e:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ FATAL: Failed to write to BOTH DB and Outbox: {outbox_e}")
        finally:
            if outbox_db:
                outbox_db.close()

    # 5. Clean Up (Unchanged)
    try:
        os.remove(file_path)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Cleaned up processed file: {file_path}")
    except Exception as e:
        print(f"ERROR: Could not delete file {file_path}: {e}")


# --- 7. Database Seeding (NEW) ---

def seed_initial_action_rules(db_session):
    """
    Inserts a basic rule for testing the Action layer lookup if the table is empty.
    """
    if db_session.query(ActionRule).count() == 0:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Seeding initial action rule...")
        
        # Rule: If an animal is detected, just log it.
        initial_rule = ActionRule(
            Classification='animal',
            ActionType='LOG_ONLY',
            ActionTarget='console',
            Parameters=json.dumps({'priority': 'low'}),
            Enabled=True
        )
        db_session.add(initial_rule)
        db_session.commit()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Initial rule seeded: If 'animal' then 'LOG_ONLY'.")
    else:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ℹ️ ActionRule table already contains data. Skipping seed.")


# --- 8. Main Execution Block (Redis Queue Poller) ---

if __name__ == "__main__":
    
    # 1. Global Model Loading
    try:
        # Note: If yolov8n.pt isn't present, this will try to download it.
        model = YOLO('/app/yolov8n.pt') 
        print("✅ YOLO Model loaded successfully.")
    except Exception as e:
        print(f"FATAL ERROR: Could not load YOLO model: {e}")
        model = None 

    # 2. Database Initialization (MODIFIED)
    setup_primary_db()
    setup_outbox_db()
    
    # NEW: Seed the primary database with an initial action rule for testing
    try:
        db = next(get_db())
        seed_initial_action_rules(db)
    except Exception as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚠️ Could not seed action rules (DB likely unreachable yet): {e}")
    finally:
        if 'db' in locals():
            db.close()
        
    # 3. Start the Retry Worker in a background thread
    worker_thread = threading.Thread(target=retry_worker, daemon=True)
    worker_thread.start()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Background Retry Worker started.")
    
    # 4. Redis Connection
    r = None
    try:
        r = redis.Redis(host=REDIS_HOST, port=6379, db=0, decode_responses=True)
        r.ping()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔗 Connected to Redis queue: {REDIS_QUEUE_NAME}")
    except Exception as e:
        print(f"FATAL ERROR: Could not connect to Redis: {e}")
        
    # 5. Core Processing Loop (Polling the Redis Queue)
    print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚙️ Starting Core Queue Processor...")
    
    while True:
        if r is None:
            time.sleep(5)
            continue
            
        try:
            result = r.blpop(REDIS_QUEUE_NAME, timeout=1) 
            
            if result:
                payload = result[1]
                print(f"[{datetime.now().strftime('%H:%M:%S')}] 📥 Dequeued job.")
                process_payload(payload) # Call the updated processing function
        
        except redis.exceptions.ConnectionError as ce:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ Redis Connection Error: {ce}. Retrying connection in 5s.")
            r = None
            time.sleep(5)
            
        except Exception as e:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] UNEXPECTED ERROR in queue loop: {e}")
            time.sleep(1)
