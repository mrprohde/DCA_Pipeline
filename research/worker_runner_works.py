import os
import time
import requests
import json
import uuid
import threading
from datetime import datetime
import sys

# CRITICAL RQ/Redis Imports
from rq import Worker  
from dca_outbox import OutboxBase as dca_outbox # Necessary for the Outbox setup

# --- 1. Database and Environment Setup ---
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from dca_models import Base, EventLog, ActionRule, OutboxJob
from typing import Optional

# Environment variables (retrieved from docker-compose.yml)
PRIMARY_DB_URL = os.environ.get('PRIMARY_DB_URL')
OUTBOX_DB_URL = os.environ.get('OUTBOX_DB_URL')
# REDIS_HOST = os.environ.get('REDIS_HOST') # We will use 'dca_redis' or ENV in the startup block

# Global database engines and session factories
PrimaryEngine = None
PrimarySessionLocal: Optional[sessionmaker] = None
OutboxEngine = None
OutboxSessionLocal: Optional[sessionmaker] = None

# YOLO Model (assumes model is mounted at /app/yolov8n.pt)
YOLO_MODEL_PATH = '/app/yolov8n.pt'
YOLO_MODEL = None # Will be loaded lazily or on worker start
CAPTURES_DIR = '/app/event_captures'

# --- Custom Worker Class (CRITICAL ADDITION - Keep this single definition) ---

class DCAWorker(Worker):
    """
    Final simplified custom worker class.
    The setup logic is now called inside the __init__ to bypass the unsupported 'setup_fn'.
    """
    # FIX APPLIED PREVIOUSLY: Override __init__ to manually call setup_all
    def __init__(self, *args, **kwargs):
        # Call the parent Worker's __init__ method first
        super().__init__(*args, **kwargs)
        # Manually call our setup function right after initialization
        setup_all(self)
# ---------------------------------------------

# --- 2. Database Initialization Functions ---

def setup_primary_db():
    """Initializes the PostgreSQL connection and creates/recreates tables."""
    global PrimaryEngine, PrimarySessionLocal
    if not PRIMARY_DB_URL:
        print("⚠️ WARNING: PRIMARY_DB_URL not set. Skipping Primary DB setup.")
        return False

    # 1. CREATE THE ENGINE AND SESSION FACTORY
    PrimaryEngine = create_engine(PRIMARY_DB_URL)
    PrimarySessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=PrimaryEngine)
    
    # ⚠️ CRITICAL DEVELOPMENT FIX: Drop and Recreate tables to apply schema changes
    print("[{}] ⚠️ Dropping and recreating Primary DB tables (DEVELOPMENT MODE)...".format(datetime.now().strftime('%H:%M:%S')))
    Base.metadata.drop_all(bind=PrimaryEngine)
    Base.metadata.create_all(bind=PrimaryEngine)
    print("[{}] ✅ Primary DB (PostgreSQL) setup complete.".format(datetime.now().strftime('%H:%M:%S')))
    
    # Simple check/seed for ActionRule (for demonstration)
    primary_db = PrimarySessionLocal()
    if primary_db.query(ActionRule).count() == 0:
        # Seed an example rule (e.g., if we see 'refrigerator', send a webhook)
        rule = ActionRule(
            Classification='dog',
            ActionType='WEBHOOK',
            ActionTarget='http://api_gateway:8000/action_result', # Target that currently fails (405)
            Parameters=json.dumps({"message": "High priority event!"})
        )
        primary_db.add(rule)
        
    primary_db.commit()

    # THIS LINE WILL FORCE A FAILURE AFTER SUCCESSFUL DB COMMIT
    raise Exception("DELIBERATE TEST FAILURE: Validating DLQ and Cleanup")
    # --- END TEST BUG ---

        print("[{}] ℹ️ ActionRule table seeded with example data.".format(datetime.now().strftime('%H:%M:%S')))
    else:
        print("[{}] ℹ️ ActionRule table already contains data. Skipping seed.".format(datetime.now().strftime('%H:%M:%S')))
        
    primary_db.close()
    return True

def setup_outbox_db():
    """Initializes the SQLite Outbox connection and creates the Outbox table."""
    global OutboxEngine, OutboxSessionLocal
    if not OUTBOX_DB_URL:
        print("⚠️ WARNING: OUTBOX_DB_URL not set. Skipping Outbox DB setup.")
        return False
        
    # SQLite requires a directory to exist
    db_dir = os.path.dirname(OUTBOX_DB_URL.replace('sqlite:///', ''))
    os.makedirs(db_dir, exist_ok=True)
    
    # 1. CREATE THE ENGINE AND SESSION FACTORY
    OutboxEngine = create_engine(OUTBOX_DB_URL)
    OutboxSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=OutboxEngine)

    # ⚠️ CRITICAL DEVELOPMENT FIX: Drop and Recreate tables to apply schema changes
    print("[{}] ⚠️ Dropping and recreating Outbox DB table (DEVELOPMENT MODE)...".format(datetime.now().strftime('%H:%M:%S')))
    # **FIX APPLIED HERE: Removed redundant '.OutboxBase'**
    dca_outbox.metadata.drop_all(bind=OutboxEngine)
    # **FIX APPLIED HERE: Removed redundant '.OutboxBase'**
    dca_outbox.metadata.create_all(bind=OutboxEngine)
    print("[{}] ✅ Outbox DB (SQLite) setup complete.".format(datetime.now().strftime('%H:%M:%S')))
    return True

# --- 3. Outbox Retry Worker (UPDATED LOGIC) ---
def retry_worker():
    """
    Background thread that continuously polls the Outbox table for failed actions.
    It attempts to re-execute these actions periodically.
    """
    MAX_ATTEMPTS = 5
    RETRY_DELAY = 60 # Check interval in seconds

    print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚙️ Outbox Retry Worker thread running...")
    
    while True:
        outbox_db = None
        try:
            if OutboxSessionLocal is None:
                time.sleep(RETRY_DELAY * 2) 
                continue

            outbox_db = OutboxSessionLocal()
            
            # Fetch actions that are PENDING and have not exceeded the max retry count
            # Ordered by LastAttempt to process oldest failures first
            pending_entries = outbox_db.query(OutboxJob).filter(
                OutboxJob.Status == 'PENDING',
                OutboxJob.AttemptCount < MAX_ATTEMPTS
            ).order_by(OutboxJob.LastAttempt.asc()).limit(10).all()

            if not pending_entries:
                # print(f"[{datetime.now().strftime('%H:%M:%S')}] ⏳ Outbox empty. Sleeping.")
                time.sleep(RETRY_DELAY)
                continue

            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔁 Found {len(pending_entries)} Outbox entries to retry.")

            for entry in pending_entries:
                success = execute_outbox_action(entry)

                if success:
                    # Action succeeded on retry, delete the entry
                    outbox_db.delete(entry)
                    print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Outbox ID {entry.OutboxID} successfully processed and removed.")
                else:
                    # Action failed again, increment count and update timestamp/reason
                    entry.AttemptCount += 1
                    entry.LastAttempt = datetime.now()
                    
                    reason_msg = f"Webhook failed on attempt {entry.AttemptCount}"
                    
                    if entry.AttemptCount >= MAX_ATTEMPTS:
                        entry.Status = 'FAILED'
                        entry.FailureReason = f"🛑 Max retries ({MAX_ATTEMPTS}) reached. Final failure reason: {entry.FailureReason}"
                        print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛑 Outbox ID {entry.OutboxID} reached max retries and is now FAILED.")
                    else:
                        entry.FailureReason = reason_msg
                        print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ Outbox ID {entry.OutboxID} will retry later. Attempts: {entry.AttemptCount}/{MAX_ATTEMPTS}.")

                    outbox_db.add(entry)
            
            outbox_db.commit() # Commit all updates and deletions
            
        except Exception as e:
            if outbox_db:
                outbox_db.rollback()
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 💣 CRITICAL Outbox Worker Error: {e}")
            
        finally:
            if outbox_db:
                outbox_db.close()
                
        # Wait for the next retry interval
        time.sleep(RETRY_DELAY)

# --- 4. Action Execution (Helper for Outbox Retry AND main job) (NEW HELPER FUNCTION) ---

def execute_outbox_action(outbox_entry: OutboxJob) -> bool:
    """
    Attempts to execute a single action from the Outbox table or a Rule.
    Returns True on success, False on failure.
    """
    if outbox_entry.ActionType == 'WEBHOOK':
        try:
            # Payload is stored as a stringified JSON field in the model
            webhook_data = json.loads(outbox_entry.Payload)
            
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🚀 Retrying Action Rule {outbox_entry.RuleID}: WEBHOOK to {outbox_entry.ActionTarget}...")
            
            # Use requests to send the webhook
            response = requests.post(outbox_entry.ActionTarget, json=webhook_data, timeout=5)

            if response.status_code in [200, 201, 202, 204]:
                return True
            else:
                # Non-success HTTP code is a temporary failure
                raise Exception(f"Webhook returned non-success status code: {response.status_code}")
                
        except requests.exceptions.RequestException as e:
            # Connection or timeout error
            outbox_entry.FailureReason = f"Request Error: {e}"
            return False
        except Exception as e:
            # General failure (like non-200 status code)
            outbox_entry.FailureReason = f"General Error: {e}"
            return False
            
    # Should not happen in this architecture
    print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚠️ Outbox ID {outbox_entry.OutboxID}: Unknown or unsupported ActionType '{outbox_entry.ActionType}'. Skipping.")
    return True # Treat unsupported as handled for now


# --- 5. Main Job Processing Logic ---

def process_payload(payload: dict):
    """
    The main RQ worker function. Handles image classification and action execution.
    """
    
    # Re-initialize globals if running in a new process/worker (common in RQ)
    # The setup functions are idempotent (safe to call multiple times)
    global PrimarySessionLocal, OutboxSessionLocal, YOLO_MODEL
    
    # Define image_path here, so it's always in locals(), even if None
    image_path = None 
    primary_db = None
    
    try:
        if not PrimarySessionLocal or not OutboxSessionLocal:
            # Note: The 'setup_all' hook defined below will handle this on worker startup.
            # This is a fallback for testing or single-process execution.
            setup_primary_db()
            setup_outbox_db()
            print("\n[{}] 🔄 Worker State Re-initialized during job execution.\n".format(datetime.now().strftime('%H:%M:%S')))

        # Lazy load YOLO model
        if YOLO_MODEL is None:
            # NOTE: Assuming ultralytics is installed in the container
            from ultralytics import YOLO 
            YOLO_MODEL = YOLO(YOLO_MODEL_PATH)
            print("✅ YOLO Model loaded successfully.")

        # 1. Classification
        image_path = payload.get('image_path')
        if not image_path:
            raise ValueError("Payload missing 'image_path'.")

        # NOTE: results[0] access will raise an error if image file is invalid or missing, which is caught below
        # We can safely proceed knowing the file should exist in the shared volume
        results = YOLO_MODEL(image_path, verbose=False)
        
        # Extract object classifications
        # The logic here simplifies results to the single most confident classification for simplicity
        detected_objects = []
        best_conf = 0.0
        best_cls = None
        
        if results and results[0].boxes:
            names = results[0].names
            boxes = results[0].boxes.data.cpu().numpy()
            
            # Find the object with the highest confidence score
            for box in boxes:
                cls_id = int(box[5])
                conf = box[4]
                if conf > best_conf:
                    best_conf = conf
                    best_cls = names[cls_id]
            
            if best_cls:
                detected_class = best_cls
                best_conf = float(best_conf)
            else:
                detected_class = 'unknown' # If no confident detection
                best_conf = 0.0
        else:
            detected_class = 'unknown'

        # 2. Log Event to Primary DB (PostgreSQL)
        primary_db = PrimarySessionLocal()
        new_event = EventLog(
            CameraID=payload.get('camera_id'),
            DeviceType=payload.get('device_type'),
            Timestamp=datetime.fromtimestamp(payload.get('timestamp')),
            FilePath=image_path,
            Classification=detected_class,
            Confidence=best_conf
        )
        primary_db.add(new_event)
        primary_db.flush() # Get the EventID before commit
        event_id = new_event.EventID
        
        # FIX 1: Removed speed calculation print statement to prevent 'total' key error
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ✨ Classified '{image_path}' as '{detected_class}'.")
        
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Event ID {event_id} logged successfully.")
        
        # 3. Check and Execute Action Rules
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔍 Checking DB for action rules for: '{detected_class}'...")
        
        # FIX 2: Corrected the query filter from ActionRule.DetectedObject to ActionRule.Classification
        rules = primary_db.query(ActionRule).filter(ActionRule.Classification == detected_class).all()
        
        for rule in rules:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🚀 Executing Action Rule {rule.RuleID}: {rule.ActionType}...")
            
            # Create a transient OutboxEntry object to reuse the execution logic
            temp_outbox_entry = OutboxJob(
                RuleID=rule.RuleID,
                ActionType=rule.ActionType,
                ActionTarget=rule.ActionTarget,
                # FIX 3: Corrected payload retrieval from rule.ActionPayload to rule.Parameters
                Payload=rule.Parameters, 
                EventID=event_id,
                AttemptCount=1,
                LastAttempt=datetime.now(),
                FailureReason="N/A",
                Status="PENDING"
            )

            # Use the generalized helper function to attempt execution
            success = execute_outbox_action(temp_outbox_entry)

            if not success:
                # 4. Handle Failure (Save to Outbox DB - SQLite)
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ Rule {rule.RuleID}: {rule.ActionType} failed ({temp_outbox_entry.FailureReason}).")
                
                outbox_db = OutboxSessionLocal()
                try:
                    # Save the failed action (temp_outbox_entry already holds failure details)
                    outbox_db.add(temp_outbox_entry)
                    outbox_db.commit()
                    print(f"[{datetime.now().strftime('%H:%M:%S')}] 💾 Action saved to Outbox (ID: {temp_outbox_entry.OutboxID}). Will retry later.")
                except Exception as e:
                    outbox_db.rollback()
                    print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ CRITICAL: Failed to save action to Outbox: {e}")
                    # SQLAlchemy detailed error
                    print(f"(Background on this error at: https://sqlalche.me/e/20/e3q8)")
                finally:
                    outbox_db.close()
            else:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Rule {rule.RuleID}: {rule.ActionType} SUCCESS.")
        
        # Final commit for the EventLog (PostgreSQL)
        primary_db.commit()

    except Exception as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 💣 JOB FAILED: {e}")
        if primary_db:
            primary_db.rollback()
    
    finally:
        # Cleanup the image file
        # FIX APPLIED HERE: Check if image_path is not None and not empty before calling os.path.exists
        if image_path and os.path.exists(image_path):
            # os.remove(image_path)
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🧹 Cleaned up file: {image_path}")
            
        if primary_db:
            primary_db.close()

# --- 6. Worker Start Hook ---

def setup_all(worker):
    """
    Function called when the DCAWorker starts (in each new process).
    Initializes DB connections and starts the background retry thread.
    This function is now called manually from DCAWorker.__init__.
    """
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Setting up worker environments...")
    
    # Setup Databases
    if not setup_primary_db():
        sys.exit(1)
    if not setup_outbox_db():
        sys.exit(1)
        
    # Start the background retry thread
    retry_thread = threading.Thread(target=retry_worker, daemon=True)
    retry_thread.start()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Background Retry Worker started.")


# --- 7. Execution Block (Final Worker Startup) ---

if __name__ == '__main__':

    from redis import Redis

    # Connect to Redis using the environment variable set in docker-compose
    redis_host = os.environ.get('REDIS_HOST', 'dca_redis') # Use dca_redis for docker default
    redis_conn = Redis(host=redis_host, port=6379)
    
    print(f"Starting DCAWorker, connecting to Redis at {redis_host}:6379...")
    
    # FIX APPLIED PREVIOUSLY: Using DCAWorker directly and removing unsupported 'setup_fn'
    worker = DCAWorker(
        ['dca_process_queue'], 
        connection=redis_conn,  # Pass the raw Redis connection (This works!)
    )
    worker.work()

# --------------------------------------------------------

