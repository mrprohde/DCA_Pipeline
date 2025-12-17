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
from dca_outbox import OutboxBase as dca_outbox 

# --- 1. Database and Environment Setup ---
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from dca_models import Base, EventLog, ActionRule, OutboxJob
from typing import Optional

# Environment variables
PRIMARY_DB_URL = os.environ.get('PRIMARY_DB_URL')
OUTBOX_DB_URL = os.environ.get('OUTBOX_DB_URL')

# Global database engines and session factories
PrimaryEngine = None
PrimarySessionLocal: Optional[sessionmaker] = None
OutboxEngine = None
OutboxSessionLocal: Optional[sessionmaker] = None

# YOLO Model
YOLO_MODEL_PATH = '/app/yolov8n.pt'
YOLO_MODEL = None 
CAPTURES_DIR = '/app/event_captures'

# --- Custom Worker Class ---
class DCAWorker(Worker):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # Manually call our setup function right after initialization
        setup_all(self)

# --- 2. Database Initialization Functions ---

def setup_primary_db():
    """Initializes the PostgreSQL connection and ensures tables exist."""
    global PrimaryEngine, PrimarySessionLocal
    if not PRIMARY_DB_URL:
        return False

    PrimaryEngine = create_engine(PRIMARY_DB_URL)
    PrimarySessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=PrimaryEngine)
    
    # DEV NOTE: Tables are created if they don't exist. drop_all is commented out to persist data.
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Checking Primary DB tables...")
    # Base.metadata.drop_all(bind=PrimaryEngine) # <--- SKELETON REMOVED
    Base.metadata.create_all(bind=PrimaryEngine)
    
    # Seed for ActionRule
    primary_db = PrimarySessionLocal()
    if primary_db.query(ActionRule).count() == 0:
        rule = ActionRule(
            Classification='dog',
            ActionType='WEBHOOK',
            ActionTarget='http://api_gateway:8000/action_result',
            Parameters=json.dumps({"message": "High priority event!"})
        )
        primary_db.add(rule)
        primary_db.commit()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ℹ️ ActionRule table seeded.")
    primary_db.close()
    return True

def setup_outbox_db():
    """Initializes the SQLite Outbox connection."""
    global OutboxEngine, OutboxSessionLocal
    if not OUTBOX_DB_URL:
        return False
        
    db_dir = os.path.dirname(OUTBOX_DB_URL.replace('sqlite:///', ''))
    os.makedirs(db_dir, exist_ok=True)
    
    OutboxEngine = create_engine(OUTBOX_DB_URL)
    OutboxSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=OutboxEngine)

    # Ensure outbox table exists
    dca_outbox.metadata.create_all(bind=OutboxEngine)
    return True

# --- 3. Outbox Retry Worker ---
def retry_worker():
    MAX_ATTEMPTS = 5
    RETRY_DELAY = 60 

    print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚙️ Outbox Retry Worker thread running...")
    
    while True:
        outbox_db = None
        try:
            if OutboxSessionLocal is None:
                time.sleep(RETRY_DELAY)
                continue

            outbox_db = OutboxSessionLocal()
            pending_entries = outbox_db.query(OutboxJob).filter(
                OutboxJob.Status == 'PENDING',
                OutboxJob.AttemptCount < MAX_ATTEMPTS
            ).order_by(OutboxJob.LastAttempt.asc()).limit(10).all()

            if pending_entries:
                for entry in pending_entries:
                    success = execute_outbox_action(entry)
                    if success:
                        outbox_db.delete(entry)
                    else:
                        entry.AttemptCount += 1
                        entry.LastAttempt = datetime.now()
                        if entry.AttemptCount >= MAX_ATTEMPTS:
                            entry.Status = 'FAILED'
                        outbox_db.add(entry)
                outbox_db.commit()
        except Exception as e:
            print(f"💣 Outbox Worker Error: {e}")
        finally:
            if outbox_db:
                outbox_db.close()
        time.sleep(RETRY_DELAY)

# --- 4. Action Execution Helper ---
def execute_outbox_action(outbox_entry: OutboxJob) -> bool:
    if outbox_entry.ActionType == 'WEBHOOK':
        try:
            webhook_data = json.loads(outbox_entry.Payload)
            response = requests.post(outbox_entry.ActionTarget, json=webhook_data, timeout=5)
            return response.status_code in [200, 201, 202, 204]
        except Exception as e:
            outbox_entry.FailureReason = str(e)
            return False
    return True 

# --- 5. Main Job Processing Logic ---

def process_payload(payload: dict):
    """The main RQ worker function."""
    global PrimarySessionLocal, OutboxSessionLocal, YOLO_MODEL, PrimaryEngine, OutboxEngine
    
    image_path = None 
    primary_db = None
    
    try:
        # IDEMPOTENT CONNECTION: Ensure engines exist without wiping tables
        if not PrimaryEngine or not OutboxEngine:
            PrimaryEngine = create_engine(PRIMARY_DB_URL)
            PrimarySessionLocal = sessionmaker(bind=PrimaryEngine)
            OutboxEngine = create_engine(OUTBOX_DB_URL)
            OutboxSessionLocal = sessionmaker(bind=OutboxEngine)

        # Lazy load YOLO model
        if YOLO_MODEL is None:
            from ultralytics import YOLO 
            YOLO_MODEL = YOLO(YOLO_MODEL_PATH)
            print("✅ YOLO Model loaded successfully.")

        image_path = payload.get('image_path')
        if not image_path:
            raise ValueError("Payload missing 'image_path'.")

        results = YOLO_MODEL(image_path, verbose=False)
        
        detected_class = 'unknown'
        best_conf = 0.0
        
        if results and results[0].boxes:
            names = results[0].names
            boxes = results[0].boxes.data.cpu().numpy()
            for box in boxes:
                conf = box[4]
                if conf > best_conf:
                    best_conf = conf
                    detected_class = names[int(box[5])]
        
        # Log Event to PostgreSQL
        primary_db = PrimarySessionLocal()
        new_event = EventLog(
            CameraID=payload.get('camera_id'),
            DeviceType=payload.get('device_type'),
            Timestamp=datetime.fromtimestamp(payload.get('timestamp')),
            FilePath=image_path,
            Classification=detected_class,
            Confidence=float(best_conf)
        )
        primary_db.add(new_event)
        primary_db.flush() 
        event_id = new_event.EventID
        
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ✨ Classified '{image_path}' as '{detected_class}'.")
        
        # Check and Execute Action Rules
        rules = primary_db.query(ActionRule).filter(ActionRule.Classification == detected_class).all()
        
        for rule in rules:
            temp_outbox_entry = OutboxJob(
                RuleID=rule.RuleID,
                ActionType=rule.ActionType,
                ActionTarget=rule.ActionTarget,
                Payload=rule.Parameters, 
                EventID=event_id,
                AttemptCount=1,
                LastAttempt=datetime.now(),
                Status="PENDING"
            )

            if not execute_outbox_action(temp_outbox_entry):
                outbox_db = OutboxSessionLocal()
                outbox_db.add(temp_outbox_entry)
                outbox_db.commit()
                outbox_db.close()
                print(f"💾 Action saved to Outbox (Rule {rule.RuleID})")
            else:
                print(f"✅ Rule {rule.RuleID} SUCCESS.")
        
        primary_db.commit()

    except Exception as e:
        print(f"💣 JOB FAILED: {e}")
        if primary_db:
            primary_db.rollback()
    finally:
        if image_path and os.path.exists(image_path):
            os.remove(image_path)
        if primary_db:
            primary_db.close()

# --- 6. Worker Start Hook ---

def setup_all(worker):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Initializing Worker Process...")
    setup_primary_db()
    setup_outbox_db()
    
    # Start the background retry thread
    retry_thread = threading.Thread(target=retry_worker, daemon=True)
    retry_thread.start()

# --- 7. Execution Block ---

if __name__ == '__main__':
    from redis import Redis
    redis_host = os.environ.get('REDIS_HOST', 'dca_redis')
    redis_conn = Redis(host=redis_host, port=6379)
    
    print(f"Starting DCAWorker on {redis_host}...")
    
    worker = DCAWorker(['dca_process_queue'], connection=redis_conn)
    worker.work()
