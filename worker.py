# /home/devon/smart-camera-dca/worker.py
#
# DCA Engine Service (dca_engine)
# Responsibilities:
# 1. Monitor the shared volume (Watchdog) for new files saved by the API Gateway.
# 2. Run YOLO inference (Detect and Classify).
# 3. Log results to the Primary PostgreSQL DB (Action 1).
# 4. Fallback to the local SQLite Outbox cache if the Primary DB is down (Action 2).
# 5. Run a background thread (Retry Worker) to constantly flush the Outbox to Postgres.

# --- 1. Standard and External Imports ---
import os
import time
import json
import threading
from datetime import datetime
from pathlib import Path
from typing import Iterator

# Watchdog for monitoring the file system
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

# YOLO Model and Image Processing
from ultralytics import YOLO
import cv2
import numpy as np

# Database Management
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Text
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.ext.declarative import declarative_base

# --- 2. Configuration and Global Setup ---

# Directories and Paths
WATCHDOG_DIR = Path("/app/event_captures") # MUST match the volume mount in docker-compose.yml
DB_DIR = Path("/app/db_data") # Volume mount for local SQLite outbox

# Database Configuration (Read from environment variables)
PRIMARY_DB_URL = os.environ.get("PRIMARY_DB_URL") 
OUTBOX_DB_URL = os.environ.get("OUTBOX_DB_URL") 

Base = declarative_base() # Base class for SQLAlchemy models

# Global Model and DB connection variables
model: YOLO = None
PrimaryEngine = None
PrimarySessionLocal = None
OutboxEngine = None
OutboxSessionLocal = None

# --- 3. SQLAlchemy Models (Schema) ---

class CameraHealth(Base):
    __tablename__ = "camera_health"
    CameraID = Column(String, primary_key=True, index=True)
    HardwareModel = Column(String, nullable=False)
    LastCheckIn = Column(DateTime)
    HW_Status = Column(String)
    SW_Version = Column(String)
    Processing_Lag = Column(Integer)
    StatusMessage = Column(String)


class EventLog(Base):
    __tablename__ = "event_log"
    EventID = Column(Integer, primary_key=True, index=True)
    Timestamp = Column(DateTime, default=datetime.utcnow, index=True)
    CameraID = Column(String, index=True, nullable=False)
    CameraType = Column(String, nullable=False)
    TriggerSource = Column(String, nullable=False)
    CaptureType = Column(String, nullable=False)
    Classification = Column(Text) 
    FilePath = Column(String, nullable=False)
    KeyFramePath = Column(String)
    ActionTriggered = Column(String)


class ActionLog(Base):
    __tablename__ = "action_log"
    ActionID = Column(Integer, primary_key=True, index=True)
    EventID = Column(Integer, nullable=False)
    ActionTime = Column(DateTime, default=datetime.utcnow)
    ActionType = Column(String, nullable=False)
    Destination = Column(String)
    NewFilePath = Column(String)
    Status = Column(String)

# --- OUTBOX DATABASE MODEL (SQLite Cache) ---

class OutboxEntry(Base):
    """Temporary storage for failed DB writes (local SQLite)."""
    __tablename__ = "outbox"
    id = Column(Integer, primary_key=True, index=True)
    timestamp = Column(DateTime, default=datetime.utcnow)
    # Stores the entire EventLog record as a JSON string for re-insertion
    event_data = Column(Text, nullable=False) 

# --- 4. Database Connection and Resilience Setup ---

def setup_primary_db():
    """Initializes the PostgreSQL engine and creates tables."""
    global PrimaryEngine, PrimarySessionLocal
    PrimaryEngine = create_engine(PRIMARY_DB_URL)
    # Create all tables (including the outbox model, which is harmless here)
    Base.metadata.create_all(bind=PrimaryEngine)
    PrimarySessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=PrimaryEngine)
    print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Primary DB (PostgreSQL) setup complete.")

def setup_outbox_db():
    """Initializes the SQLite Outbox engine and creates the outbox table."""
    global OutboxEngine, OutboxSessionLocal
    DB_DIR.mkdir(parents=True, exist_ok=True)
    
    # connect_args is vital for SQLite in a multi-threaded environment
    OutboxEngine = create_engine(
        OUTBOX_DB_URL, connect_args={"check_same_thread": False}
    )
    # Only create tables relevant to the outbox
    Base.metadata.create_all(OutboxEngine, tables=[OutboxEntry.__table__])
    OutboxSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=OutboxEngine)
    print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Outbox DB (SQLite) setup complete.")


def get_db() -> Iterator[Session]:
    """Provides a primary (PostgreSQL) database session for a single operation."""
    if PrimarySessionLocal is None:
        raise Exception("Primary DB not initialized.")
    db = PrimarySessionLocal()
    try:
        yield db
    finally:
        db.close()


def retry_worker():
    """Continuously tries to move records from the local Outbox to the Primary DB."""
    while True:
        time.sleep(10) # Wait 10 seconds before the next retry

        try:
            # 1. Open Primary DB connection
            primary_db = next(get_db())
            
            # 2. Open Outbox DB connection and query up to 50 records
            outbox_db: Session = OutboxSessionLocal()
            outbox_records = outbox_db.query(OutboxEntry).limit(50).all()

            if outbox_records:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔃 Attempting to flush {len(outbox_records)} records from Outbox...")
                
                for record in outbox_records:
                    # Reconstruct EventLog object from JSON string
                    event_data = json.loads(record.event_data)
                    # Convert ISO string back to datetime object
                    event_data['Timestamp'] = datetime.fromisoformat(event_data['Timestamp']) 

                    # Insert into Primary DB
                    primary_event = EventLog(**event_data)
                    primary_db.add(primary_event)
                    
                    # Delete from Outbox (ONLY if the Primary commit succeeds)
                    outbox_db.delete(record) 

                primary_db.commit() # Commit all changes to PostgreSQL
                outbox_db.commit() # Commit deletions from SQLite Outbox
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Successfully flushed records to Primary DB.")
            
            # Clean up sessions
            outbox_db.close()
            primary_db.close()

        except Exception as e:
            # Handle failure (e.g., PostgreSQL is still down)
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ Retry worker failed: {e}. Retrying soon.")
            
            # Rollback/Close in case the error happened mid-operation
            if 'primary_db' in locals():
                primary_db.rollback()
                primary_db.close()
            if 'outbox_db' in locals():
                outbox_db.close()
                

# --- 5. Core Processing Logic (YOLO and Resilient DB Write) ---

def process_file(file_path: str):
    """
    Processes an image file using YOLO, and implements Try/Except logic for DB persistence.
    """
    
    # Extract CameraID from the file path structure: /app/event_captures/CAMERA_ID/DATE/filename
    try:
        client_id = Path(file_path).parent.parent.name 
    except IndexError:
        print(f"ERROR: Could not determine client_id from path: {file_path}")
        client_id = "UNKNOWN"

    if model is None:
        print("ERROR: YOLO Model not loaded in Engine. Skipping processing.")
        return

    # 1. ROBUST IMAGE LOADING and INFERENCE
    try:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Running YOLO inference on {file_path}...")
        image = cv2.imread(file_path)

        if image is None:
            print(f"WARNING ⚠️ OpenCV could not decode image content for {file_path}. Skipping.")
            os.remove(file_path) # Clean up the bad file
            return

        # NOTE: Using the loaded image array for processing
        results = model(image)
        detections = len(results[0].boxes)
        
        # Prepare classification results (e.g., {"person": 1, "car": 2})
        classification_map = {}
        if detections > 0:
            # Placeholder: In a real implementation, you iterate over results.boxes.cls
            classification_map = {"animal": detections} 
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ TARGETS DETECTED: {detections} object(s).")
        else:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] 🟡 NO TARGETS detected.")

    except Exception as e:
        print(f"ERROR: Failed to run YOLO inference on file {file_path}: {e}")
        return

    # 2. Prepare Event Log Data
    event_data = {
        'Timestamp': datetime.utcnow(),
        'CameraID': client_id,
        'CameraType': 'Pi Zero W/v2 Cam', 
        'TriggerSource': 'Watchdog',
        'CaptureType': 'Image',
        'Classification': json.dumps(classification_map),
        'FilePath': file_path,
        'KeyFramePath': None,
        'ActionTriggered': 'False',
    }

    # 3. Resilient Database Write
    try:
        # A. Try writing to Primary PostgreSQL DB
        primary_db = next(get_db())
        event = EventLog(**event_data)
        primary_db.add(event)
        primary_db.commit()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Detection logged to Primary DB.")
        
    except Exception as e:
        # B. Fallback to local SQLite Outbox
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚠️ Primary DB failed ({e}). Writing to local Outbox...")
        try:
            outbox_db = OutboxSessionLocal()
            
            # Convert datetime to ISO format for JSON storage
            event_data_json = event_data.copy()
            event_data_json['Timestamp'] = event_data_json['Timestamp'].isoformat() 
            
            outbox_entry = OutboxEntry(
                event_data=json.dumps(event_data_json)
            )
            outbox_db.add(outbox_entry)
            outbox_db.commit()
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Event successfully cached in local Outbox.")
        except Exception as outbox_e:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] ❌ FATAL: Failed to write to BOTH DB and Outbox: {outbox_e}")
        finally:
            if 'outbox_db' in locals():
                outbox_db.close()

    # 4. Clean Up
    try:
        os.remove(file_path)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Cleaned up processed file: {file_path}")
    except Exception as e:
        print(f"ERROR: Could not delete file {file_path}: {e}")


# --- 6. Watchdog Setup (Engine's main work loop) ---

class EngineWatchdogHandler(FileSystemEventHandler):
    """Handles file system events (file creation) and triggers processing."""
    def on_created(self, event):
        if event.is_directory:
            return
            
        file_path = event.src_path
        
        # Simple check to ignore temporary files or configuration files
        if file_path.endswith('~') or file_path.startswith('.'):
            return

        # Watchdog is triggered AS SOON as the API starts writing the file.
        # We need a small, robust delay to ensure the API finishes writing.
        time.sleep(0.5) 

        try:
             print(f"[{datetime.now().strftime('%H:%M:%S')}] 🚨 Watchdog detected new file: {file_path}")
             process_file(file_path)
             
        except Exception as e:
            print(f"ERROR in Watchdog handler processing {file_path}: {e}")
            

# --- 7. Main Execution Block ---

if __name__ == "__main__":
    
    # 1. Global Model Loading
    try:
        model = YOLO('/app/yolov8n.pt') # Load model from the expected path in the container
        print("✅ YOLO Model loaded successfully.")
    except Exception as e:
        print(f"FATAL ERROR: Could not load YOLO model: {e}")
        # Setting model to None allows the server to start, but processing will fail gracefully
        model = None 

    # 2. Database Initialization
    setup_primary_db()
    setup_outbox_db()
    
    # 3. Start the Retry Worker in a background thread
    worker_thread = threading.Thread(target=retry_worker, daemon=True)
    worker_thread.start()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Background Retry Worker started.")
    
    # 4. Start the Watchdog Observer
    event_handler = EngineWatchdogHandler()
    observer = Observer()
    # Recursively watch the entire shared volume for client sub-folders
    observer.schedule(event_handler, str(WATCHDOG_DIR), recursive=True) 
    observer.start()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🐕 Watchdog Engine started, monitoring {WATCHDOG_DIR}")

    # Keep the main thread alive while the observer runs in the background
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
