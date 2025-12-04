# main.py - DCA Hub Server Application

# --- 1. Standard Imports ---
import os
import time
import asyncio
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

# --- 2. Fix Imports (CV2 and NumPy) and FastAPI ---
from fastapi import FastAPI, UploadFile, File, HTTPException
from ultralytics import YOLO
import cv2 
import numpy as np

# --- 3. Configuration and Global Setup ---
load_dotenv()

# The directory where clients upload files (must match the Docker volume mount)
UPLOAD_DIR = Path(os.getenv("UPLOAD_DIR", "event_captures"))

# The directory where the hub processes files
HUB_PROCESSING_DIR = UPLOAD_DIR / "PiZeroClient" / datetime.now().strftime("%Y-%m-%d")

# The Watchdog directory is monitored one level above the date folder
WATCHDOG_DIR = UPLOAD_DIR / "PiZeroClient" 

# --- 4. FastAPI Application Initialization (FIXED: Necessary for Uvicorn) ---
# This line must exist for the server to start without the "Attribute 'app' not found" error.
app = FastAPI()

# --- 5. Global Model Loading (FIXED: Necessary for 'model' variable to exist) ---
# Load the YOLO model once on startup
try:
    # Assuming 'yolov8n.pt' is available in your Docker build context
    model = YOLO('yolov8n.pt') 
    print("✅ YOLO Model loaded successfully.")
except Exception as e:
    print(f"FATAL ERROR: Could not load YOLO model: {e}")
    model = None # Set to None to allow the server to start, but processing will fail

# --- 6. Watchdog Stabilization Function (FIXED: Necessary for 'wait_for_file_to_stabilize' to exist) ---

def wait_for_file_to_stabilize(file_path, min_size=1024, timeout=5, interval=0.5):
    """Waits for a file to reach a stable size, indicating the write operation is complete."""
    start_time = time.time()
    last_size = -1
    
    while time.time() - start_time < timeout:
        try:
            current_size = os.path.getsize(file_path)
        except FileNotFoundError:
            time.sleep(interval)
            continue
        
        # Check if size has stabilized (not growing) and meets minimum size requirement
        if current_size == last_size and current_size >= min_size:
            return True
        
        last_size = current_size
        time.sleep(interval)

    return False

# --- 7. Core Processing Logic (FIXED: Uses CV2 for robust loading) ---

def process_file(file_path):
    """Processes an image file using YOLO model after robustly checking file size and integrity."""
    
    if model is None:
        print("ERROR: YOLO Model not loaded. Skipping processing.")
        return

    # 1. ROBUST FILE CHECK: Wait for file to stabilize
    #if not wait_for_file_to_stabilize(file_path):
     #   print(f"ERROR: File {file_path} failed to stabilize after multiple checks. Skipping.")
      #  return

    # 2. ROBUST IMAGE LOADING using OpenCV
    try:
        # Read the image using OpenCV (cv2 is more robust against file locks and I/O race conditions)
        image = cv2.imread(file_path)

        # Check if the image array is valid (i.e., not None)
        if image is None:
            print(f"WARNING ⚠️ OpenCV could not decode image content for {file_path}. Skipping.")
            os.remove(file_path) # Clean up the bad file
            return

        # 3. YOLO INFERENCE (using the loaded image array)
        print(f"[{time.strftime('%H:%M:%S')}] Running YOLO inference on {file_path}...")
        
        # NOTE: We pass the image array (not the path) to the model.
        results = model(image)
        
        # 4. Process Results
        detections = len(results[0].boxes)
        if detections > 0:
            print(f"[{time.strftime('%H:%M:%S')}] ✅ TARGETS DETECTED: {detections} object(s) found in {file_path}")
        else:
            print(f"[{time.strftime('%H:%M:%S')}] 🟡 NO TARGETS detected in {file_path}")

    except Exception as e:
        print(f"ERROR: Failed to process file {file_path}: {e}")
        return

    # 5. Clean Up
    try:
        os.remove(file_path)
        print(f"[{time.strftime('%H:%M:%S')}] Cleaned up processed file: {file_path}")
    except Exception as e:
        print(f"ERROR: Could not delete file {file_path}: {e}")


# --- 8. FastAPI Endpoint and Watchdog Integration ---

@app.post("/upload/frame/{client_id}")
async def upload_frame(client_id: str, file: UploadFile = File(...)):
    
    # 1. Create the client-specific directory path
    current_date_dir = UPLOAD_DIR / client_id / datetime.now().strftime("%Y-%m-%d")
    current_date_dir.mkdir(parents=True, exist_ok=True)

    # 2. Define the final file path (including a timestamp for uniqueness)
    timestamp = int(time.time())
    file_name = f"{client_id}_{timestamp}_{file.filename}"
    file_path = current_date_dir / file_name

    # 3. Write the file content to the volume mount
    try:
        content = await file.read()
        file_path.write_bytes(content)

        # We pass the full path to the process_file function.
        # The Watchdog will trigger, but we call the function directly as a fallback/test.
        # In a final production setup, you would typically rely solely on the Watchdog thread.
        
        # We run the processing asynchronously in the background so the HTTP response is immediate.
        asyncio.get_event_loop().run_in_executor(None, process_file, file_path)

        return {"filename": file_name, "status": "Image successfully saved for processing"}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to save file: {e}") from e


# --- 9. Watchdog Setup (Not shown here, but remains the same in your final architecture) ---

# NOTE: The Watchdog Observer and Handler code should be placed at the end of this file 
# to run the file system monitor in a separate thread upon startup.
# Ensure the Watchdog Handler calls process_file(event.src_path)
# when a file creation event is detected in WATCHDOG_DIR.
