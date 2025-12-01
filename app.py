# app.py

from fastapi import FastAPI, File, UploadFile
from pathlib import Path
import os
import time

# CRITICAL LINE: Define the FastAPI application object named 'app'
app = FastAPI()

# Define the base directory for saving images (Must match docker volume)
MONITOR_FOLDER = 'event_captures'

# --- API ENDPOINTS ---

@app.get("/")
def read_root():
    """Simple health check endpoint."""
    return {"status": "ok", "service": "DCA Hub Ingestion"}

@app.post("/upload/frame/{camera_id}")
async def upload_frame(camera_id: str, file: UploadFile = File(...)):
    """
    Receives an image file from the remote client and saves it to the monitor folder.
    """
    try:
        # Create a subdirectory for the client/date if it doesn't exist
        timestamp = int(time.time())
        date_folder = time.strftime("%Y-%m-%d")
        
        # Path where the file will be temporarily saved for Watchdog to find
        save_dir = Path(MONITOR_FOLDER) / camera_id / date_folder
        os.makedirs(save_dir, exist_ok=True)
        
        # Use a unique filename
        file_extension = file.filename.split('.')[-1] if file.filename else 'jpg'
        filename = f"{camera_id}_{timestamp}_test_frame.{file_extension}"
        file_path = save_dir / filename
        
        # Read the file content
        content = await file.read()
        
        # Write the file content to disk
        # CRITICAL: This needs to finish writing before Watchdog processes it.
        with open(file_path, "wb") as f:
            f.write(content)

        return {"filename": filename, "status": "Image successfully saved for processing"}

    except Exception as e:
        print(f"ERROR saving file from {camera_id}: {e}")
        return {"status": "error", "message": f"Failed to save file: {e}"}

# End of app.py

