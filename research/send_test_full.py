import redis
from rq import Queue
import uuid
import time
import json
import os
from datetime import datetime

# --- Configuration ---
# Match these settings to your docker-compose.yml
REDIS_HOST = 'localhost' # Use 'localhost' from your host machine
REDIS_PORT = 6379
QUEUE_NAME = 'dca_process_queue'

# The path where the dummy image file will be created.
# This must match the mounted volume path on your HOST machine.
# Assuming your host current directory is mapped to /app in the container.
# The container expects the image in /app/event_captures, so we create it locally.
HOST_CAPTURE_DIR = './event_captures'

# --- Setup ---
try:
    # Connect to Redis
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    r.ping()
    q = Queue(QUEUE_NAME, connection=r)
    print(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}...")
    print("✅ Redis connection successful.")
except redis.exceptions.ConnectionError as e:
    print(f"❌ Redis connection failed: {e}")
    exit(1)

def enqueue_test_job():
    """Generates a job, creates a dummy file, enqueues the job, and cleans up."""
    
    # 1. Generate a unique file name
    file_id = uuid.uuid4().hex[:8]
    image_filename = f"test_image_{file_id}.jpg"
    
    # The container path is used inside the job payload
    container_image_path = f"/app/{HOST_CAPTURE_DIR.strip('./')}/{image_filename}"
    # The host path is used for creating the file
    host_image_path = os.path.join(HOST_CAPTURE_DIR, image_filename)

    # 2. Ensure the host directory exists
    os.makedirs(HOST_CAPTURE_DIR, exist_ok=True)
    
    # 3. Create a dummy file on the host (shared volume)
    try:
        with open(host_image_path, 'w') as f:
            # We don't need content, just the file to exist for os.path.exists()
            pass 
        print(f"📄 Dummy file created on host: {host_image_path}")
    except Exception as e:
        print(f"❌ Failed to create dummy file: {e}")
        return

    # 4. Construct the payload
    payload = {
        "camera_id": "CAM_TEST_001",
        "device_type": "smart-camera",
        "timestamp": time.time(),
        "image_path": container_image_path # Use the CONTAINER path in the job payload
    }

    # 5. Enqueue the job
    job = q.enqueue(
        'worker_runner.process_payload', # Job function to call
        payload,
        job_timeout='5m', 
        result_ttl=500,
        job_id=str(uuid.uuid4())
    )

    print(f"\n🚀 Successfully enqueued job to '{QUEUE_NAME}'.")
    print(f"Job ID: {job.id}")
    print(f"Payload: {json.dumps(payload, indent=4)}")

    # 6. Wait for the job to complete (optional, but helpful for testing)
    print("\nWaiting for job completion in dca_engine (max 10s)...")
    start_time = time.time()
    while not job.is_finished and not job.is_failed and (time.time() - start_time < 10):
        time.sleep(1)

    if job.is_finished:
        print(f"\n✅ Job finished. Check logs for persistence and action attempts.")
    elif job.is_failed:
        print(f"\n❌ Job failed in worker. Check dca_engine logs for traceback.")
    else:
        print(f"\n⏳ Job still running or timed out waiting for status. Check dca_engine logs.")
    
    # NOTE: The dca_engine worker is responsible for cleaning up the image,
    # but we can add a fallback cleanup here just in case the worker fails early.
    time.sleep(1) # Give the worker a moment to clean up
    if os.path.exists(host_image_path):
        os.remove(host_image_path)
        print(f"🧹 Fallback cleanup: Removed dummy file {host_image_path}")


if __name__ == '__main__':
    enqueue_test_job()
