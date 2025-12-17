# send_test_job_full.py (Updated for Real Image Test)

import redis
from rq import Queue
import uuid
import time
import json
import os
from datetime import datetime

# --- Configuration ---
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
QUEUE_NAME = 'dca_process_queue'

# Use a fixed, known image file name that MUST exist in the host's event_captures/ directory
# NOTE: You must place your reliable 'dog' image into ./event_captures/ and name it test_dog.jpg
IMAGE_FILENAME = "test_dog.jpg"

# The path where the image file must exist on the HOST
HOST_CAPTURE_DIR = './event_captures'

# The path the dca_engine container will use to find the file
CONTAINER_IMAGE_PATH = f"/app/{HOST_CAPTURE_DIR.strip('./')}/{IMAGE_FILENAME}"

# --- Setup ---
try:
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    r.ping()
    q = Queue(QUEUE_NAME, connection=r)
    print(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}...")
    print("✅ Redis connection successful.")
except redis.exceptions.ConnectionError as e:
    print(f"❌ Redis connection failed: {e}")
    exit(1)

def enqueue_test_job():
    """Generates a job for a fixed image, enqueues the job, and reports status."""
    
    # Check if the required file exists on the host
    host_image_path = os.path.join(HOST_CAPTURE_DIR, IMAGE_FILENAME)
    if not os.path.exists(host_image_path):
        print(f"\n🛑 CRITICAL ERROR: The required test image '{host_image_path}' was not found.")
        print("Please place a reliable image (like a dog) into that location.")
        return

    print(f"\n📄 Found test image: {host_image_path}")

    # 1. Construct the payload
    payload = {
        "camera_id": "CAM_TEST_001",
        "device_type": "smart-camera",
        "timestamp": time.time(),
        "image_path": CONTAINER_IMAGE_PATH # Use the CONTAINER path in the job payload
    }

    # 2. Enqueue the job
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

    # 3. Wait for the job to complete (optional, but helpful for testing)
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
    
    # 4. NOTE: The dca_engine worker is responsible for cleaning up the image.
    # We will temporarily REMOVE the image cleanup logic from the worker to re-run this test later.
    

if __name__ == '__main__':
    enqueue_test_job()
