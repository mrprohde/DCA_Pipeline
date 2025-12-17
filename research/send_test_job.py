import os
from redis import Redis
from rq import Queue
import uuid
import time
import json

# --- Configuration ---
# Assuming your Redis host is accessible via REDIS_HOST environment variable
# If running locally outside Docker, replace 'redis' with 'localhost' or your container's exposed port
REDIS_HOST = os.environ.get('REDIS_HOST', 'localhost')
REDIS_PORT = 6379 # Default Redis port
QUEUE_NAME = 'dca_process_queue'

# --- The Test Job Payload ---
# This payload will be processed by the worker's process_payload function.
# NOTE: You MUST ensure a dummy image file exists at this path in the shared volume!
# Let's use a dummy path since YOLO will try to load it.
IMAGE_FILE = f'/app/event_captures/test_image_{uuid.uuid4().hex[:8]}.jpg'

# The worker checks for the object 'refrigerator' to trigger the seeded action rule.
# For a successful run, we need YOLO to detect 'refrigerator'. 
# Since we don't have a real YOLO image here, we'll focus on the job structure. 
# We'll use a placeholder and monitor for the 'ValueError' (image not found) to confirm the job ran.
TEST_PAYLOAD = {
    'camera_id': 'CAM_TEST_001',
    'device_type': 'smart-camera',
    'timestamp': time.time(),
    'image_path': IMAGE_FILE 
}


def enqueue_test_job():
    """Connects to Redis and enqueues the job."""
    try:
        # 1. Connect to Redis
        print(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}...")
        redis_conn = Redis(host=REDIS_HOST, port=REDIS_PORT)
        # Ping to ensure connection is live
        redis_conn.ping() 
        print("✅ Redis connection successful.")

        # 2. Get the Queue
        q = Queue(QUEUE_NAME, connection=redis_conn)
        
        # 3. Enqueue the job, referencing the function process_payload in dca_engine_worker module
        # Note: Since the worker runs `dca_engine_worker.py`, we enqueue the function from the module name.
        job = q.enqueue('dca_engine_worker.process_payload', TEST_PAYLOAD, job_timeout=300)

        print(f"\n🚀 Successfully enqueued job to '{QUEUE_NAME}'.")
        print(f"Job ID: {job.id}")
        print(f"Payload: {json.dumps(TEST_PAYLOAD, indent=4)}")
        print("\nNow check the dca_engine logs for output.")

    except Exception as e:
        print(f"\n❌ ERROR during job submission: {e}")
        print("Ensure the REDIS_HOST environment variable is set correctly.")

if __name__ == '__main__':
    # Set the host if running locally outside the default Docker network
    # os.environ['REDIS_HOST'] = 'localhost' 
    
    # NOTE: If you are running this from your host machine, you need to ensure 
    # the REDIS_HOST points to the correct place (e.g., 'localhost' or the exposed port).
    # If running inside another container, 'redis' is the correct hostname.
    
    enqueue_test_job()
