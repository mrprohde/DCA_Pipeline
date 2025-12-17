import redis
from rq import Queue
import uuid
import time
import json

REDIS_HOST = 'localhost'
REDIS_PORT = 6379
QUEUE_NAME = 'dca_process_queue'

try:
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    r.ping()
    q = Queue(QUEUE_NAME, connection=r)
    print(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}...")
    print("✅ Redis connection successful.")
except redis.exceptions.ConnectionError as e:
    print(f"❌ Redis connection failed: {e}")
    exit(1)

payload = {
    "camera_id": "CAM_TEST_002",
    "device_type": "dummy",
    "timestamp": time.time(),
    "image_path": None # Intentionally skip image processing
}

# Enqueue the job, which will immediately fail with the 'missing image_path' error.
job = q.enqueue(
    'dca_engine_worker.process_payload',
    payload,
    job_timeout='5m', 
    result_ttl=500,
    job_id=str(uuid.uuid4())
)

print(f"\n🚀 Successfully enqueued basic job to '{QUEUE_NAME}'.")
print(f"Job ID: {job.id}")
