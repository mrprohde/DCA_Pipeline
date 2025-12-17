from pydantic_settings import BaseSettings

# NEW IMPORT: Need the Redis client library
from redis import Redis 

class DCASettings(BaseSettings):
    # Redis/Queue Configuration
    REDIS_HOST: str = "dca_redis" # This is correct
    
    # Primary Database Configuration
    PRIMARY_DB_URL: str = "postgresql://dca_user:dca_password@dca_db_server/dca_db"
    
    # Worker Outbox Database Configuration
    OUTBOX_DB_URL: str = "sqlite:////app/data/outbox.db"
    
    # YOLO/Model Paths
    YOLO_MODEL_PATH: str = '/app/yolov8n.pt'

# Create a singleton instance of the settings for import
settings = DCASettings()

# ----------------------------------------------------
# RQ Worker Configuration (Required by 'rq worker -c')
# ----------------------------------------------------

# from worker_runner import DCAWorker

WORKER_CLASS = DCAWorker

# CRITICAL FIX: Define the Redis connection object for RQ to use.
# It uses the host from your Pydantic settings.
REDIS_CONNECTION = Redis(
    host=settings.REDIS_HOST,
    port=6379,
    # This decoder is often needed for cleaner interaction with RQ and Redis keys
    decode_responses=True 
)
