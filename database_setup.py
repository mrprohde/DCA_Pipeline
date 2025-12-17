import os
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy_utils import database_exists, create_database
from dca_models import Base # Assuming Base is defined in dca_models.py

# --- 1. Primary Database (PostgreSQL) Setup ---
# URL is provided via environment variable (PRIMARY_DB_URL)
PRIMARY_DB_URL = os.environ.get(
    'PRIMARY_DB_URL', 
    'postgresql://dca_user:dca_password@dca_db_server/dca_db' # Default for Docker
)
PrimaryEngine = create_engine(PRIMARY_DB_URL)

# Check if the database exists on the PostgreSQL server, create it if not
if not database_exists(PrimaryEngine.url):
    print(f"PostgreSQL DB not found, attempting to create: {PrimaryEngine.url.database}")
    create_database(PrimaryEngine.url)
    print("✅ PostgreSQL Database created.")

# Define the Session Factory for the Primary DB (PostgreSQL)
PrimarySessionLocal = sessionmaker(
    autocommit=False, 
    autoflush=False, 
    bind=PrimaryEngine
)
print("✅ PrimarySessionLocal (PostgreSQL) configured.")


# --- 2. Outbox Database (SQLite) Setup ---
# URL is provided via environment variable (OUTBOX_DB_URL)
OUTBOX_DB_URL = os.environ.get(
    'OUTBOX_DB_URL', 
    'sqlite:////app/data/outbox.db' # Default for Docker
)
# Note: SQLite creates the file if it doesn't exist upon connection/first use
OutboxEngine = create_engine(OUTBOX_DB_URL)

# Define the Session Factory for the Outbox DB (SQLite)
OutboxSessionLocal = sessionmaker(
    autocommit=False, 
    autoflush=False, 
    bind=OutboxEngine
)
print("✅ OutboxSessionLocal (SQLite) configured.")


def setup_database_schema():
    """
    Creates/Recreates all tables for development testing.
    """
    print("⚠️ Dropping and recreating Primary DB tables (DEVELOPMENT MODE)...")
    
    # 1. Drop and Recreate tables in the Primary (PostgreSQL) database
    # This is the line that clears the old 'eventlog' table without 'Confidence'
    Base.metadata.drop_all(bind=PrimaryEngine)
    Base.metadata.create_all(bind=PrimaryEngine)
    print("✅ Primary DB tables (EventLog, ActionRule, etc.) recreated.")
    
    # 2. Drop and Recreate tables needed for the Outbox logic (SQLite)
    Base.metadata.drop_all(bind=OutboxEngine)
    Base.metadata.create_all(bind=OutboxEngine)
    print("✅ Outbox DB table (OutboxEntry) recreated.")


if __name__ == '__main__':
    # Run schema setup when executed directly (e.g., in a separate setup container)
    setup_database_schema()

