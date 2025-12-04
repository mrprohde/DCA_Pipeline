# dca_database.py

from sqlalchemy import create_engine, Column, Integer, String, DateTime, Boolean, text
from sqlalchemy.dialects.postgresql import JSONB 
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from datetime import datetime
import os

# --- Configuration ---
# Use environment variable set in docker-compose.yml
DB_URL = os.environ.get('PRIMARY_DB_URL', 'postgresql+psycopg2://dca_user:devonsecurepass@db:5432/dca_db') 

Base = declarative_base()
# ---

# ====================================================================
# A. EVENT LOG MODEL (Matches the table we've been using)
# ====================================================================
class EventLog(Base):
    __tablename__ = 'event_log'

    # Primary Event Identification
    eventid = Column('EventID', Integer, primary_key=True, autoincrement=True)
    timestamp = Column('Timestamp', DateTime, default=datetime.utcnow)
    
    # Camera / Source Information
    cameraid = Column('CameraID', String, nullable=False, index=True)
    devicetype = Column('DeviceType', String)
    location = Column('Location', String)
    capabilities = Column('Capabilities', String) # X-DCA-Caps header
    triggermethod = Column('TriggerMethod', String)
    
    # Event Details
    triggersource = Column('TriggerSource', String) # e.g., 'PIR', 'API_Manual'
    capturetype = Column('CaptureType', String)     # e.g., 'jpeg', 'mp4'
    classification = Column('Classification', String) # YOLO result
    filepath = Column('FilePath', String, nullable=False)
    keyframepath = Column('KeyFramePath', String) # Path to a thumbnail/keyframe
    
    # NEW: Simple field to confirm action was processed (P3.1 prep)
    action_processed = Column('ActionProcessed', Boolean, default=False)


# ====================================================================
# B. ACTION RULE MODEL (P2.1 Focus)
# ====================================================================
class ActionRule(Base):
    """
    Defines the table for dynamic action rules, tuneable by detection type.
    """
    __tablename__ = 'action_rules'

    rule_id = Column('RuleID', Integer, primary_key=True, autoincrement=True)
    
    # Trigger Condition
    classification = Column('Classification', String, nullable=False, index=True) # e.g., 'animal', 'car'

    # Action Definition
    action_type = Column('ActionType', String, nullable=False)                 # e.g., 'LOG_ONLY', 'START_VIDEO_MONITOR'
    action_target = Column('ActionTarget', String, nullable=True)             # e.g., '60s', 'devon@email.com'
    parameters = Column('Parameters', JSONB, nullable=True)                     # Flexible JSONB for complex conditions
    
    # Status
    enabled = Column('Enabled', Boolean, default=True) 

# ====================================================================
# C. DATABASE SETUP FUNCTIONS
# ====================================================================

def get_db_session():
    """
    Creates the database engine and returns a configured Session object.
    """
    engine = create_engine(DB_URL)
    Session = sessionmaker(bind=engine)
    return Session()

def initialize_database():
    """
    Creates all defined tables (EventLog, ActionRule) in the PostgreSQL DB.
    This function should be called during worker startup.
    """
    print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚙️ Initializing PostgreSQL database structure...")
    engine = create_engine(DB_URL)
    
    # This command creates tables only if they do not exist
    Base.metadata.create_all(engine)
    print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Database tables created/verified (EventLog, ActionRule).")

# ====================================================================
# D. INITIAL SEEDING (FOR TESTING)
# ====================================================================

def seed_initial_action_rules(session):
    """
    Inserts a basic rule for testing the Action layer lookup.
    """
    if session.query(ActionRule).count() == 0:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ Seeding initial action rule...")
        
        # Rule: If an animal is detected, just log it.
        initial_rule = ActionRule(
            classification='animal',
            action_type='LOG_ONLY',
            action_target='console',
            parameters={'priority': 'low'},
            enabled=True
        )
        session.add(initial_rule)
        session.commit()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Initial rule seeded: If 'animal' then 'LOG_ONLY'.")


if __name__ == '__main__':
    # Simple check when running this file directly
    initialize_database()
    session = get_db_session()
    seed_initial_action_rules(session)
    session.close()
