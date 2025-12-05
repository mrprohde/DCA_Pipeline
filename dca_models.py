# /home/devon/smart-camera-dca/dca_models.py

from sqlalchemy import Column, Integer, String, Boolean, DateTime, func
from sqlalchemy.orm import declarative_base
from sqlalchemy.types import JSON 
from pydantic import BaseModel, conint
from datetime import datetime
from typing import Optional, Dict, Any

# --- SQLAlchemy Database Models (Used by API to Query DB) ---

# Base class from which all models inherit
Base = declarative_base()

class CameraHealth(Base):
    """Stores the current health/status of a specific camera client."""
    __tablename__ = 'camera_health'

    CameraID = Column(String, primary_key=True, index=True) # Matches client ID
    DeviceType = Column(String, nullable=False) # e.g., 'Pi5', 'PiZero'
    Location = Column(String) # e.g., 'Front Porch', 'Garden'
    LastSeen = Column(DateTime, default=func.now(), nullable=False)
    Status = Column(String, default='ONLINE') # e.g., 'ONLINE', 'OFFLINE', 'ALERT'
    UptimeSeconds = Column(Integer)
    CPU_Temp = Column(String)
    DiskUsage = Column(String)
    
    # JSON field for extended data (e.g., specific sensor readings)
    ExtendedData = Column(JSON, default={})

class CameraHealthSchema(BaseModel):
    """Schema for displaying camera health information."""
    CameraID: str
    DeviceType: str
    Location: Optional[str] = None
    LastSeen: datetime
    Status: str = 'ONLINE'
    UptimeSeconds: Optional[int] = None
    CPU_Temp: Optional[str] = None
    DiskUsage: Optional[str] = None
    ExtendedData: Optional[dict] = {}

    class Config:
        from_attributes = True


class EventLog(Base):
    """Stores the history of all captured and processed events."""
    __tablename__ = 'eventlog'
    
    EventID = Column(Integer, primary_key=True, index=True)
    Timestamp = Column(DateTime, default=func.now(), index=True)
    CameraID = Column(String, index=True)
    DeviceType = Column(String)
    Location = Column(String)
    CaptureType = Column(String)
    # The classification result, stored as text/JSON string
    Classification = Column(String) 
    FilePath = Column(String)
    ActionTriggered = Column(String)

class ActionRule(Base):
    """Stores the tunable rules for what to do after classification."""
    __tablename__ = 'actionrule'
    
    RuleID = Column(Integer, primary_key=True, index=True)
    Classification = Column(String, unique=True, index=True)
    ActionType = Column(String)
    ActionTarget = Column(String)
    # This JSON field supports our advanced action logic vision
    Parameters = Column(String) 
    Enabled = Column(Boolean, default=True)

class OutboxEntry(Base):
    """
    Stores actions (like webhooks or notifications) waiting to be dispatched 
    to an external target, enabling reliable delivery via the Outbox Pattern.
    """
    __tablename__ = 'outbox'

    OutboxID = Column(Integer, primary_key=True, index=True)
    Timestamp = Column(DateTime, default=func.now(), index=True)
    ActionType = Column(String, nullable=False)  # e.g., 'WEBHOOK', 'EMAIL', 'LOCAL_CMD'
    ActionTarget = Column(String)  # e.g., URL for webhook, email address
    # JSON field stores the full data payload needed for the external action
    Payload = Column(JSON, nullable=False) 
    Status = Column(String, default='PENDING', index=True) # PENDING, SENT, FAILED
    EventID = Column(Integer) # Optional foreign key to the EventLog that triggered this action

# --- Pydantic Schemas (Used by API to Define Response Structure) ---

class EventLogRead(BaseModel):
    """Schema for displaying an Event Log entry to the client."""
    EventID: int
    Timestamp: datetime
    CameraID: str
    DeviceType: Optional[str] = None
    Location: Optional[str] = None
    CaptureType: str
    Classification: str 
    FilePath: str
    ActionTriggered: str

    class Config:
        from_attributes = True

class ActionRuleRead(BaseModel):
    """Schema for viewing/editing an Action Rule."""
    RuleID: int
    Classification: str
    ActionType: str
    ActionTarget: Optional[str] = None
    Parameters: Optional[str] = None
    Enabled: bool
    
    class Config:
        from_attributes = True

# CRITICAL ADDITION for the /events endpoint
class PaginationParams(BaseModel):
    """Defines the query parameters for pagination."""
    skip: conint(ge=0) = 0 # Skip must be >= 0, default is 0
    limit: conint(ge=1, le=100) = 50 # Limit between 1 and 100, default is 50


# --- Pydantic Schemas for ActionRule CRUD ---

class ActionRuleCreate(BaseModel):
    """Schema for creating a new Action Rule (POST payload)."""
    Classification: str
    ActionType: str
    ActionTarget: Optional[str] = None
    Parameters: Optional[str] = None # JSON string for complex logic
    Enabled: bool = True

class ActionRuleUpdate(ActionRuleCreate):
    """Schema for updating an existing Action Rule (PUT/PATCH payload)."""
    # Inherits all fields from ActionRuleCreate, allowing for partial updates
    pass
