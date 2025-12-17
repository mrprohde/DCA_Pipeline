import os
from sqlalchemy import Column, Integer, String, Boolean, DateTime, Text, func
from sqlalchemy.orm import declarative_base, Mapped, mapped_column
from sqlalchemy.types import JSON
from pydantic import BaseModel, conint
from datetime import datetime
from typing import Optional, Dict, Any

# --- SQLAlchemy Database Models (ORM) ---

# Base class for the main PostgreSQL database
Base = declarative_base()

class CameraHealth(Base):
    """
    ORM Model for the 'camera_health' table.
    Stores the current status, configuration, and diagnostics of each camera client.
    """
    __tablename__ = 'camera_health'

    CameraID = Column(String, primary_key=True, index=True) 
    DeviceType = Column(String, nullable=False)
    Location = Column(String) 
    LastSeen = Column(DateTime, default=func.now(), nullable=False) 
    Status = Column(String, default='ONLINE')
    UptimeSeconds = Column(Integer)
    CPU_Temp = Column(String)
    DiskUsage = Column(String)
    ExtendedData = Column(JSON, default={})

class EventLog(Base):
    """
    ORM Model for the 'eventlog' table.
    Stores the history of all captured and processed events after YOLO inference.
    """
    __tablename__ = 'eventlog'

    EventID = Column(Integer, primary_key=True, index=True)
    Timestamp = Column(DateTime, default=func.now(), index=True)
    CameraID = Column(String, index=True)
    DeviceType = Column(String)
    Location = Column(String)
    CaptureType = Column(String)
    Classification = Column(String)
    FilePath = Column(String)
    ActionTriggered = Column(String)
    Confidence = Column(String)
    ProcessingTime = Column(Integer)
    Metadata = Column(JSON, default={})

class ActionRule(Base):
    """
    ORM Model for the 'actionrule' table.
    Defines the tunable rules that govern the system's external actions based on classification.
    """
    __tablename__ = 'actionrule'

    RuleID = Column(Integer, primary_key=True, index=True)
    Classification = Column(String, unique=True, index=True)
    ActionType = Column(String)
    ActionTarget = Column(String)
    Parameters = Column(String)
    Enabled = Column(Boolean, default=True)

# --- CORRECTED OutboxJob Model ---

class OutboxJob(Base):
    """
    CORRECTED ORM Model for the Worker Outbox job resilience/retry.
    Includes all fields referenced in worker_runner.py.
    """
    __tablename__ = 'outbox_jobs'

    # CRITICAL FIX: Add Timestamp column required by the schema
    Timestamp = Column(DateTime, default=func.now(), nullable=False)

    # The ID of the Outbox entry (SQLite PK)
    OutboxID = Column(Integer, primary_key=True, index=True) 
    
    # Reference to the rule that triggered the action
    RuleID = Column(Integer, nullable=False)
    # Reference to the event log entry that created the action
    EventID = Column(Integer, nullable=False)
    
    ActionType = Column(String, nullable=False)
    ActionTarget = Column(String, nullable=False)
    # Payload is stored as the full, stringified JSON payload for the webhook
    Payload = Column(Text, nullable=False) 
    
    # Tracking fields used by the retry worker in worker_runner.py
    # **FIX: Status is now capitalized to match usage**
    Status = Column(String, default="PENDING", nullable=False) 
    # **FIX: AttemptCount matches usage (was retry_count)**
    AttemptCount = Column(Integer, default=1, nullable=False)
    
    # Tracking last action
    LastAttempt = Column(DateTime, default=func.now(), nullable=False)
    FailureReason = Column(Text, default="N/A")

# ==========================================================
# --- Pydantic Schemas (API Data Validation and Serialization) ---
# NOTE: All Pydantic classes are defined at the module level (no indentation)
# ==========================================================

class CameraHealthSchema(BaseModel):
    """Schema for reading/displaying the Camera Health status via the API."""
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

class EventLogRead(BaseModel):
    """Schema for displaying an Event Log entry to the client (GET responses)."""
    EventID: int
    Timestamp: datetime
    CameraID: str
    DeviceType: Optional[str] = None
    Location: Optional[str] = None
    CaptureType: str
    Classification: str
    FilePath: str
    ActionTriggered: Optional[str] = None

    class Config:
        from_attributes = True

class ActionRuleRead(BaseModel):
    """Schema for reading/viewing an Action Rule from the API."""
    RuleID: int
    Classification: str
    ActionType: str
    ActionTarget: Optional[str] = None
    Parameters: Optional[str] = None
    Enabled: bool

    class Config:
        from_attributes = True

class PaginationParams(BaseModel):
    """Defines the standard query parameters for paginated API endpoints."""
    skip: conint(ge=0) = 0
    limit: conint(ge=1, le=100) = 50

# --- Pydantic Schemas for ActionRule CRUD (C/U) ---

class ActionRuleCreate(BaseModel):
    """Schema for creating a new Action Rule (POST payload to /rules)."""
    Classification: str
    ActionType: str
    ActionTarget: Optional[str] = None
    Parameters: Optional[str] = None
    Enabled: bool = True

class ActionRuleUpdate(ActionRuleCreate):
    """Schema for updating an existing Action Rule."""
    pass
