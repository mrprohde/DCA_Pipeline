# dca_outbox.py - Resilience Outbox ORM and logic

from sqlalchemy import Column, Integer, String, DateTime, func
from sqlalchemy.orm import declarative_base, Mapped, mapped_column
from sqlalchemy.types import JSON
from datetime import datetime
from typing import Optional

# Base class for the SQLite Outbox database
OutboxBase = declarative_base()

class OutboxJob(OutboxBase):
    """
    ORM Model for the 'outbox_jobs' table (SQLite).
    Implements the Outbox Pattern for reliable action delivery.
    """
    __tablename__ = "outbox_jobs"

    OutboxID: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    Timestamp: Mapped[datetime] = mapped_column(DateTime, default=func.now(), index=True)
    ActionType: Mapped[str] = mapped_column(String, nullable=False)
    ActionTarget: Mapped[Optional[str]] = mapped_column(String)
    
    RuleID: Mapped[Optional[int]] = mapped_column(Integer, index=True)
    AttemptCount: Mapped[int] = mapped_column(Integer, default=1)
    LastAttempt: Mapped[datetime] = mapped_column(DateTime, default=func.now())
    FailureReason: Mapped[Optional[str]] = mapped_column(String)
    
    # Payload is stored as a JSON string to keep flexibility
    Payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    Status: Mapped[str] = mapped_column(String, default='PENDING', index=True)
    EventID: Mapped[Optional[int]] = mapped_column(Integer)

    def __repr__(self) -> str:
        return f"OutboxJob(id={self.OutboxID}, ActionType='{self.ActionType}', status='{self.Status}')"

# We can keep the placeholder logic here, but for now, we only need the ORM models:
# class OutboxRetryWorker:
#     # ... (Placeholder code omitted for now to keep the file clean and focused)
