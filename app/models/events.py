from pydantic import BaseModel, Field
from datetime import datetime
from typing import Dict, Any, Optional
from enum import Enum

class EventStatus(str, Enum):
    RECEIVED = "received"
    PROCESSED = "processed"
    FAILED = "failed"
    COMPLETED = "completed"

class BaseEvent(BaseModel):
    """Generic base class for all system events."""
    id: str
    source: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    payload: Dict[str, Any]

class ProcessedEvent(BaseModel):
    """The enriched and transformed output event."""
    correlation_id: str
    status: EventStatus
    data: Dict[str, Any]
    processed_at: datetime = Field(default_factory=datetime.utcnow)
    version: str = "1.0"
