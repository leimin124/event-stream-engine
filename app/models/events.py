from pydantic import BaseModel, Field, field_validator, ConfigDict
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List
from enum import Enum
import uuid

class EventStatus(str, Enum):
    INITIALIZED = "initialized"
    VALIDATED = "validated"
    TRANSFORMING = "transforming"
    COMPLETED = "completed"
    FAILED = "failed"

class EventPriority(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

class EventMetadata(BaseModel):
    version: str = "2.0"
    producer_id: str
    ip_address: Optional[str] = None
    tags: List[str] = []

class BaseEvent(BaseModel):
    """Advanced Pydantic model with strict validation."""
    model_config = ConfigDict(populate_by_name=True)

    event_id: str = Field(default_factory=lambda: f"evt_{uuid.uuid4().hex[:12]}")
    source: str = Field(..., min_length=3, max_length=50)
    priority: EventPriority = EventPriority.MEDIUM
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    metadata: EventMetadata
    payload: Dict[str, Any]

    @field_validator('payload')
    @classmethod
    def payload_must_not_be_empty(cls, v: Dict[str, Any]) -> Dict[str, Any]:
        if not v:
            raise ValueError('Payload cannot be empty')
        return v

class ProcessedEvent(BaseModel):
    """Rich output model for the stream."""
    correlation_id: str
    original_event: BaseEvent
    status: EventStatus
    result: Dict[str, Any]
    metrics: Dict[str, float] = {}
    processed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
