import uuid
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class IngestEvent(BaseModel):
    """
    Structured envelope model for ingestion via HTTP.
    Matches standard streaming message wrappers.
    """

    model_config = ConfigDict(populate_by_name=True)

    correlation_id: str = Field(default_factory=lambda: f"corr_{uuid.uuid4().hex[:16]}")
    message_type: str = Field(
        ..., description="Message type (e.g. OrderPending, OrderAccepted)"
    )
    major_version: str = Field(default="3", description="API Version")
    payload: dict[str, Any] = Field(
        ..., description="Order payload conforming to OrderMessageV3"
    )

    @field_validator("payload")
    @classmethod
    def payload_must_not_be_empty(cls, v: dict[str, Any]) -> dict[str, Any]:
        if not v:
            raise ValueError("Payload cannot be empty")
        return v
