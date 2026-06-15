from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional, List
from enum import Enum

class BetStatus(str, Enum):
    PENDING = "pending"
    ACCEPTED = "accepted"
    REJECTED = "rejected"
    SETTLED = "settled"

class BetSelection(BaseModel):
    selection_id: str
    market_id: str
    odds: float
    event_id: str

class RawBet(BaseModel):
    external_bet_id: str
    user_id: str
    selections: List[BetSelection]
    stake: float = Field(gt=0)
    currency: str = "GBP"
    timestamp: datetime = Field(default_factory=datetime.utcnow)

class BetStreamEvent(BaseModel):
    """The enriched and transformed event for the output stream."""
    event_id: str
    bet_id: str
    user_id: str
    total_stake: float
    status: BetStatus
    processed_at: datetime = Field(default_factory=datetime.utcnow)
    version: str = "1.0"
