from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Currency(str, Enum):
    USD = "USD"
    EUR = "EUR"
    GBP = "GBP"
    AUD = "AUD"
    CAD = "CAD"


class Item(BaseModel):
    item_id: str
    description: str = Field(..., min_length=3)
    quantity: int = Field(..., gt=0)
    unit_price: float = Field(..., ge=0.0)


class DetSourceMetaData(BaseModel):
    sourcePartition: int
    sourceOffset: int
    timestamp: int
    msgOriginJurisdiction: str = "US"


class OrderMessageV3(BaseModel):
    """
    Source event consumed from the upstream topic.
    Includes rich nested validation.
    """

    model_config = ConfigDict(populate_by_name=True)

    orderRn: str = Field(
        ..., description="URN representing the order, e.g. urn:company:order:v3:uuid"
    )
    customerId: str = Field(..., pattern=r"^\d+$")
    currency: Currency
    amount: float = Field(..., ge=0.0)
    items: list[Item] = Field(..., min_items=1)
    detSourceMetaData: DetSourceMetaData | None = None

    @field_validator("items")
    @classmethod
    def total_matches_items(cls, items: list[Item]) -> list[Item]:
        if not items:
            raise ValueError("Items list cannot be empty")
        return items


# Target Models mapping to the FSM states
class OrderPendingV3(BaseModel):
    orderRn: str
    customerId: str
    status: str = "OrderPending"
    createdAt: int
    detSourceMetaData: DetSourceMetaData | None = None


class OrderAcceptedV3(BaseModel):
    orderRn: str
    customerId: str
    status: str = "OrderAccepted"
    acceptedAt: int
    amount: float
    invoiceNumber: str | None = None  # To demonstrate transformation / enrichment
    detSourceMetaData: DetSourceMetaData | None = None


class OrderRejectedV3(BaseModel):
    orderRn: str
    customerId: str
    status: str = "OrderRejected"
    rejectedAt: int
    reason: str = "Validation failed"
    detSourceMetaData: DetSourceMetaData | None = None


class OrderCancelledV3(BaseModel):
    orderRn: str
    customerId: str
    status: str = "OrderCancelled"
    cancelledAt: int
    detSourceMetaData: DetSourceMetaData | None = None


class OrderSettledV3(BaseModel):
    orderRn: str
    customerId: str
    status: str = "OrderSettled"
    settledAt: int
    settlementTxId: str
    detSourceMetaData: DetSourceMetaData | None = None


class OrderRefundedV3(BaseModel):
    orderRn: str
    customerId: str
    status: str = "OrderRefunded"
    refundedAt: int
    refundedAmount: float
    detSourceMetaData: DetSourceMetaData | None = None


class OrderStageAddedV3(BaseModel):
    orderRn: str
    customerId: str
    status: str = "OrderStageAdded"
    stageName: str
    addedAt: int
    detSourceMetaData: DetSourceMetaData | None = None
