import hashlib
import json
from typing import Any

from app.models.schemas import (
    OrderAcceptedV3,
    OrderCancelledV3,
    OrderMessageV3,
    OrderPendingV3,
    OrderRefundedV3,
    OrderRejectedV3,
    OrderSettledV3,
    OrderStageAddedV3,
)


# Helper to enrich metadata
def update_message_metadata(
    msg_origin_jurisdiction: str,
    offset: int,
    partition: int,
    timestamp: int,
    msg_value: dict[str, Any],
) -> dict[str, Any]:
    msg_value["detSourceMetaData"] = {
        "sourcePartition": partition,
        "sourceOffset": offset,
        "timestamp": timestamp,
        "msgOriginJurisdiction": msg_origin_jurisdiction,
    }
    return msg_value


# Validation / processing rules for each message type in V3
def validate_order_pending(
    json_data: dict[str, Any], msg_type_header: str
) -> dict[str, Any]:
    # 1. Validate against source schema
    source = OrderMessageV3.model_validate(json_data)

    # 2. Build target schema payload
    target = OrderPendingV3(
        orderRn=source.orderRn,
        customerId=source.customerId,
        createdAt=json_data.get(
            "createdAt",
            int(source.detSourceMetaData.timestamp if source.detSourceMetaData else 0),
        ),
    )
    return json.loads(target.model_dump_json(by_alias=True, exclude_none=True))


def validate_order_accepted(
    json_data: dict[str, Any], msg_type_header: str
) -> dict[str, Any]:
    source = OrderMessageV3.model_validate(json_data)

    # Showcase custom transformation/enrichment logic (e.g. generating an invoice number)
    invoice_seed = f"{source.orderRn}-{source.customerId}-{source.amount}"
    invoice_number = f"INV-{hashlib.md5(invoice_seed.encode()).hexdigest()[:8].upper()}"

    target = OrderAcceptedV3(
        orderRn=source.orderRn,
        customerId=source.customerId,
        acceptedAt=json_data.get(
            "acceptedAt",
            int(source.detSourceMetaData.timestamp if source.detSourceMetaData else 0),
        ),
        amount=source.amount,
        invoiceNumber=invoice_number,
    )
    return json.loads(target.model_dump_json(by_alias=True, exclude_none=True))


def validate_order_rejected(
    json_data: dict[str, Any], msg_type_header: str
) -> dict[str, Any]:
    source = OrderMessageV3.model_validate(json_data)
    target = OrderRejectedV3(
        orderRn=source.orderRn,
        customerId=source.customerId,
        rejectedAt=json_data.get(
            "rejectedAt",
            int(source.detSourceMetaData.timestamp if source.detSourceMetaData else 0),
        ),
        reason=json_data.get("reason", "Validation failed"),
    )
    return json.loads(target.model_dump_json(by_alias=True, exclude_none=True))


def validate_order_cancelled(
    json_data: dict[str, Any], msg_type_header: str
) -> dict[str, Any]:
    source = OrderMessageV3.model_validate(json_data)
    target = OrderCancelledV3(
        orderRn=source.orderRn,
        customerId=source.customerId,
        cancelledAt=json_data.get(
            "cancelledAt",
            int(source.detSourceMetaData.timestamp if source.detSourceMetaData else 0),
        ),
    )
    return json.loads(target.model_dump_json(by_alias=True, exclude_none=True))


def validate_order_settled(
    json_data: dict[str, Any], msg_type_header: str
) -> dict[str, Any]:
    source = OrderMessageV3.model_validate(json_data)
    tx_seed = f"settle-{source.orderRn}"
    tx_id = f"tx_{hashlib.sha256(tx_seed.encode()).hexdigest()[:12]}"

    target = OrderSettledV3(
        orderRn=source.orderRn,
        customerId=source.customerId,
        settledAt=json_data.get(
            "settledAt",
            int(source.detSourceMetaData.timestamp if source.detSourceMetaData else 0),
        ),
        settlementTxId=tx_id,
    )
    return json.loads(target.model_dump_json(by_alias=True, exclude_none=True))


def validate_order_refunded(
    json_data: dict[str, Any], msg_type_header: str
) -> dict[str, Any]:
    source = OrderMessageV3.model_validate(json_data)
    target = OrderRefundedV3(
        orderRn=source.orderRn,
        customerId=source.customerId,
        refundedAt=json_data.get(
            "refundedAt",
            int(source.detSourceMetaData.timestamp if source.detSourceMetaData else 0),
        ),
        refundedAmount=json_data.get("refundedAmount", source.amount),
    )
    return json.loads(target.model_dump_json(by_alias=True, exclude_none=True))


def validate_order_stage_added(
    json_data: dict[str, Any], msg_type_header: str
) -> dict[str, Any]:
    source = OrderMessageV3.model_validate(json_data)
    target = OrderStageAddedV3(
        orderRn=source.orderRn,
        customerId=source.customerId,
        stageName=json_data.get("stageName", "Processing"),
        addedAt=json_data.get(
            "addedAt",
            int(source.detSourceMetaData.timestamp if source.detSourceMetaData else 0),
        ),
    )
    return json.loads(target.model_dump_json(by_alias=True, exclude_none=True))


VALIDATION_MAPPINGS = {
    "3": {
        "OrderPending": validate_order_pending,
        "OrderAccepted": validate_order_accepted,
        "OrderRejected": validate_order_rejected,
        "OrderCancelled": validate_order_cancelled,
        "OrderSettled": validate_order_settled,
        "OrderRefunded": validate_order_refunded,
        "OrderStageAdded": validate_order_stage_added,
    }
}


class FakeRecord:
    """Mock representing a ConsumerRecord for local processing or testing."""

    def __init__(
        self,
        key: bytes | None,
        value: dict[str, Any],
        partition: int,
        offset: int,
        timestamp: int,
        headers: list[tuple],
    ):
        self.key = key
        self.value = value
        self.partition = partition
        self.offset = offset
        self.timestamp = timestamp
        self.headers = headers


def process_message(
    msg: Any, message_versions: list[str], process_logger: Any
) -> dict[str, Any] | None:
    headers_dict = dict(msg.headers)

    # Extract headers
    major_version_bytes = headers_dict.get(b"majorVersion", b"Not Provided")
    major_version = (
        major_version_bytes.decode("utf-8")
        if isinstance(major_version_bytes, bytes)
        else str(major_version_bytes)
    )

    message_type_bytes = headers_dict.get(b"messageType")
    if not message_type_bytes:
        process_logger.logger.warning("No messageType header provided in the event")
        return None
    message_type = (
        message_type_bytes.decode("utf-8")
        if isinstance(message_type_bytes, bytes)
        else str(message_type_bytes)
    )

    jurisdiction_bytes = headers_dict.get(b"msgOriginJurisdiction", b"US")
    msg_origin_jurisdiction = (
        jurisdiction_bytes.decode("utf-8")
        if isinstance(jurisdiction_bytes, bytes)
        else str(jurisdiction_bytes)
    )

    if major_version in VALIDATION_MAPPINGS and major_version in message_versions:
        validator = VALIDATION_MAPPINGS[major_version].get(message_type)
        if validator:
            try:
                # Add source metadata details to value dictionary before validating
                updated_val = update_message_metadata(
                    msg_origin_jurisdiction,
                    msg.offset,
                    msg.partition,
                    msg.timestamp,
                    msg.value,
                )

                # Execute target validation and mapper
                target_value = validator(updated_val, message_type)

                # Update output payload with the detSourceMetaData format
                return update_message_metadata(
                    msg_origin_jurisdiction,
                    msg.offset,
                    msg.partition,
                    msg.timestamp,
                    target_value,
                )
            except Exception as e:
                process_logger.logger.error(
                    f"Failed schema validation for event type {message_type}: {e}"
                )
                raise e
        else:
            process_logger.logger.info(
                f"{message_type} is not consumed/supported by the target topic mapping."
            )
    else:
        process_logger.logger.warning(
            f"Unsupported major version '{major_version}' or version not in enabled version list {message_versions}"
        )

    return None
