import uuid

import pytest
from fastapi.testclient import TestClient

from main import app

client = TestClient(app)


def test_health_check():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "healthy"
    assert "version" in response.json()


def test_comprehensive_ingestion():
    order_id = f"urn:company:order:v3:{uuid.uuid4().hex[:12]}"
    payload = {
        "message_type": "OrderPending",
        "major_version": "3",
        "payload": {
            "orderRn": order_id,
            "customerId": "998877",
            "currency": "USD",
            "amount": 129.99,
            "items": [
                {
                    "item_id": "prod_1001",
                    "description": "Ergonomic Office Chair",
                    "quantity": 1,
                    "unit_price": 129.99,
                }
            ],
        },
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 202
    assert "correlation_id" in response.json()


def test_invalid_payload_validation():
    # 1. Sync validation check: empty payload dictionary triggers 422
    payload = {"message_type": "OrderPending", "major_version": "3", "payload": {}}
    response = client.post("/ingest", json=payload)
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_processor_schema_validation_failure():
    from app.services.engine import HighThroughputProcessor

    # 2. Async schema validation check: invalid nested fields
    processor = HighThroughputProcessor()
    order_id = "urn:company:order:v3:invalid123"
    event_dict = {
        "correlation_id": "test_corr_fail",
        "message_type": "OrderPending",
        "major_version": "3",
        "payload": {
            "orderRn": order_id,
            "customerId": "not-numeric-customer",  # customerId must match pattern r'^\d+$'
            "currency": "USD",
            "amount": -50.00,
            "items": [],
        },
    }

    processed = await processor.process(event_dict)
    assert processed.status == "failed"
    assert "validation error" in processed.result["error"]


def test_trigger_hydration_sim():
    response = client.post("/trigger-hydration")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "hydration_completed"
    assert "emitted_stream_records" in data
    # Event 1 and 2 in trigger-hydration are hydration=true, Event 3 is hydration=false.
    # Therefore, we should have exactly 2 emitted stream records.
    assert len(data["emitted_stream_records"]) == 2
    # Verify that the custom metadata detSourceMetaData is appended to output
    assert "detSourceMetaData" in data["emitted_stream_records"][0]["value"]
