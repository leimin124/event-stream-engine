import pytest
from fastapi.testclient import TestClient
from main import app
from app.models.events import EventStatus

client = TestClient(app)

def test_health_check():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "healthy"

def test_comprehensive_ingestion():
    payload = {
        "source": "test_gateway",
        "priority": "high",
        "metadata": {
            "producer_id": "test_1",
            "tags": ["test"]
        },
        "payload": {"test_key": "test_value"}
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 202
    assert "event_id" in response.json()

def test_invalid_payload_validation():
    payload = {
        "source": "ts", # Too short (min_length=3)
        "metadata": {"producer_id": "test"},
        "payload": {} # Empty payload (validated by @field_validator)
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 422
