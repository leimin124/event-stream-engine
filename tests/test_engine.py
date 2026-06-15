import pytest
from fastapi.testclient import TestClient
from main import app

client = TestClient(app)

def test_ingest_event():
    payload = {
        "id": "event_123",
        "source": "gateway_alpha",
        "payload": {"key": "value", "amount": 100.50}
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 202
    assert response.json()["id"] == "event_123"

def test_invalid_event():
    payload = {
        "id": "event_123",
        # Missing source
        "payload": {}
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 422
