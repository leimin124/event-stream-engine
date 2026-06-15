import pytest
from fastapi.testclient import TestClient
from main import app

client = TestClient(app)

def test_ingest_bet():
    payload = {
        "external_bet_id": "bet_123",
        "user_id": "user_456",
        "selections": [
            {"selection_id": "sel_1", "market_id": "m1", "odds": 2.5, "event_id": "e1"}
        ],
        "stake": 10.0
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 202
    assert response.json()["bet_id"] == "bet_123"

def test_invalid_stake():
    payload = {
        "external_bet_id": "bet_123",
        "user_id": "user_456",
        "selections": [],
        "stake": -5.0  # Invalid
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 422
