import asyncio
import httpx
import random
import uuid
import time

API_URL = "http://localhost:8000/ingest"

async def send_mock_bet(client):
    bet_id = str(uuid.uuid4())
    payload = {
        "external_bet_id": f"bet_{bet_id[:8]}",
        "user_id": f"user_{random.randint(100, 999)}",
        "selections": [
            {
                "selection_id": f"sel_{random.randint(1, 50)}",
                "market_id": "m1",
                "odds": round(random.uniform(1.1, 10.0), 2),
                "event_id": f"evt_{random.randint(1, 10)}"
            }
        ],
        "stake": round(random.uniform(1.0, 100.0), 2)
    }
    try:
        response = await client.post(API_URL, json=payload)
        print(f"Sent {payload['external_bet_id']} - Status: {response.status_code}")
    except Exception as e:
        print(f"Error sending bet: {e}")

async def main():
    print(f"Starting load simulator against {API_URL}...")
    async with httpx.AsyncClient() as client:
        while True:
            # Send batch of 5 bets
            tasks = [send_mock_bet(client) for _ in range(5)]
            await asyncio.gather(*tasks)
            await asyncio.sleep(1)  # Throttle to 5 bets/second

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopping simulator.")
