import asyncio
import httpx
import random
import uuid

API_URL = "http://localhost:8000/ingest"

async def send_mock_event(client):
    event_id = str(uuid.uuid4())
    payload = {
        "id": f"evt_{event_id[:8]}",
        "source": random.choice(["sensor_net", "user_gateway", "external_api"]),
        "payload": {
            "metric": random.randint(1, 1000),
            "region": random.choice(["eu-west-1", "us-east-1", "ap-southeast-1"]),
            "is_active": True
        }
    }
    try:
        response = await client.post(API_URL, json=payload)
        print(f"Sent {payload['id']} - Status: {response.status_code}")
    except Exception as e:
        print(f"Error: {e}")

async def main():
    print(f"Starting generic load simulator against {API_URL}...")
    async with httpx.AsyncClient() as client:
        while True:
            tasks = [send_mock_event(client) for _ in range(10)]
            await asyncio.gather(*tasks)
            await asyncio.sleep(0.5)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopping.")
