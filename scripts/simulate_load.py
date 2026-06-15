import asyncio
import httpx
import random
import uuid

API_URL = "http://localhost:8000/ingest"

async def send_mock_event(client):
    payload = {
        "source": random.choice(["sensor_net", "user_gateway", "external_api"]),
        "priority": random.choice(["low", "medium", "high", "critical"]),
        "metadata": {
            "producer_id": f"worker_{random.randint(1, 5)}",
            "ip_address": "127.0.0.1",
            "tags": ["production", "telemetry"]
        },
        "payload": {
            "metric_value": random.uniform(10.5, 99.9),
            "status": "active",
            "region": "eu-west-1"
        }
    }
    try:
        response = await client.post(API_URL, json=payload)
        print(f"Sent Event - Status: {response.status_code}")
    except Exception as e:
        print(f"Error: {e}")

async def main():
    print(f"Starting advanced load simulator against {API_URL}...")
    async with httpx.AsyncClient() as client:
        while True:
            tasks = [send_mock_event(client) for _ in range(5)]
            await asyncio.gather(*tasks)
            await asyncio.sleep(0.5)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopping.")
