import asyncio
import random
import uuid

import httpx

API_URL = "http://localhost:8000/ingest"


async def send_mock_event(client):
    order_uuid = f"urn:company:order:v3:{uuid.uuid4().hex[:12]}"

    # Randomly select a message type to simulate order lifecycle states
    message_type = random.choice(
        ["OrderPending", "OrderAccepted", "OrderStageAdded", "OrderSettled"]
    )

    payload = {
        "message_type": message_type,
        "major_version": "3",
        "payload": {
            "orderRn": order_uuid,
            "customerId": str(random.randint(100000, 999999)),
            "currency": random.choice(["USD", "EUR", "GBP", "AUD"]),
            "amount": round(random.uniform(10.0, 500.0), 2),
            "items": [
                {
                    "item_id": f"prod_{random.randint(100, 999)}",
                    "description": f"Mock Item #{random.randint(1, 5)}",
                    "quantity": random.randint(1, 3),
                    "unit_price": round(random.uniform(5.0, 150.0), 2),
                }
            ],
        },
    }

    try:
        response = await client.post(API_URL, json=payload)
        print(f"Sent {message_type} event - Status: {response.status_code}")
    except Exception as e:
        print(f"Error: {e}")


async def main():
    print(f"Starting advanced load simulator against {API_URL}...")
    async with httpx.AsyncClient() as client:
        while True:
            tasks = [send_mock_event(client) for _ in range(3)]
            await asyncio.gather(*tasks)
            await asyncio.sleep(1.0)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopping.")
