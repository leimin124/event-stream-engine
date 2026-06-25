import asyncio

import httpx

STREAM_URL = "http://localhost:8000/stream"


async def consume():
    print(f"Connecting to stream at {STREAM_URL}...")
    try:
        async with httpx.AsyncClient(timeout=None) as client:
            async with client.stream("GET", STREAM_URL) as response:
                print("Stream connected. Waiting for events...\n")
                async for line in response.aiter_lines():
                    if line.startswith("data: "):
                        data = line[6:]
                        print(f"Received Event: {data}")
    except Exception as e:
        print(f"Connection lost: {e}")


if __name__ == "__main__":
    try:
        asyncio.run(consume())
    except KeyboardInterrupt:
        print("\nStopping consumer.")
