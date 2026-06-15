from fastapi import FastAPI, BackgroundTasks
from fastapi.responses import StreamingResponse
import json
from app.models.bet import RawBet
from app.services.processor import BetProcessor, StreamManager

app = FastAPI(title="Bets-to-Bet-Stream")
processor = BetProcessor()
stream_manager = StreamManager()

@app.post("/ingest", status_code=202)
async def ingest_bet(bet: RawBet, background_tasks: BackgroundTasks):
    """
    Endpoint to ingest raw bets.
    Uses BackgroundTasks to process and emit to the stream without blocking.
    """
    async def task():
        event = await processor.process(bet)
        await stream_manager.emit(event)
    
    background_tasks.add_task(task)
    return {"status": "accepted", "bet_id": bet.external_bet_id}

@app.get("/stream")
async def stream_events():
    """
    SSE (Server-Sent Events) endpoint to consume the bet stream.
    """
    async def event_generator():
        async for event in stream_manager.subscribe():
            yield f"data: {event.json()}\n\n"

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
