from fastapi import FastAPI, BackgroundTasks
from app.models.events import BaseEvent
from app.services.engine import GenericEventProcessor, AsyncStreamManager

app = FastAPI(title="Event-Stream-Engine")

# Dependency Injection (Manual for simplicity in showcase)
processor = GenericEventProcessor()
stream_manager = AsyncStreamManager()

@app.post("/ingest", status_code=202)
async def ingest(event: BaseEvent, background_tasks: BackgroundTasks):
    """
    Decoupled ingestion layer.
    """
    async def pipeline():
        processed = await processor.process(event)
        await stream_manager.emit(processed)
    
    background_tasks.add_task(pipeline)
    return {"status": "queued", "id": event.id}

@app.get("/stream")
async def stream():
    """
    Reactive stream output.
    """
    async def event_generator():
        async for event in stream_manager.subscribe():
            yield f"data: {event.json()}\n\n"
    
    from fastapi.responses import StreamingResponse
    return StreamingResponse(event_generator(), media_type="text/event-stream")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
