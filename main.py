from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import StreamingResponse
from prometheus_fastapi_instrumentator import Instrumentator
from app.models.events import BaseEvent
from app.services.engine import HighThroughputProcessor, AsyncStreamManager
from app.core.config import settings

app = FastAPI(title=settings.PROJECT_NAME)

# Instrument the app with Prometheus metrics
Instrumentator().instrument(app).expose(app)

# In-memory store for showcase (would be Redis/Kafka in prod)
processor = HighThroughputProcessor()
stream_manager = AsyncStreamManager()

@app.get("/health")
async def health_check():
    return {"status": "healthy", "version": "2.0"}

@app.post("/ingest", status_code=202)
async def ingest(event: BaseEvent, background_tasks: BackgroundTasks):
    """
    High-throughput ingestion with BackgroundTasks.
    """
    async def pipeline():
        processed = await processor.process(event)
        await stream_manager.emit(processed)
    
    background_tasks.add_task(pipeline)
    return {"status": "accepted", "event_id": event.event_id}

@app.get("/stream")
async def stream():
    """
    Real-time reactive output stream.
    """
    async def event_generator():
        async for event in stream_manager.subscribe():
            # Using model_dump_json for Pydantic V2 compatibility
            yield f"data: {event.model_dump_json()}\n\n"
    
    return StreamingResponse(event_generator(), media_type="text/event-stream")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
