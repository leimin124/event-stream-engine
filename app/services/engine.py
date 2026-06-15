import asyncio
import time
from typing import AsyncGenerator
from app.models.events import BaseEvent, ProcessedEvent, EventStatus
from app.core.interfaces import IEventProcessor, IStreamManager
from app.core.fsm import EventFSM
from app.core.config import settings

class HighThroughputProcessor(IEventProcessor):
    """
    Advanced processor implementing FSM and performance metrics.
    """
    async def process(self, event: BaseEvent) -> ProcessedEvent:
        start_time = time.perf_counter()
        fsm = EventFSM(event.event_id)

        try:
            # 1. Validation Stage
            fsm.transition_to(EventStatus.VALIDATED)
            
            # 2. Transformation Stage
            fsm.transition_to(EventStatus.TRANSFORMING)
            await asyncio.sleep(settings.PROCESSING_DELAY_SEC)
            
            # Simulated complex logic
            result_data = {
                "summary": f"Processed {len(event.payload)} fields",
                "checksum": hash(str(event.payload)),
                "fsm_history": fsm.history
            }

            # 3. Completion
            fsm.transition_to(EventStatus.COMPLETED)
            
            duration = (time.perf_counter() - start_time) * 1000
            
            return ProcessedEvent(
                correlation_id=event.event_id,
                original_event=event,
                status=EventStatus.COMPLETED,
                result=result_data,
                metrics={"latency_ms": round(duration, 2)}
            )

        except Exception as e:
            fsm.transition_to(EventStatus.FAILED)
            return ProcessedEvent(
                correlation_id=event.event_id,
                original_event=event,
                status=EventStatus.FAILED,
                result={"error": str(e)},
                metrics={}
            )

class AsyncStreamManager(IStreamManager):
    """
    In-memory async stream distribution using queues.
    Demonstrates the Observer/Pub-Sub pattern.
    """
    def __init__(self):
        self._queue = asyncio.Queue()

    async def emit(self, event: ProcessedEvent):
        await self._queue.put(event)

    async def subscribe(self) -> AsyncGenerator[ProcessedEvent, None]:
        while True:
            event = await self._queue.get()
            yield event
            self._queue.task_done()
