from abc import ABC, abstractmethod
from typing import AsyncGenerator
from app.models.events import BaseEvent, ProcessedEvent

class IEventProcessor(ABC):
    """Interface for event processing strategies."""
    @abstractmethod
    async def process(self, event: BaseEvent) -> ProcessedEvent:
        pass

class IStreamManager(ABC):
    """Interface for stream distribution."""
    @abstractmethod
    async def emit(self, event: ProcessedEvent):
        pass

    @abstractmethod
    async def subscribe(self) -> AsyncGenerator[ProcessedEvent, None]:
        pass
