from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator
from typing import Any


class IEventProcessor(ABC):
    """Interface for event processing strategies."""

    @abstractmethod
    async def process(self, event: Any) -> Any:
        pass


class IStreamManager(ABC):
    """Interface for stream distribution."""

    @abstractmethod
    async def emit(self, event: Any):
        pass

    @abstractmethod
    async def subscribe(self) -> AsyncGenerator[Any]:
        pass


class Persistence(ABC):
    """Interface for FSM state persistence."""

    def __init__(self, conf: dict):
        self.conf = conf

    @abstractmethod
    def update_current_state(
        self, identifier: str, state: Any, event_timestamp: int
    ) -> None:
        pass

    @abstractmethod
    def get_current_state(self, identifier: str) -> Any:
        pass
