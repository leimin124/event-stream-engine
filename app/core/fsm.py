import asyncio
import logging
from typing import Dict, Callable, Awaitable
from app.models.events import EventStatus, ProcessedEvent

logger = logging.getLogger(__name__)

class EventFSM:
    """
    Finite State Machine for managing event lifecycle.
    Demonstrates state-based logic and transition validation.
    """
    def __init__(self, event_id: str):
        self.event_id = event_id
        self.current_state = EventStatus.INITIALIZED
        self._history = [self.current_state]

    def transition_to(self, new_state: EventStatus):
        # Define valid transitions
        valid_transitions = {
            EventStatus.INITIALIZED: [EventStatus.VALIDATED, EventStatus.FAILED],
            EventStatus.VALIDATED: [EventStatus.TRANSFORMING, EventStatus.FAILED],
            EventStatus.TRANSFORMING: [EventStatus.COMPLETED, EventStatus.FAILED],
            EventStatus.COMPLETED: [],
            EventStatus.FAILED: []
        }

        if new_state not in valid_transitions.get(self.current_state, []):
            raise RuntimeError(f"Invalid state transition: {self.current_state} -> {new_state}")
        
        logger.info(f"Event {self.event_id}: {self.current_state} -> {new_state}")
        self.current_state = new_state
        self._history.append(new_state)

    @property
    def history(self):
        return self._history
