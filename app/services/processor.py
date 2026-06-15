import asyncio
from typing import AsyncGenerator
from app.models.bet import RawBet, BetStreamEvent, BetStatus

class BetProcessor:
    """
    Core domain service to transform raw bets into stream events.
    This demonstrates business logic separation from the transport layer.
    """
    async def process(self, raw_bet: RawBet) -> BetStreamEvent:
        # Simulate some business logic/enrichment
        # In a real app, this might involve DB lookups or risk checks
        await asyncio.sleep(0.01)  # Simulate small async overhead
        
        return BetStreamEvent(
            event_id=f"evt_{raw_bet.external_bet_id}",
            bet_id=raw_bet.external_bet_id,
            user_id=raw_bet.user_id,
            total_stake=raw_bet.stake,
            status=BetStatus.ACCEPTED
        )

class StreamManager:
    """
    Manages the simulated stream output.
    Can be extended to push to Kafka, Redis, or WebSockets.
    """
    def __init__(self):
        self._queue = asyncio.Queue()

    async def emit(self, event: BetStreamEvent):
        await self._queue.put(event)

    async def subscribe(self) -> AsyncGenerator[BetStreamEvent, None]:
        while True:
            event = await self._queue.get()
            yield event
            self._queue.task_done()
