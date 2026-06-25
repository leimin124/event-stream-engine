import asyncio
import logging
import time
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from typing import Any

from app.core.config import settings
from app.core.db_handler import DBHandler
from app.core.fsm import (
    OrderLifeCycleCheck,
    OrderLifeCycleCheckViolationException,
    get_state_map,
)
from app.core.interfaces import IEventProcessor, IStreamManager
from app.core.logger import CommonLogger
from app.services.message_processor import FakeRecord, process_message

logger = logging.getLogger(__name__)


# Standard structure for streaming outputs
class ProcessedOrderEvent:
    def __init__(
        self,
        correlation_id: str,
        order_rn: str,
        status: str,
        result: dict[str, Any],
        metrics: dict[str, float],
    ):
        self.correlation_id = correlation_id
        self.order_rn = order_rn
        self.status = status
        self.result = result
        self.metrics = metrics
        self.processed_at = datetime.now(UTC).isoformat()

    def to_dict(self) -> dict[str, Any]:
        return {
            "correlation_id": self.correlation_id,
            "order_rn": self.order_rn,
            "status": self.status,
            "result": self.result,
            "metrics": self.metrics,
            "processed_at": self.processed_at,
        }


class HighThroughputProcessor(IEventProcessor):
    """
    Advanced order processor implementing FSM validation,
    SQLAlchemy state storage, schema mapping, and Prometheus latency metrics.
    """

    def __init__(self):
        # Setup db_handler based on settings config
        self.db_handler = DBHandler({"db_url": "sqlite:///orders.db"})
        self.process_logger = CommonLogger("HighThroughputProcessor")
        self.state_map = get_state_map()

    async def process(self, event_data: dict[str, Any]) -> ProcessedOrderEvent:
        """
        Process incoming raw order event, running it through Pydantic schemas,
        updating the FSM states, storing it in SQLite/Postgres DB, and returning target output.
        """
        start_time = time.perf_counter()
        self.process_logger.start_cycle()

        correlation_id = event_data.get("correlation_id", "unknown_corr_id")
        message_type = event_data.get("message_type", "OrderPending")
        major_version = event_data.get("major_version", "3")
        payload = event_data.get("payload", {})

        # Extract resource name
        order_rn = payload.get("orderRn", "urn:company:order:v3:default")

        # Set logger correlation metadata
        self.process_logger.set_correlation_id(
            {
                "correlationId": correlation_id,
                "orderRn": order_rn,
                "messageType": message_type,
                "version": major_version,
            }
        )

        try:
            # 1. Check/Validate transition using FSM & DBHandler
            target_state = self.state_map.get(message_type)
            additional_msg = ""

            if target_state:
                # Check if order already exists in DB
                current_state_name = self.db_handler.get_current_state(order_rn)

                if current_state_name is None:
                    # Initial state transition
                    if message_type != "OrderPending" and settings.FSM_STRICT_MODE:
                        raise OrderLifeCycleCheckViolationException(
                            order_rn, get_state_map()["OrderPending"], message_type
                        )
                    # Create initial state
                    self.db_handler.update_current_state(
                        order_rn, target_state, int(time.time() * 1000)
                    )
                    additional_msg = (
                        f"Initialized order {order_rn} with state {message_type}"
                    )
                else:
                    # Validate transition using FSM
                    fsm = OrderLifeCycleCheck(
                        order_rn, self.db_handler, self.process_logger.logger
                    )
                    current_state = fsm.get_state()

                    if current_state.name == target_state.name:
                        # Idempotent event
                        fsm.set_state(target_state, int(time.time() * 1000))
                        additional_msg = (
                            f"Idempotent event for {order_rn} on state {message_type}"
                        )
                    elif fsm.validate_transition(target_state):
                        fsm.set_state(target_state, int(time.time() * 1000))
                        additional_msg = f"Transitioned order {order_rn}: {current_state.name} -> {target_state.name}"
                    else:
                        raise OrderLifeCycleCheckViolationException(
                            order_rn, current_state, message_type
                        )

            # 2. Run schema conversion/validation
            # Create a mock record to pass to process_message
            mock_record = FakeRecord(
                key=order_rn.encode(),
                value=payload,
                partition=0,
                offset=101,
                timestamp=int(time.time() * 1000),
                headers=[
                    (b"correlationId", correlation_id.encode()),
                    (b"messageType", message_type.encode()),
                    (b"majorVersion", major_version.encode()),
                    (b"msgOriginJurisdiction", b"US"),
                ],
            )

            # Process and validate using message_processor
            processed_payload = process_message(
                mock_record, [major_version], self.process_logger
            )

            # Simulate delay for complex calculations
            await asyncio.sleep(settings.PROCESSING_DELAY_SEC)

            # Calculate duration
            duration = (time.perf_counter() - start_time) * 1000
            self.process_logger.end_cycle(additional_msg)

            return ProcessedOrderEvent(
                correlation_id=correlation_id,
                order_rn=order_rn,
                status="success",
                result=processed_payload
                if processed_payload
                else {"status": "validated"},
                metrics={"latency_ms": round(duration, 2)},
            )

        except Exception as e:
            self.process_logger.logger.error(f"Error processing order {order_rn}: {e}")
            self.process_logger.error_cycle(str(e))

            # Catch transitions violations or validation errors and return error status
            duration = (time.perf_counter() - start_time) * 1000
            return ProcessedOrderEvent(
                correlation_id=correlation_id,
                order_rn=order_rn,
                status="failed",
                result={"error": str(e)},
                metrics={"latency_ms": round(duration, 2)},
            )


class AsyncStreamManager(IStreamManager):
    """
    In-memory async stream distribution using queues.
    Demonstrates the Observer/Pub-Sub pattern.
    """

    def __init__(self):
        self._queue = asyncio.Queue()

    async def emit(self, event: ProcessedOrderEvent):
        await self._queue.put(event)

    async def subscribe(self) -> AsyncGenerator[ProcessedOrderEvent]:
        while True:
            event = await self._queue.get()
            yield event
            self._queue.task_done()
