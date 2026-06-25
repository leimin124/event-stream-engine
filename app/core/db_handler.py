import logging
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Engine, create_engine

from app.core.interfaces import Persistence
from app.models.db import add_order_event, get_order_current_state

logger = logging.getLogger(__name__)


class DBHandler(Persistence):
    def __init__(self, conf: dict):
        super().__init__(conf)
        # Using SQLite local DB path by default for ease of showcase
        db_url = conf.get("db_url", "sqlite:///orders.db")

        self.engine: Engine = create_engine(db_url, pool_pre_ping=True)

        # Create tables
        from app.models.db import Base

        Base.metadata.create_all(self.engine)

    def update_current_state(
        self, identifier: str, state: Any, event_timestamp: int
    ) -> None:
        # Convert timestamp in ms to datetime
        event_ts = datetime.fromtimestamp(event_timestamp / 1000.0, UTC)
        try:
            add_order_event(self.engine, identifier, state.name, event_ts)
        except Exception as e:
            logger.error(
                f"DBHandler: Error updating state for {identifier}: {e}", exc_info=True
            )
            raise

    def get_current_state(self, identifier: str) -> Any:
        try:
            res: None | str = get_order_current_state(self.engine, identifier)
        except Exception as e:
            logger.error(
                f"DBHandler: Error getting current state for {identifier}: {e}",
                exc_info=True,
            )
            raise

        from app.core.fsm import get_state_map

        if res is not None:
            state_map = get_state_map()
            if res not in state_map:
                raise ValueError(
                    f"Invalid state '{res}' in database for order: {identifier}"
                )
            return state_map.get(res)
        return None
