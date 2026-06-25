from datetime import datetime

from sqlalchemy import TIMESTAMP, String, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders_lifecycle_tab"

    order_rn: Mapped[str] = mapped_column(
        String, primary_key=True, index=True, nullable=False
    )
    state: Mapped[str] = mapped_column(String, nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(TIMESTAMP, nullable=False)


def add_order_event(
    engine: Engine, order_rn: str, state: str, event_timestamp: datetime
) -> None:
    # Use postgresql dialect's upsert if engine is postgresql, else fallback to standard logic for sqlite
    with Session(engine) as session:
        if engine.dialect.name == "postgresql":
            stmt = (
                pg_insert(Order)
                .values(order_rn=order_rn, state=state, event_timestamp=event_timestamp)
                .on_conflict_do_update(
                    index_elements=["order_rn"],
                    set_=dict(state=state, event_timestamp=event_timestamp),
                )
            )
            session.execute(stmt)
        else:
            # Fallback for SQLite
            existing = session.get(Order, order_rn)
            if existing:
                existing.state = state
                existing.event_timestamp = event_timestamp
            else:
                new_order = Order(
                    order_rn=order_rn, state=state, event_timestamp=event_timestamp
                )
                session.add(new_order)
        session.commit()


def get_order_current_state(engine: Engine, order_rn: str) -> None | str:
    with Session(engine) as session:
        stmt = select(Order.state).where(Order.order_rn == order_rn)
        result = session.execute(stmt).one_or_none()
        return result[0] if result is not None else None
